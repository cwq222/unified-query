package com.portofino.unifiedquery.operations

import com.portofino.unifiedquery.connector.{ConnectionPools, Engine, EngineCapabilities}
import com.portofino.unifiedquery.utils.SQLIdentifier
import org.slf4j.LoggerFactory

import java.sql.{Connection, PreparedStatement}
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal

/**
 * Insert operations (DML) for database engines.
 * Provides batch insert capabilities for various data types.
 *
 */
object InsertOperations {

  private val logger = LoggerFactory.getLogger(getClass)

  /**
   * ClickHouse does not support standard JDBC transactions.
   * Disabling auto-commit and calling commit()/rollback() only produces warnings and has no effect.
   */
  private def supportsTransactions(engine: Engine): Boolean =
    EngineCapabilities.forEngine(engine).supportsTransactions

  private def requireBatchInsert(engine: Engine): Unit =
    if (!EngineCapabilities.forEngine(engine).canBatchInsert) {
      throw new UnsupportedOperationException(
        s"Engine '${engine.name}' does not support batch insert")
    }
  /**
   * Insert multi-column data asynchronously in streaming, parallel batches.
   *
   * @param connectionPools Connection pool manager
   * @param engine          Database engine
   * @param database        Database name
   * @param tableName       Table name
   * @param columns         Column names
   * @param data            Data iterator for bounded streaming
   * @param batchSize       Batch size, default 1000
   * @param parallelism     Parallelism in threads, default 4
   * @param ec              Execution context
   * @return Inserted row count
   */
  def insertBatch(
                   connectionPools: ConnectionPools,
                   engine: Engine,
                   database: String,
                   tableName: String,
                   columns: Seq[String],
                   data: Iterator[Seq[Any]],
                   batchSize: Int = 1000,
                   parallelism: Int = 4
                 )(implicit ec: ExecutionContext): Future[Long] = {
    val safeDatabase = SQLIdentifier.validateIdentifier(database, "database")
    val safeTable = SQLIdentifier.validateIdentifier(tableName, "table")
    val safeColumns = columns.map(c => SQLIdentifier.validateIdentifier(c, "column"))
    require(batchSize > 0, "batchSize must be positive")
    require(parallelism > 0, "parallelism must be positive")
    require(safeColumns.nonEmpty, "columns must not be empty")
    requireBatchInsert(engine)
    val dialect = DatabaseDialects.forEngine(engine)

    logger.info(s"Starting batch insert into '$safeDatabase.$safeTable' on ${engine.name}. " +
      s"Columns: ${safeColumns.mkString(", ")}, Batch size: $batchSize, Parallelism: $parallelism")

    val startTime = System.currentTimeMillis()
    val iteratorLock = new Object

    // Read batches to reduce synchronized contention.
    def nextBatch(): Seq[Seq[Any]] = iteratorLock.synchronized {
      val buffer = scala.collection.mutable.ArrayBuffer.empty[Seq[Any]]
      var i = 0
      while (i < batchSize && data.hasNext) {
        buffer += data.next()
        i += 1
      }
      buffer.toSeq
    }

    val placeholders = safeColumns.map(_ => "?").mkString(", ")
    val target = dialect.qualifiedName(safeDatabase, safeTable)
    val quotedColumns = safeColumns.map(dialect.quoteIdentifier)
    val insertSql = s"INSERT INTO $target (${quotedColumns.mkString(", ")}) VALUES ($placeholders)"
    logger.debug(s"Insert SQL: $insertSql")

    // Create parallel tasks.
    val tasks = (0 until parallelism).map { threadId =>
      Future {
        var conn: Connection = null
        var pstmt: PreparedStatement = null
        var threadInserted = 0L
        var batchCount = 0

        try {
          conn = connectionPools.getOrCreateDataSource(engine).getConnection
          val transactional = supportsTransactions(engine)
          if (transactional) {
            conn.setAutoCommit(false)
            logger.debug(s"Thread-$threadId: Connection obtained, auto-commit disabled")
          } else {
            logger.debug(s"Thread-$threadId: Connection obtained (non-transactional engine: ${engine.name})")
          }

          pstmt = conn.prepareStatement(insertSql)

          var continueProcessing = true

          while (continueProcessing) {
            val batch = nextBatch()
            if (batch.isEmpty) {
              continueProcessing = false
            } else {
              batch.foreach { row =>
                row.zipWithIndex.foreach { case (value, colIndex) =>
                  pstmt.setObject(colIndex + 1, value)
                }
                pstmt.addBatch()
              }

              val batchStartTime = System.currentTimeMillis()
              // With rewriteBatchedStatements=true, MySQL Connector/J merges batches into
              // multi-value INSERTs and executeBatch returns SUCCESS_NO_INFO(-2) entries;
              // use the batch size because those entries do not report row counts.
              pstmt.executeBatch()
              val inserted = batch.size
              threadInserted += inserted
              batchCount += 1
              pstmt.clearBatch()
              if (transactional) conn.commit()

              val batchDuration = System.currentTimeMillis() - batchStartTime
              logger.debug(s"Thread-$threadId: Batch $batchCount completed, inserted $inserted rows in ${batchDuration}ms")
            }
          }

          val threadDuration = System.currentTimeMillis() - startTime
          logger.info(s"Thread-$threadId completed: inserted $threadInserted rows in ${threadDuration}ms, batches: $batchCount")
          threadInserted

        } catch {
          case NonFatal(e) =>
            logger.error(s"Thread-$threadId: Insert failed after inserting $threadInserted rows", e)
            try {
              if (conn != null && supportsTransactions(engine) && !conn.getAutoCommit) {
                conn.rollback()
                logger.warn(s"Thread-$threadId: Transaction rolled back")
              }
            } catch {
              case NonFatal(rollbackEx) =>
                logger.error(s"Thread-$threadId: Failed to rollback transaction", rollbackEx)
            }
            throw e
        } finally {
          EngineHelper.closeQuietly(pstmt)
          EngineHelper.closeQuietly(conn)
        }
      }
    }

    // Wait for all tasks and aggregate their results.
    Future.sequence(tasks).map { results =>
      val totalInserted = results.sum
      val duration = System.currentTimeMillis() - startTime
      val throughput = if (duration > 0) (totalInserted * 1000.0 / duration).toLong else 0L

      logger.info(s"Batch insert completed into '$safeDatabase.$safeTable' on ${engine.name}. " +
        s"Total inserted: $totalInserted, Duration: ${duration}ms, Throughput: $throughput rows/sec")

      totalInserted
    }.recoverWith {
      case NonFatal(e) =>
        val duration = System.currentTimeMillis() - startTime
        logger.error(s"Batch insert failed into '$safeDatabase.$safeTable' on ${engine.name} after ${duration}ms", e)
        Future.failed(e)
    }
  }

  /**
   * Insert RoaringBitmap integer IDs asynchronously in batches.
   * Use streaming and parallel insertion for large datasets.
   *
   * @param connectionPools Connection pool manager
   * @param engine          Database engine
   * @param tableName       Table name
   * @param bitmap          RoaringBitmap object
   * @param batchSize       Batch size, default 1000
   * @param parallelism     Parallelism in threads, default 4
   * @param ec              Execution context
   * @return Inserted row count
   */
  def insertRoaringBitmapAsync(
                                connectionPools: ConnectionPools,
                                engine: Engine,
                                tableName: String,
                                bitmap: org.roaringbitmap.RoaringBitmap,
                                batchSize: Int = 1000,
                                parallelism: Int = 4
                              )(implicit ec: ExecutionContext): Future[Long] = {
    val safeTableName = SQLIdentifier.validateQualifiedName(tableName, "table")
    require(batchSize > 0, "batchSize must be positive")
    require(parallelism > 0, "parallelism must be positive")
    requireBatchInsert(engine)
    val dialect = DatabaseDialects.forEngine(engine)
    val quotedTableName = dialect.qualifiedName(safeTableName)
    val idColumn = dialect.quoteIdentifier("id")
    val cardinality = bitmap.getLongCardinality
    logger.info(s"Starting RoaringBitmap insert into '$safeTableName' on ${engine.name}. " +
      s"Cardinality: $cardinality, Batch size: $batchSize, Parallelism: $parallelism")

    if (cardinality == 0) {
      logger.warn("RoaringBitmap is empty, skipping insert")
      return Future.successful(0L)
    }

    val startTime = System.currentTimeMillis()

    // Calculate the amount handled by each thread.
    val chunkSize = Math.max(batchSize, Math.ceil(cardinality.toDouble / parallelism).toInt)
    logger.debug(s"Chunk size per thread: $chunkSize")

    // Stream bitmap values through an iterator.
    val iterator = bitmap.iterator()
    val iteratorLock = new Object

    // Read batches to reduce synchronized contention.
    def nextBatch(): Array[Int] = iteratorLock.synchronized {
      if (!iterator.hasNext) return Array.emptyIntArray
      val buffer = scala.collection.mutable.ArrayBuffer.empty[Int]
      var i = 0
      while (i < batchSize && iterator.hasNext) {
        buffer += iterator.next()
        i += 1
      }
      buffer.toArray
    }

    // Create parallel tasks.
    val tasks = (0 until parallelism).map { threadId =>
      Future {
        var conn: Connection = null
        var pstmt: PreparedStatement = null
        var threadInserted = 0L
        var batchCount = 0

        try {
          conn = connectionPools.getOrCreateDataSource(engine).getConnection
          val transactional = supportsTransactions(engine)
          if (transactional) {
            conn.setAutoCommit(false)
            logger.debug(s"Thread-$threadId: Connection obtained, auto-commit disabled")
          } else {
            logger.debug(s"Thread-$threadId: Connection obtained (non-transactional engine: ${engine.name})")
          }

          val insertSql = s"INSERT INTO $quotedTableName ($idColumn) VALUES (?)"
          pstmt = conn.prepareStatement(insertSql)

          var processedInThread = 0

          while (processedInThread < chunkSize) {
            val batch = nextBatch()
            if (batch.isEmpty) {
              processedInThread = chunkSize
            } else {
              batch.foreach { id =>
                pstmt.setInt(1, id)
                pstmt.addBatch()
              }
              processedInThread += batch.length

              val batchStartTime = System.currentTimeMillis()
              // With rewriteBatchedStatements=true, MySQL Connector/J merges batches into
              // multi-value INSERTs and executeBatch returns SUCCESS_NO_INFO(-2) entries;
              // use the batch size because those entries do not report row counts.
              pstmt.executeBatch()
              val inserted = batch.length
              threadInserted += inserted
              batchCount += 1
              pstmt.clearBatch()
              if (transactional) conn.commit()

              val batchDuration = System.currentTimeMillis() - batchStartTime
              logger.debug(s"Thread-$threadId: Batch $batchCount completed, inserted $inserted rows in ${batchDuration}ms")
            }
          }

          val threadDuration = System.currentTimeMillis() - startTime
          logger.info(s"Thread-$threadId completed: inserted $threadInserted rows in ${threadDuration}ms, batches: $batchCount")
          threadInserted

        } catch {
          case NonFatal(e) =>
            logger.error(s"Thread-$threadId: Insert failed after inserting $threadInserted rows", e)
            try {
              if (conn != null && supportsTransactions(engine) && !conn.getAutoCommit) {
                conn.rollback()
                logger.warn(s"Thread-$threadId: Transaction rolled back")
              }
            } catch {
              case NonFatal(rollbackEx) =>
                logger.error(s"Thread-$threadId: Failed to rollback transaction", rollbackEx)
            }
            throw e
        } finally {
          EngineHelper.closeQuietly(pstmt)
          EngineHelper.closeQuietly(conn)
        }
      }
    }

    // Wait for all tasks and aggregate their results.
    Future.sequence(tasks).map { results =>
      val totalInserted = results.sum
      val duration = System.currentTimeMillis() - startTime
      val throughput = if (duration > 0) (totalInserted * 1000.0 / duration).toLong else 0L

      logger.info(s"RoaringBitmap insert completed into '$safeTableName' on ${engine.name}. " +
        s"Total inserted: $totalInserted/$cardinality, Duration: ${duration}ms, Throughput: $throughput rows/sec")

      totalInserted
    }.recoverWith {
      case NonFatal(e) =>
        val duration = System.currentTimeMillis() - startTime
        logger.error(s"RoaringBitmap insert failed into '$safeTableName' on ${engine.name} after ${duration}ms", e)
        Future.failed(e)
    }
  }

  /**
   * Insert an integer ID array asynchronously in batches.
   *
   * @param connectionPools Connection pool manager
   * @param engine          Database engine
   * @param tableName       Table name
   * @param ids             Integer ID array
   * @param batchSize       Batch size, default 1000
   * @param ec              Execution context
   * @return Inserted row count
   */
  def insertIdsAsync(
                      connectionPools: ConnectionPools,
                      engine: Engine,
                      tableName: String,
                      ids: Seq[Int],
                      batchSize: Int = 1000
                    )(implicit ec: ExecutionContext): Future[Long] = {
    val safeTableName = SQLIdentifier.validateQualifiedName(tableName, "table")
    require(batchSize > 0, "batchSize must be positive")
    requireBatchInsert(engine)
    val dialect = DatabaseDialects.forEngine(engine)
    val quotedTableName = dialect.qualifiedName(safeTableName)
    val idColumn = dialect.quoteIdentifier("id")
    Future {
      val totalRecords = ids.length
      logger.info(s"Starting batch insert into '$safeTableName' on ${engine.name}. Total records: $totalRecords, Batch size: $batchSize")
      val startTime = System.currentTimeMillis()

      var conn: Connection = null
      var pstmt: PreparedStatement = null
      var totalInserted = 0L
      var batchCount = 0

      try {
        conn = connectionPools.getOrCreateDataSource(engine).getConnection
        val transactional = supportsTransactions(engine)
        if (transactional) {
          conn.setAutoCommit(false) // Disable autocommit for batch insertion.
          logger.debug("Auto-commit disabled for batch insert")
        } else {
          logger.debug(s"Non-transactional engine: ${engine.name}, skipping transaction management")
        }

        val insertSql = s"INSERT INTO $quotedTableName ($idColumn) VALUES (?)"
        pstmt = conn.prepareStatement(insertSql)

        // Use zipWithIndex to avoid quadratic batch traversal.
        ids.zipWithIndex.foreach { case (id, index) =>
          pstmt.setInt(1, id)
          pstmt.addBatch()

          // Execute at the batch size or the final row.
          if ((index + 1) % batchSize == 0 || index == ids.length - 1) {
            val batchStartTime = System.currentTimeMillis()
            // With rewriteBatchedStatements=true, MySQL Connector/J merges batches into
            // multi-value INSERTs and executeBatch returns SUCCESS_NO_INFO(-2) entries;
            // use the batch size because those entries do not report row counts.
            pstmt.executeBatch()
            val inserted = if ((index + 1) % batchSize == 0) batchSize else ids.length % batchSize
            totalInserted += inserted
            batchCount += 1
            pstmt.clearBatch()
            if (transactional) conn.commit()

            val batchDuration = System.currentTimeMillis() - batchStartTime
            val progress = (index + 1) * 100.0 / totalRecords
            logger.debug(f"Batch $batchCount completed: inserted $inserted rows in ${batchDuration}ms. Progress: $progress%.1f%% ($index/$totalRecords)")
          }
        }

        val duration = System.currentTimeMillis() - startTime
        val throughput = if (duration > 0) (totalInserted * 1000.0 / duration).toLong else 0L
        logger.info(s"Successfully inserted $totalInserted records into '$safeTableName' on ${engine.name}. " +
          s"Duration: ${duration}ms, Throughput: $throughput rows/sec, Batches: $batchCount")
        totalInserted
      } catch {
        case NonFatal(e) =>
          val duration = System.currentTimeMillis() - startTime
          logger.error(s"Batch insert failed into '$safeTableName' on ${engine.name} after ${duration}ms. " +
            s"Inserted: $totalInserted/$totalRecords, Batches completed: $batchCount", e)
          // Attempt rollback
          try {
            if (conn != null && supportsTransactions(engine) && !conn.getAutoCommit) {
              conn.rollback()
              logger.warn("Transaction rolled back due to error")
            }
          } catch {
            case NonFatal(rollbackEx) =>
              logger.error("Failed to rollback transaction", rollbackEx)
          }
          throw e
      } finally {
        EngineHelper.closeQuietly(pstmt)
        EngineHelper.closeQuietly(conn)
      }
    }
  }


}
