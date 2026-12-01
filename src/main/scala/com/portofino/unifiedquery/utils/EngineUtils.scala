package com.portofino.unifiedquery.utils

import com.portofino.unifiedquery.config.{Column, EngineConfig}
import com.portofino.unifiedquery.connector.{ConnectionPools, Engine}
import com.portofino.unifiedquery.operations.{InsertOperations, QueryOperations, QueryResourceEstimate, TableOperations}
import org.slf4j.LoggerFactory

import java.util.concurrent.atomic.AtomicBoolean

import scala.concurrent.{ExecutionContext, Future}

/**
 * Utility object for database operations across different OLAP engines.
 * Provides async query execution, streaming, table creation, and batch insertion capabilities.
 *
 * This is the main entry point for all database operations. It delegates to specialized
 * operation classes for better code organization:
 * - QueryOperations: All query-related methods
 * - TableOperations: DDL operations (create/drop tables)
 * - InsertOperations: DML operations (batch inserts)
 *
 */
object EngineUtils {

  private val logger = LoggerFactory.getLogger(getClass)

  private val connectionPools = new ConnectionPools
  private val shutdownHookRegistered = new AtomicBoolean(false)

  // ==================== Query Operations ====================

  /**
   * Execute query and return all results as a List.
   * Suitable for small to medium result sets.
   *
   * @param engine Engine to query
   * @param sql    SQL query string
   * @param params Query parameters (optional)
   * @return Future containing list of rows as Map[String, Any]
   */
  def queryAsync(
                  engine: Engine,
                  sql: String,
                  params: Seq[Any] = Seq.empty
                )(implicit ec: ExecutionContext): Future[List[Map[String, Any]]] =
    QueryOperations.queryAsync(connectionPools, engine, sql, params)

  /**
   * Execute query and return only the first row.
   *
   * @param engine Engine to query
   * @param sql    SQL query string
   * @param params Query parameters (optional)
   * @return Future containing optional first row
   */
  def queryFirst(
                  engine: Engine,
                  sql: String,
                  params: Seq[Any] = Seq.empty
                )(implicit ec: ExecutionContext): Future[Option[Map[String, Any]]] =
    QueryOperations.queryFirst(connectionPools, engine, sql, params)

  /**
   * Execute paginated query.
   * Automatically adds LIMIT and OFFSET to the SQL.
   *
   * @param engine Engine to query
   * @param sql    Base SQL query (without LIMIT/OFFSET)
   * @param offset Starting row offset (0-based)
   * @param limit  Maximum number of rows to return
   * @param params Query parameters (optional)
   * @return Future containing list of rows
   */
  def queryPage(
                 engine: Engine,
                 sql: String,
                 offset: Int,
                 limit: Int,
                 params: Seq[Any] = Seq.empty
               )(implicit ec: ExecutionContext): Future[List[Map[String, Any]]] =
    QueryOperations.queryPage(connectionPools, engine, sql, offset, limit, params)

  /**
   * Execute query and return an Iterator for lazy evaluation.
   * More Scala-idiomatic than queryConsumeAsync.
   * WARNING: The connection remains open until the iterator is exhausted or closed.
   *
   * @param engine    Engine to query
   * @param sql       SQL query string
   * @param params    Query parameters (optional)
   * @param fetchSize Number of rows to fetch at a time (default 1000)
   * @return Iterator of rows as Map[String, Any]
   */
  def queryIterator(
                     engine: Engine,
                     sql: String,
                     params: Seq[Any] = Seq.empty,
                     fetchSize: Int = 1000
                   ): Iterator[Map[String, Any]] with AutoCloseable =
    QueryOperations.queryIterator(connectionPools, engine, sql, params, fetchSize)

  /**
   * Execute query and consume rows one by one without loading all into memory.
   * Suitable for large result sets or ETL operations.
   *
   * @param engine     Engine to query
   * @param sql        SQL query string
   * @param params     Query parameters (optional)
   * @param consumeRow Function to process each row
   * @return Future[Unit] when processing completes
   */
  def queryConsumeAsync(
                         engine: Engine,
                         sql: String,
                         params: Seq[Any] = Seq.empty
                       )(consumeRow: Map[String, Any] => Unit)(implicit ec: ExecutionContext): Future[Unit] =
    QueryOperations.queryConsumeAsync(connectionPools, engine, sql, params)(consumeRow)

  /**
   * Execute EXPLAIN on a query and return the execution plan.
   * Useful for performance tuning and troubleshooting.
   *
   * @param engine Engine to query
   * @param sql    SQL query string to explain
   * @param params Query parameters (optional)
   * @return Future containing the execution plan as a formatted string
   */
  def explainQueryAsync(
                         engine: Engine,
                         sql: String,
                         params: Seq[Any] = Seq.empty
                       )(implicit ec: ExecutionContext): Future[String] =
    QueryOperations.explainQueryAsync(connectionPools, engine, sql, params)

  /**
   * Return a structured, plan-level resource and pruning estimate.
   */
  def estimateQueryAsync(
                          engine: Engine,
                          sql: String,
                          params: Seq[Any] = Seq.empty
                        )(implicit ec: ExecutionContext): Future[QueryResourceEstimate] =
    QueryOperations.estimateQueryAsync(connectionPools, engine, sql, params)

  // ==================== Table Operations (DDL) ====================
  /**
   * Execute update SQL (INSERT, UPDATE, DELETE, DDL, etc.).
   * Returns the affected row count.
   *
   * @param engine  Database engine
   * @param sql     SQL statement
   * @param params  Parameters (optional)
   * @param ec      Execution context
   * @return Affected row count
   */
  def executeUpdateAsync(
                          engine: Engine,
                          sql: String,
                          params: Seq[Any] = Seq.empty
                        )(implicit ec: ExecutionContext): Future[Int] =
    TableOperations.executeUpdate(connectionPools, engine, sql, params)

  /**
   * Get table schema information.
   * Returns column definitions, including names, types, and comments.
   *
   * @param engine    Database engine
   * @param database  Database name
   * @param tableName Table name
   * @param ec        Execution context
   * @return Table schema information
   */
  def describeTableAsync(
                          engine: Engine,
                          database: String,
                          tableName: String
                         )(implicit ec: ExecutionContext): Future[List[Map[String, Any]]] =
    TableOperations.describeTableAsync(connectionPools, engine, database, tableName)

  /**
   * Check whether the table exists.
   *
   * @param engine    Database engine
   * @param database  Database name
   * @param tableName Table name
   * @param ec        Execution context
   * @return Whether the table exists
   */
  def tableExistsAsync(
                   engine: Engine,
                   database: String,
                   tableName: String
                 )(implicit ec: ExecutionContext): Future[Boolean] =
    TableOperations.tableExistsAsync(connectionPools, engine, database, tableName)

  /**
   * Get or create a table.
   * Reuse an existing table or create a new one.
   *
   * @param engine    Database engine
   * @param database  Database name
   * @param tableName Table name
   * @param ec        Execution context
   * @return (database, table)
   */
  def createTableAsync(
                             engine: Engine,
                             database: String,
                             tableName: String,
                             columns: Seq[Column] = Seq.empty,
                             orderBy: String = "id"
                           )(implicit ec: ExecutionContext): Future[(String, String)] =
    TableOperations.createTableAsync(connectionPools, engine, database, tableName, columns, orderBy)

  /**
   * Delete a table asynchronously.
   *
   * @param engine           Database engine
   * @param database         Database name
   * @param tableName        Table name
   * @param throwIfNotExists Whether to throw if the table does not exist (default false)
   * @param ec               Execution context
   * @return Execution result
   */
  def dropTableAsync(
                      engine: Engine,
                      database: String,
                      tableName: String,
                      throwIfNotExists: Boolean = false
                    )(implicit ec: ExecutionContext): Future[Unit] =
    TableOperations.dropTableAsync(connectionPools, engine, database, tableName, throwIfNotExists)

  // ==================== Insert Operations (DML) ====================
  /**
   * Insert multi-column data asynchronously in streaming, parallel batches.
   *
   * @param engine      Database engine
   * @param database    Database name
   * @param tableName   Table name
   * @param columns     Column names
   * @param data        Data iterator for bounded streaming
   * @param batchSize   Batch size, default 1000
   * @param parallelism Parallelism in threads, default 4
   * @param ec          Execution context
   * @return Inserted row count
   */
  def insertBatchAsync(
                        engine: Engine,
                        database: String,
                        tableName: String,
                        columns: Seq[String],
                        data: Iterator[Seq[Any]],
                        batchSize: Int = 1000,
                        parallelism: Int = 4
                      )(implicit ec: ExecutionContext): Future[Long] =
    InsertOperations.insertBatch(connectionPools, engine, database, tableName, columns, data, batchSize, parallelism)

  /**
   * Insert RoaringBitmap values, creating or reusing the table.
   * Returns the database and table used.
   *
   * @param engine      Database engine
   * @param database    Database name
   * @param tableName   Table name
   * @param bitmap      RoaringBitmap object
   * @param batchSize   Batch size, default 1000
   * @param parallelism Parallelism in threads, default 4
   * @param ec          Execution context
   * @return (database, table, inserted row count)
   */
  def insertRoaringBitmapAsync(
                                          engine: Engine,
                                          database: String,
                                          tableName: String,
                                          bitmap: org.roaringbitmap.RoaringBitmap,
                                          batchSize: Int = 1000,
                                          parallelism: Int = 4
                                        )(implicit ec: ExecutionContext): Future[(String, String, Long)] = {
    for {
      (db, table) <- createTableAsync(engine, database, tableName)
      count <- InsertOperations.insertRoaringBitmapAsync(connectionPools, engine, s"$db.$table", bitmap, batchSize, parallelism)
    } yield (db, table, count)
  }

  /**
   * Insert integer IDs, creating or reusing the table.
   * Returns the database and table used.
   *
   * @param engine    Database engine
   * @param database  Database name
   * @param tableName Table name
   * @param ids       Integer ID array
   * @param batchSize Batch size, default 1000
   * @param ec        Execution context
   * @return (database, table, inserted row count)
   */
  def insertIdsAsync(
                                engine: Engine,
                                database: String,
                                tableName: String,
                                ids: Seq[Int],
                                batchSize: Int = 1000
                               )(implicit ec: ExecutionContext): Future[(String, String, Long)] = {
    for {
      (db, table) <- createTableAsync(engine, database, tableName)
      count <- InsertOperations.insertIdsAsync(connectionPools, engine, s"$db.$table", ids, batchSize)
    } yield (db, table, count)
  }


  // ==================== Connection Pool Lifecycle ====================

  def register(engine: Engine, config: EngineConfig): Unit =
    connectionPools.register(engine, config)

  /**
   * Returns the shared ConnectionPools instance used by all EngineUtils operations.
   * IT tests should register engines into this pool via registerEngine().
   */
  def getSharedPools: ConnectionPools = connectionPools

  /**
   * Register an engine config into the shared connection pool.
   * Must be called before any query/insert/DDL operations for that engine.
   * Used by IT test infrastructure to inject dynamic Testcontainers ports.
   */
  def registerEngine(engine: Engine, config: com.portofino.unifiedquery.config.EngineConfig): Unit =
    connectionPools.register(engine, config)

  /**
   * Close all connection pools.
   * Safe to call multiple times.
   */
  def closeAllPools(): Unit =
    connectionPools.closeAllPools()

  /**
   * Register a JVM shutdown hook to close all pools on exit.
   * Only registers once even if called multiple times.
   */
  def registerShutdownHook(): Unit =
    if (shutdownHookRegistered.compareAndSet(false, true)) {
      logger.info("Registering shutdown hook to close all connection pools")
      Runtime.getRuntime.addShutdownHook(new Thread(() => closeAllPools(), "unified-query-pool-shutdown"))
    }

  /**
   * Get statistics for a specific engine's pool, if initialized.
   */
  def getPoolStats(engine: Engine): Option[Map[String, Any]] =
    connectionPools.getPoolStats(engine)

  /**
   * Get statistics for all initialized pools.
   */
  def getAllPoolStats: Map[String, Map[String, Any]] =
    connectionPools.getAllPoolStats

  /**
   * Evict idle connections for a specific engine.
   */
  def evictIdleConnections(engine: Engine): Unit =
    connectionPools.evictIdleConnections(engine)

  /**
   * Close the connection pool for a single engine.
   */
  def closePool(engine: Engine): Unit =
    connectionPools.closePool(engine)

  /**
   * Preload connection pools for multiple engines at once.
   */
  def preloadPools(engineConfigs: Seq[(Engine, com.portofino.unifiedquery.config.EngineConfig)]): Unit =
    connectionPools.preloadPools(engineConfigs)

  /**
   * Return the list of engines with registered pools (config-registered only).
   */
  def getActiveEngines: Seq[Engine] =
    connectionPools.getActiveEngines

  /**
   * Check whether a connection pool (or config) exists for the given engine.
   */
  def hasPool(engine: Engine): Boolean =
    connectionPools.hasPool(engine)
}
