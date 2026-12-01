package com.portofino.unifiedquery.operations

import com.portofino.unifiedquery.{BaseIT, UQContainers}
import com.portofino.unifiedquery.config.{ClickHouseConfig, Column}
import com.portofino.unifiedquery.connector.{ClickHouseEngine, ConnectionPools, DorisEngine}
import com.portofino.unifiedquery.utils.EngineUtils
import org.scalatest.Tag
import org.slf4j.LoggerFactory

import java.util.concurrent.Executors
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.util.control.NonFatal

/**
 * Concurrent integration scenarios.
 *
 * Coverage:
 * - 50 concurrent mixed query/DDL operations across two engines
 * - Parallel batch insertion with parallelism 8 and integrity checks
 * - Concurrent creation of the same table
 * - Concurrent pool registration, borrowing, and shutdown
 */
class ConcurrencyIT extends BaseIT {

  private val logger = LoggerFactory.getLogger(getClass)

  // Inner query/DDL operations use the global execution context.
  private implicit val queryEc: ExecutionContext = ExecutionContext.global

  // Use a separate pool for outer tasks so blocked workers do not starve inner Futures.
  private val taskEc: ExecutionContext = ExecutionContext.fromExecutor(
    Executors.newFixedThreadPool(64))

  test("Concurrent queries: 50 mixed operations across two engines", Tag("integration")) {
    val tableName = s"it_conc_query_${System.currentTimeMillis()}"
    try {
      // Prepare data.
      val ids = 1 to 100
      Await.result(EngineUtils.insertIdsAsync(DorisEngine, "test", tableName, ids), 60.seconds)
      Await.result(EngineUtils.insertIdsAsync(ClickHouseEngine, "default", tableName, ids), 60.seconds)

      val tasks = (1 to 50).map { i =>
        Future {
          val engine = if (i % 2 == 0) DorisEngine else ClickHouseEngine
          val db = if (engine == DorisEngine) "test" else "default"
          i % 5 match {
            case 0 => // Query all rows.
              val rows = Await.result(
                EngineUtils.queryAsync(engine, s"SELECT COUNT(*) AS cnt FROM $db.$tableName"), 30.seconds)
              assert(rows.head("cnt").toString.toInt == 100, s"task $i: expected 100 rows")
            case 1 => // Query a page.
              val rows = Await.result(
                EngineUtils.queryPage(engine, s"SELECT * FROM $db.$tableName ORDER BY id", 0, 10), 30.seconds)
              assert(rows.size == 10, s"task $i: expected 10 paginated rows")
            case 2 => // Query the first row.
              val first = Await.result(
                EngineUtils.queryFirst(engine, s"SELECT * FROM $db.$tableName ORDER BY id"), 30.seconds)
              assert(first.isDefined && first.get("id").toString == "1", s"task $i: expected first-row id 1")
            case 3 => // Check table existence.
              val exists = Await.result(
                EngineUtils.tableExistsAsync(engine, db, tableName), 30.seconds)
              assert(exists, s"task $i: expected table to exist")
            case 4 => // Describe the table.
              val cols = Await.result(
                EngineUtils.describeTableAsync(engine, db, tableName), 30.seconds)
              assert(cols.nonEmpty, s"task $i: expected table columns")
          }
        }(taskEc)
      }

      Await.result(Future.sequence(tasks.toList), 60.seconds)
    } finally {
      dropQuietly(EngineUtils.dropTableAsync(DorisEngine, "test", tableName))
      dropQuietly(EngineUtils.dropTableAsync(ClickHouseEngine, "default", tableName))
    }
  }

  test("Parallel insertion: verify 10000 rows with parallelism 8", Tag("integration")) {
    val tableName = s"it_conc_insert_${System.currentTimeMillis()}"
    try {
      val columns = Seq("id", "name", "age")
      // insertBatchAsync does not create a table; create it first.
      Await.result(
        EngineUtils.createTableAsync(DorisEngine, "test", tableName,
          Seq(Column("id", "INT"), Column("name", "VARCHAR(50)"), Column("age", "INT"))),
        60.seconds
      )
      val data = (1 to 10000).map { i =>
        Seq[Any](i, s"user_$i", 20 + (i % 50))
      }.iterator

      val inserted = Await.result(
        EngineUtils.insertBatchAsync(
          DorisEngine, "test", tableName, columns, data,
          batchSize = 500, parallelism = 8
        ),
        120.seconds
      )
      assert(inserted == 10000, s"expected 10000 inserted rows, got $inserted")

      val count = Await.result(
        EngineUtils.queryAsync(DorisEngine, s"SELECT COUNT(*) AS cnt FROM test.$tableName"), 60.seconds)
      assert(count.head("cnt").toString.toInt == 10000, s"expected COUNT 10000, got ${count.head("cnt")}")

      // Verify DISTINCT count equals the total.
      val distinct = Await.result(
        EngineUtils.queryAsync(DorisEngine, s"SELECT COUNT(DISTINCT id) AS cnt FROM test.$tableName"), 60.seconds)
      assert(distinct.head("cnt").toString.toInt == 10000, "Parallel insertion must not duplicate IDs")
    } finally {
      dropQuietly(EngineUtils.dropTableAsync(DorisEngine, "test", tableName))
    }
  }

  test("Concurrent table creation: 20 createTableAsync calls for one name", Tag("integration")) {
    val tableName = s"it_conc_create_${System.currentTimeMillis()}"
    try {
      val tasks = (1 to 20).map { _ =>
        EngineUtils.createTableAsync(DorisEngine, "test", tableName)(queryEc)
      }
      // A successful Future.sequence means all tasks completed. createTableAsync checks first;
      // concurrent calls rely on CREATE TABLE IF NOT EXISTS; some may report already exists.
      // The final assertion requires the table to exist.
      Await.result(Future.sequence(tasks.toList), 120.seconds)

      val exists = Await.result(
        EngineUtils.tableExistsAsync(DorisEngine, "test", tableName), 30.seconds)
      assert(exists, "The table must exist after concurrent creation")
    } finally {
      dropQuietly(EngineUtils.dropTableAsync(DorisEngine, "test", tableName))
    }
  }

  test("Pool race: concurrent register/getOrCreateDataSource/closePool does not crash", Tag("integration")) {
    val pools = new ConnectionPools()
    val uq = UQContainers.getInstance()
    val config = ClickHouseConfig(
      host = uq.getClickHouseHost,
      port = uq.getClickHousePort.toString,
      username = UQContainers.CLICKHOUSE_USER,
      password = UQContainers.CLICKHOUSE_PASSWORD,
      protocol = "clickhouse"
    )

    // Register first and verify the pool can borrow a connection.
    pools.register(ClickHouseEngine, config)
    val probe = pools.getOrCreateDataSource(ClickHouseEngine).getConnection
    probe.close()

    val tasks = (1 to 40).map { i =>
      Future {
        i % 4 match {
          case 0 => pools.register(ClickHouseEngine, config) // Replace the pool.
          case 1 => // Borrowing may be rejected if concurrent closePool removes the config.
            try pools.getOrCreateDataSource(ClickHouseEngine).getConnection.close()
            catch {
              case _: IllegalStateException => () // Concurrent closePool removed the config.
              case _: java.sql.SQLException => () // The pool closed while borrowing.
            }
          case 2 => pools.closePool(ClickHouseEngine)
          case 3 => pools.hasPool(ClickHouseEngine)
        }
      }(taskEc)
    }
    // Unexpected exceptions outside case 1 fail the test.
    Await.result(Future.sequence(tasks.toList), 60.seconds)

    // Verify the pool remains usable after re-registration.
    pools.register(ClickHouseEngine, config)
    val finalConn = pools.getOrCreateDataSource(ClickHouseEngine).getConnection
    finalConn.close()
    pools.closeAllPools()
  }

  /** Clean up tables in finally; log cleanup failures without hiding the test result. */
  private def dropQuietly(f: => Future[Unit]): Unit =
    try Await.result(f, 30.seconds)
    catch {
      case NonFatal(e) => logger.warn(s"Failed to drop table during cleanup: ${e.getMessage}")
    }
}
