package com.portofino.unifiedquery.utils

import com.portofino.unifiedquery.UQContainers
import com.portofino.unifiedquery.config.ClickHouseConfig
import com.portofino.unifiedquery.connector.ClickHouseEngine
import org.scalatest.DoNotDiscover
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.BeforeAndAfterAll

@DoNotDiscover
class EngineUtilsJavaSuite extends AnyFunSuite with BeforeAndAfterAll {

  private val testDb = "test"
  private val testTable = "test_java_suite"

  override def beforeAll(): Unit = {
    println("========== Starting EngineUtilsJava Test Suite ==========")
    val uq = UQContainers.getInstance()
    uq.start()
    EngineUtilsJava.register(
      ClickHouseEngine,
      ClickHouseConfig(
        host = uq.getClickHouseHost,
        port = uq.getClickHousePort.toString,
        username = UQContainers.CLICKHOUSE_USER,
        password = UQContainers.CLICKHOUSE_PASSWORD,
        protocol = "clickhouse"))
  }

  override def afterAll(): Unit = {
    EngineUtilsJava.execute(ClickHouseEngine, s"DROP TABLE IF EXISTS $testDb.$testTable")
    println("========== EngineUtilsJava Test Suite Completed ==========")
  }

  test("query - query without parameters") {
    println("Testing query without params")
    val t0 = System.currentTimeMillis()
    val json = EngineUtilsJava.query(ClickHouseEngine, "SELECT 1 AS num")
    println(s"[${System.currentTimeMillis() - t0}ms] query")
    println(json)
  }

  test("query - query with parameters") {
    println("Testing query with params")
    val json = EngineUtilsJava.query(
      ClickHouseEngine,
      "SELECT ? AS col1, ? AS col2",
      Array[Any](42, "hello")
    )
    println(json)
  }

  test("execute - create a table") {
    println("Testing execute - create table")
    EngineUtilsJava.execute(ClickHouseEngine,
      s"DROP TABLE IF EXISTS $testDb.$testTable")
    val rows = EngineUtilsJava.execute(ClickHouseEngine,
      s"CREATE TABLE IF NOT EXISTS $testDb.$testTable (id UInt32, name String, age UInt32) ENGINE = MergeTree() ORDER BY id")
    println(s"CREATE TABLE affected: $rows")
  }

  test("insert - batch insert a small dataset") {
    val t0 = System.currentTimeMillis()
    val count = EngineUtilsJava.insert(
      ClickHouseEngine, testDb, testTable,
      Array("id", "name", "age"),
      Array(
        Array[Any](1, "Alice", 25),
        Array[Any](2, "Bob", 30),
        Array[Any](3, "Carol", 28),
        Array[Any](4, "Dave", 35),
        Array[Any](5, "Eve", 22)
      )
    )
    println(s"[${System.currentTimeMillis() - t0}ms] insert")
    println(s"Inserted: $count")
  }

  test("insert - batch insert a large dataset") {
    // generate 10000 rows
    val data = (0 until 10000).map(i => Array[Any](i + 100, s"user_$i", 20 + (i % 50))).toArray
    val t0 = System.currentTimeMillis()
    val count = EngineUtilsJava.insert(
      ClickHouseEngine, testDb, testTable,
      Array("id", "name", "age"),
      data,
      2000, // batchSize
      4     // parallelism
    )
    println(s"[${System.currentTimeMillis() - t0}ms] insert (10000 rows, batch=2000, parallelism=4)")
    println(s"Inserted: $count")
  }

  test("query - verify inserted rows") {
    println("Testing query to verify insert")
    val t0 = System.currentTimeMillis()
    val countJson = EngineUtilsJava.query(
      ClickHouseEngine,
      s"SELECT count(*) AS cnt FROM $testDb.$testTable"
    )
    println(s"[${System.currentTimeMillis() - t0}ms] query count")
    println(countJson)

    val rowsJson = EngineUtilsJava.query(
      ClickHouseEngine,
      s"SELECT * FROM $testDb.$testTable LIMIT 5"
    )
    println("First 5 rows:")
    println(rowsJson)
  }

  test("query - verify a parameterized query") {
    println("Testing parameterized query")
    val json = EngineUtilsJava.query(
      ClickHouseEngine,
      s"SELECT * FROM $testDb.$testTable WHERE age > ? LIMIT 3",
      Array[Any](30)
    )
    println(json)
  }

  test("execute - create and drop a table with DDL") {
    println("Testing execute - drop table")
    EngineUtilsJava.execute(ClickHouseEngine,
      s"CREATE TABLE IF NOT EXISTS $testDb.${testTable}_tmp (id UInt32) ENGINE = MergeTree() ORDER BY id")
    println(s"${testTable}_tmp created")

    val rows = EngineUtilsJava.execute(ClickHouseEngine,
      s"DROP TABLE IF EXISTS $testDb.${testTable}_tmp")
    println(s"${testTable}_tmp dropped, affected: $rows")
  }
}
