package com.portofino.unifiedquery

import com.portofino.unifiedquery.config.{CatalogPrivilegeConfig, ClickHouseConfig, Column, GravitinoConfig}
import com.portofino.unifiedquery.connector.{CatalogPrivilegeClient, ClickHouseEngine, ClickHouseMetadataClient, GravitinoClient}
import com.portofino.unifiedquery.service.PrivilegeCatalogService
import com.portofino.unifiedquery.utils.{EngineUtils, EngineUtilsJava}

import scala.concurrent.{Await, ExecutionContext}
import scala.concurrent.duration._
import scala.concurrent.ExecutionContext.Implicits.global

object Main extends App {

  // 1. Test configuration loading
  def testConfig(): ClickHouseConfig = {

    val config = ClickHouseConfig("/application.yml")

    println(s"ClickHouse configuration:")
    println(s"  host: ${config.host}")
    println(s"  port: ${config.port}")


    println("\n[1] Configuration loading check PASSED!")
    println()

    EngineUtils.register(ClickHouseEngine, config)
    config
  }

  // 2. Test query operations
  def testQueryOperations(): Unit = {
    println("=" * 60)
    println("[2] Test query operations")
    println("=" * 60)

    try {
      // 2.1 Query all rows
      println("[2.1] queryAsync - SELECT count(*)")
      val countResult = Await.result(
        EngineUtils.queryAsync(ClickHouseEngine, "SELECT count(*) as count_num FROM example_db.test_table"),
        10.seconds
      )
      println(s"  Result: $countResult")

      // 2.2 Query one row
      println("\n[2.2] queryFirst - SELECT * LIMIT 1")
      val firstResult = Await.result(
        EngineUtils.queryFirst(ClickHouseEngine, "SELECT * FROM example_db.test_table"),
        10.seconds
      )
      println(s"  Result: $firstResult")

      // 2.3 Query a page
      println("\n[2.3] queryPage - LIMIT 5 OFFSET 0")
      val pageResult = Await.result(
        EngineUtils.queryPage(ClickHouseEngine, "SELECT * FROM example_db.test_table", offset = 0, limit = 5),
        10.seconds
      )
      println(s"  Result: $pageResult")

      // 2.4 Execution plan
      println("\n[2.4] explainQueryAsync")
      val plan = Await.result(
        EngineUtils.explainQueryAsync(ClickHouseEngine, "SELECT * FROM example_db.test_table"),
        10.seconds
      )
      println(s"  Execution plan: ${plan}")

      println("\n[2] Query operation check PASSED!")
    } catch {
      case e: Exception =>
        println(s"\n[2] Query operation check FAILED: ${e.getMessage}")
        e.printStackTrace()
    }
  }

  // 3. Test table operations
  def testTableOperations(): Unit = {
    println("\n" + "=" * 60)
    println("[3] Test table operations")
    println("=" * 60)

    try {
      // 3.1 check whether the table exists
      println("[3.1] tableExistsAsync - check whether the table exists")
      val exists = Await.result(
        EngineUtils.tableExistsAsync(ClickHouseEngine, "example_db", "test_scala_table"),
        10.seconds
      )
      println(s"  example_db.test_scala_table exists: $exists")

      // 3.2 Create the table
      println("\n[3.2] createTableAsync - create a table with custom columns")
      val columns = Seq(
        Column("id", "UInt32", "User ID"),
        Column("name", "String", "Username"),
        Column("age", "UInt32", "Age"),
        Column("city", "String", "City")
      )
      val (db, table) = Await.result(
        EngineUtils.createTableAsync(ClickHouseEngine, "example_db", "test_scala_table", columns),
        10.seconds
      )
      println(s"  Table created: $db.$table")

      // 3.3 inspect table schema
      println("\n[3.3] describeTableAsync - inspect table schema")
      val schema = Await.result(
        EngineUtils.describeTableAsync(ClickHouseEngine, "example_db", "test_scala_table"),
        10.seconds
      )
      println(s"  Table schema: $schema")
      println("\n[3] Table operation check PASSED!")
    } catch {
      case e: Exception =>
        println(s"\n[3] Table operation check FAILED: ${e.getMessage}")
        e.printStackTrace()
    }
  }

  // 4. Test insert operations
  def testInsertOperations(): Unit = {
    println("\n" + "=" * 60)
    println("[4] Test insert operations")
    println("=" * 60)

    try {
      // 4.1 Single-threaded insertion
      println("[4.1] insertBatchAsync - single-threaded batch insertion")
      val columns = Seq("id", "name", "age", "city")
      val data = (1 to 200).map { i =>
        Seq(i, s"user_$i", 20 + (i % 50), s"city_${i % 10}")
      }.iterator

      val inserted1 = Await.result(
        EngineUtils.insertBatchAsync(
          ClickHouseEngine, "example_db", "test_scala_table", columns, data,
          batchSize = 50, parallelism = 1
        ),
        60.seconds
      )
      println(s"  Inserted $inserted1 rows serially")

      // 4.2 Parallel insertion
      println("\n[4.2] insertBatchAsync - parallel batch insertion")
      val dataParallel = (2000 to 4000).map { i =>
        Seq(i, s"user_$i", 20 + (i % 50), s"city_${i % 10}")
      }.iterator

      val inserted2 = Await.result(
        EngineUtils.insertBatchAsync(
          ClickHouseEngine, "example_db", "test_scala_table", columns, dataParallel,
          batchSize = 200, parallelism = 4),
        60.seconds
      )
      println(s"  Inserted $inserted2 rows in parallel")

      // 4.3 Verify by query
      println("\n[4.3] Verify by query - SELECT count(*)")
      val countResult = Await.result(
        EngineUtils.queryAsync(ClickHouseEngine, "SELECT count(*) as cnt FROM example_db.test_scala_table"),
        10.seconds
      )
      println(s"  Total rows: $countResult")

      // 4.4 Query sample rows
      println("\n[4.4] Query sample rows - SELECT * LIMIT 5")
      val sampleData = Await.result(
        EngineUtils.queryAsync(ClickHouseEngine, "SELECT * FROM example_db.test_scala_table LIMIT 5"),
        10.seconds
      )
      sampleData.foreach(row => println(s"  $row"))

      // 3.4 Drop the table
      println("\n[4.5] dropTableAsync - Drop the table")
      val results = Await.result(
        EngineUtils.dropTableAsync(ClickHouseEngine, "example_db", "test_scala_table"),
        10.seconds
      )
      println(s"  Table dropped: $results")

      println("\n[4] Insert operation check PASSED!")
    } catch {
      case e: Exception =>
        println(s"\n[4] Insert operation check FAILED: ${e.getMessage}")
        e.printStackTrace()
    }
  }

  // 5. Test direct ClickHouse metadata queries
  def testMetadataClient(): Unit = {
    println("\n" + "=" * 60)
    println("[5] Test ClickHouseMetadataClient")
    println("=" * 60)
    val config = ClickHouseConfig("/application.yml")
    val client = new ClickHouseMetadataClient(config)
    try {

      // 5.1 fetch schemas
      println("[5.1] fetchSchemas - fetch schemas")
      val schemasJson = client.fetchSchemas()
      println(s"  $schemasJson")

      // 5.2 fetch tables
      println("\n[5.2] fetchTables - fetch tables")
      val tablesJson = client.fetchTables("example_db")
      println(s"  $tablesJson")
      println("\n[5.2.1] fetchTables - fetch tables")
      val tablesJson2 = client.fetchTables()
      println(s"  $tablesJson2")

      // 5.3 fetch columns
      println("\n[5.3] fetchColumns - fetch columns")
      val columnsJson = client.fetchColumns("example_db", "test_table")
      println(s"  $columnsJson")

      // 5.3.1 fetch detailed columns, including keys
      println("\n[5.3.1] fetchColumnDetails - fetch detailed columns")
      val detailsJson = client.fetchColumnDetails("example_db", "test_table")
      println(s"  $detailsJson")

//      // 5.4 fetch all metadata
      println("\n[5.4] fetchAllMetadata - fetch all metadata")
      val allJson = client.fetchAllMetadata()
      println(s"  $allJson")

      println("\n[5] ClickHouseMetadataClient check PASSED!")
    } catch {
      case e: Exception =>
        println(s"\n[5] ClickHouseMetadataClient check FAILED: ${e.getMessage}")
        e.printStackTrace()
    } finally {
        client.close()
    }
  }


  // Load GravitinoConfig; JVM properties may override application.yml defaults.
  // 6. Test Gravitino metadata queries
  def testGravitinoClient(): Unit = {
    println("\n" + "=" * 60)
    println("[6] Test GravitinoClient")
    println("=" * 60)

    try {
      val config = GravitinoConfig("/application.yml")
      val client = new GravitinoClient(config)

      // Arguments may also be supplied directly.
      // val client = new GravitinoClient("http://127.0.0.1:8090", "metalake_demo", Some("admin"), Some("DEMO_123456"))

      // 6.1 fetch catalogs
      println("[6.1] fetchCatalogs - fetch catalogs")
      val catalogsJson = client.fetchCatalogs()
      println(s"  $catalogsJson")

      // 6.2 fetch schemas
      println("\n[6.2] fetchSchemas - fetch schemas")
      val schemasJson = client.fetchSchemas("clickhouse")
      println(s"  $schemasJson")

      // 6.3 fetch tables
      println("\n[6.3] fetchTables - fetch tables")
      val tablesJson = client.fetchTables("clickhouse", "example_db")
      println(s"  $tablesJson")

      // 6.4 fetch columns
      println("\n[6.4] fetchColumns - fetch columns")
      val columnsJson = client.fetchColumns("clickhouse", "example_db", "test_table")
      println(s"  $columnsJson")

      // 6.5 fetch all metadata
      println("\n[6.5] fetchAllMetadata - fetch all metadata")
      val allJson = client.fetchAllMetadata()
      println(s"  ${allJson}")

      println("\n[6] GravitinoClient check PASSED!")
    } catch {
      case e: Exception =>
        println(s"\n[6] GravitinoClient check FAILED: ${e.getMessage}")
        e.printStackTrace()
    }
  }

  // 7. Test CatalogService privilege queries
  def testCatalogService(): Unit = {
    println("\n" + "=" * 60)
    println("[7] Test CatalogService")
    println("=" * 60)

    try {
      val privilegeConfig = CatalogPrivilegeConfig("/application.yml")
      val privilegeClient = new CatalogPrivilegeClient(privilegeConfig)

      val chConfig = ClickHouseConfig("/application.yml")
      val metadataClient = new ClickHouseMetadataClient(chConfig)

      val catalogService = new PrivilegeCatalogService(privilegeClient, metadataClient)

      println("[7.1] listDatabases - list databases visible to the current identity")
      val databasesJson = catalogService.privilegeFetchSchemas()
      println(s"  $databasesJson")

      println(s"\n[7.2] listTables - list tables in example_catalog")
      val tablesJson = catalogService.privilegeFetchTables("test_db")
      println(s"  $tablesJson")

      println(s"\n[7.3] describeTable - list table columns")
      val columnsJson = catalogService.privilegeFetchColumns("test_db", "cohort_assets")
      println(s"  $columnsJson")

      println("\n[7] CatalogService check PASSED!")
    } catch {
      case e: Exception =>
        println(s"\n[7] CatalogService check FAILED: ${e.getMessage}")
        e.printStackTrace()
    }
  }

  // 8. Test the Java-friendly EngineUtilsJava facade
  def testEngineUtilsJava(): Unit = {
    println("\n" + "=" * 60)
    println("[8] Test EngineUtilsJava")
    println("=" * 60)

    try {
      println("[8.1] query - query without parameters")
      val t0 = System.currentTimeMillis()
      val json = EngineUtilsJava.query(ClickHouseEngine, "SELECT 1 AS num")
      println(s"[${System.currentTimeMillis() - t0}ms] $json")

      println("\n[8.2] query - query with parameters")
      val json2 = EngineUtilsJava.query(ClickHouseEngine, "SELECT ? AS a, ? AS b", Array[Any](42, "hello"))
      println(json2)

      println("\n[8.3] execute - create and drop a temporary table")
      EngineUtilsJava.execute(ClickHouseEngine, "DROP TABLE IF EXISTS example_db.engine_utils_java_test")
      val affected = EngineUtilsJava.execute(ClickHouseEngine,
        "CREATE TABLE IF NOT EXISTS example_db.engine_utils_java_test (id UInt32) ENGINE = MergeTree() ORDER BY id")
      println(s"CREATE TABLE affected: $affected")

      println("\n[8.4] insert - insert 10000 rows in batches")
      val data = (0 until 10000).map(i => Array[Any](i + 1)).toArray
      val t1 = System.currentTimeMillis()
      val count = EngineUtilsJava.insert(ClickHouseEngine, "example_db", "engine_utils_java_test",
        Array("id"), data, 2000, 4)
      println(s"[${System.currentTimeMillis() - t1}ms] Inserted: $count")

      println("\n[8.5] query - verify inserted rows")
      val verify = EngineUtilsJava.query(ClickHouseEngine, "SELECT * FROM example_db.engine_utils_java_test limit 5")
      println(verify)

      EngineUtilsJava.execute(ClickHouseEngine, "DROP TABLE IF EXISTS example_db.engine_utils_java_test")

      println("\n[8] EngineUtilsJava check PASSED!")
    } catch {
      case e: Exception =>
        println(s"\n[8] EngineUtilsJava check FAILED: ${e.getMessage}")
        e.printStackTrace()
    }
  }

  // Main entry point
  println("=" * 60)
  println("Unified Query Scala feature checks")
  println("=" * 60)
  println()

  val config = testConfig()
//  testQueryOperations()
//  testTableOperations()
//  testInsertOperations()
  testMetadataClient()
  testGravitinoClient()
  testCatalogService()
//  testEngineUtilsJava()

  println()
  println("=" * 60)
  println("All checks completed!")
  println("=" * 60)
}
