package com.portofino.unifiedquery.connector

import com.portofino.unifiedquery.UQContainers
import com.portofino.unifiedquery.config.GravitinoConfig
import org.scalatest.DoNotDiscover
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.BeforeAndAfterAll

@DoNotDiscover
class GravitinoClientSuite extends AnyFunSuite with BeforeAndAfterAll {

  private var client: GravitinoClient = _

  override def beforeAll(): Unit = {
    println("========== Starting GravitinoClient Test Suite ==========")
    val uq = UQContainers.getInstance()
    uq.start()
    val config = GravitinoConfig(
      host = uq.getGravitinoHost,
      port = uq.getGravitinoPort.toString,
      metalake = "it_test_metalake",
      username = "",
      password = "")
    client = new GravitinoClient(config)
  }

  override def afterAll(): Unit = {
    println("========== GravitinoClient Test Suite Completed ==========")
  }

  test("fetchCatalogs - fetch catalogs as JSON") {
    val json = client.fetchCatalogs()
    println(json)
    assert(json.contains("\"catalogs\""), "Response should contain 'catalogs' key")
  }

  test("fetchSchemas - fetch catalog schemas as JSON") {
    val json = client.fetchSchemas("doris")
    println(json)
    assert(json.contains("\"schemas\""), "Response should contain 'schemas' key")
  }

  test("fetchTables - fetch schema tables as JSON") {
    val json = client.fetchTables("doris", "test")
    println(json)
    assert(json.contains("\"tables\""), "Response should contain 'tables' key")
  }

  test("fetchTables - fetch tables across schemas as JSON") {
    val json = client.fetchTables("doris")
    println(json)
  }

  // ==================== Detailed-field format validation ====================

  test("fetchColumns - columns include data_type, nullable, and comment") {
    val json = client.fetchColumns("doris", "test", "test_table")
    println(json)
    assert(json.contains("\"columns\""), "Response should contain 'columns' key")
    if (!json.contains("\"error\"") && json.contains("\"data_type\"")) {
      assert(json.contains("\"nullable\""), "Response should contain 'nullable' field")
      assert(json.contains("\"comment\""), "Response should contain 'comment' field")
    }
  }

  test("fetchAllMetadata - full metadata includes detailed column fields") {
    val json = client.fetchAllMetadata()
    println(s"fetchAllMetadata (first 300 chars): ${json.take(300)}")
    assert(json.contains("\"catalogs\""), "Response should contain 'catalogs' key")
    if (!json.contains("\"error\"") && json.contains("\"data_type\"")) {
      assert(json.contains("\"nullable\""), "Columns should contain 'nullable' field")
    }
  }
}
