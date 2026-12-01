package com.portofino.unifiedquery.service

import com.portofino.unifiedquery.config.ClickHouseConfig
import com.portofino.unifiedquery.connector.{CatalogPrivilegeClient, ClickHouseMetadataClient}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.{BeforeAndAfterAll, Tag}

/**
 * PrivilegeCatalogService integration tests
 *
 * Requires an external Catalog API and ClickHouse service. Supply the Catalog URL and token via
 * CATALOG_PRIVILEGE_URL / CATALOG_PRIVILEGE_ACCESS_TOKEN .
 * Covers the privilegeFetchTables table_name_en field,
 * the privilegeFetchColumns fetchColumnDetails integration,
 * and listTableComments error handling.
 */
class PrivilegeCatalogServiceSuite extends AnyFunSuite with BeforeAndAfterAll {

  private var service: PrivilegeCatalogService = _
  private var metadataClient: ClickHouseMetadataClient = _

  override def beforeAll(): Unit = {
    println("========== Starting PrivilegeCatalogService Test Suite ==========")
    val privilegeUrl = sys.env.get("CATALOG_PRIVILEGE_URL")
      .filter(_.nonEmpty)
      .getOrElse("http://localhost:18080/api/v1/catalog/privileges")
    val privilegeToken = sys.env.getOrElse("CATALOG_PRIVILEGE_ACCESS_TOKEN", "")
    val privilegeClient = new CatalogPrivilegeClient(privilegeUrl, privilegeToken)
    val chConfig = ClickHouseConfig("/application.yml")
    metadataClient = new ClickHouseMetadataClient(chConfig)
    service = new PrivilegeCatalogService(privilegeClient, metadataClient)
  }

  override def afterAll(): Unit = {
    metadataClient.close()
    println("========== PrivilegeCatalogService Test Suite Completed ==========")
  }

  test("privilegeFetchSchemas - retrieve databases accessible to the current identity", Tag("integration")) {
    val json = service.privilegeFetchSchemas()
    println(json)
    assert(json.contains("\"schemas\""), "Response should contain 'schemas'")
    assert(!json.contains("\"error\":"), "Expected a successful privilege response")
  }

  test("privilegeFetchTables - table_name contains the comment and table_name_en the table name for authorization", Tag("integration")) {
    val dbName = "test_db"
    val json = service.privilegeFetchTables(dbName)
    println(json)
    assert(json.contains("\"tables\""), "Response should contain 'tables' key")
    assert(!json.contains("\"error\":"), "Expected a successful privilege response")
    assert(json.contains("\"table_name\""), "Response should contain 'table_name' field")
    assert(json.contains("\"table_name_en\""), "Response should contain 'table_name_en' field")
  }

  test("privilegeFetchTables - return empty tables for an unauthorized database", Tag("integration")) {
    val json = service.privilegeFetchTables("___no_access_db___")
    println(json)
    assert(json.contains("\"tables\":[]"), "Response should contain an empty table list")
  }

  test("privilegeFetchColumns - return enriched fields from fetchColumnDetails", Tag("integration")) {
    val dbName = "test_db"
    val tableNameEn = "cohort_assets"
    val json = service.privilegeFetchColumns(dbName, tableNameEn)
    println(json)
    assert(json.contains("\"columns\""), "Response should contain 'columns' key")
    assert(!json.contains("\"error\":"), "Expected a successful privilege response")
    assert(json.contains("\"type\""), "Response should contain 'type' field (from fetchColumnDetails)")
    assert(json.contains("\"isPrimaryKey\""), "Response should contain 'isPrimaryKey' field")
    assert(json.contains("\"indexTags\""), "Response should contain 'indexTags' field")
    assert(json.contains("\"defaultValue\""), "Response should contain 'defaultValue' field")
  }

  test("privilegeFetchColumns - return empty columns and an error for an unauthorized table", Tag("integration")) {
    val json = service.privilegeFetchColumns("test_db", "___no_access_table___")
    println(json)
    assert(json.contains("\"error\""), "Response should contain 'error' for unauthorized access")
  }

  test("clearCache - reload after clearing the cache", Tag("integration")) {
    service.clearCache()
    val json = service.privilegeFetchSchemas()
    println(json)
    assert(json.contains("\"schemas\""), "Should still work after cache clear")
    assert(!json.contains("\"error\":"), "Expected a successful privilege response after cache clear")
  }
}
