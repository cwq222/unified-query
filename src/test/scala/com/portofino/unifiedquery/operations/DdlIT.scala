package com.portofino.unifiedquery.operations

import com.portofino.unifiedquery.BaseIT
import com.portofino.unifiedquery.config.Column
import com.portofino.unifiedquery.connector.{ClickHouseEngine, DorisEngine}
import com.portofino.unifiedquery.utils.EngineUtils
import org.scalatest.Tag

import scala.concurrent.Await
import scala.concurrent.duration._

class DdlIT extends BaseIT {

  implicit val ec: scala.concurrent.ExecutionContext = scala.concurrent.ExecutionContext.global

  test("explainQueryAsync returns a Doris plan", Tag("integration")) {
    val plan = Await.result(
      EngineUtils.explainQueryAsync(DorisEngine, "SELECT 1"), 30.seconds)
    assert(plan.nonEmpty)
    // Doris EXPLAIN contains keywords such as OLAP or AGG.
    assert(plan.toLowerCase.contains("result") || plan.toLowerCase.contains("select"))
  }

  test("explainQueryAsync returns a ClickHouse plan", Tag("integration")) {
    val plan = Await.result(
      EngineUtils.explainQueryAsync(ClickHouseEngine, "SELECT 1 AS test"), 30.seconds)
    assert(plan.nonEmpty)
    assert(plan.toLowerCase.contains("expression") || plan.toLowerCase.contains("header"))
  }

  test("describeTableAsync returns column definitions", Tag("integration")) {
    val tableName = s"it_ddl_${System.currentTimeMillis()}"
    try {
      Await.result(EngineUtils.insertIdsAsync(DorisEngine, "test", tableName, Seq(1)), 60.seconds)

      val columns = Await.result(
        EngineUtils.describeTableAsync(DorisEngine, "test", tableName), 30.seconds)
      assert(columns.nonEmpty)
      // Must include the id column.
      val idCol = columns.find(_.getOrElse("Field", "").toString == "id")
      assert(idCol.isDefined, s"id column not found in ${columns.map(_.get("Field"))}")
    } finally {
      Await.result(EngineUtils.dropTableAsync(DorisEngine, "test", tableName), 30.seconds)
    }
  }

  test("tableExistsAsync detects table existence", Tag("integration")) {
    val tableName = s"it_te_${System.currentTimeMillis()}"
    try {
      // Not present.
      val before = Await.result(
        EngineUtils.tableExistsAsync(DorisEngine, "test", tableName), 30.seconds)
      assert(!before)

      // Create the table.
      Await.result(EngineUtils.insertIdsAsync(DorisEngine, "test", tableName, Seq(1)), 60.seconds)

      // Now present.
      val after = Await.result(
        EngineUtils.tableExistsAsync(DorisEngine, "test", tableName), 30.seconds)
      assert(after)
    } finally {
      Await.result(EngineUtils.dropTableAsync(DorisEngine, "test", tableName), 30.seconds)
    }
  }

  test("executeUpdateAsync creates and drops a table", Tag("integration")) {
    val tableName = s"it_eu_${System.currentTimeMillis()}"
    try {
      // CREATE TABLE through executeUpdate.
      val createResult = Await.result(
        EngineUtils.executeUpdateAsync(ClickHouseEngine,
          s"CREATE TABLE IF NOT EXISTS default.$tableName (id UInt32) ENGINE = MergeTree() ORDER BY id"),
        30.seconds)
      assert(createResult == 0) // DDL returns zero affected rows.

      // Verify table existence.
      val exists = Await.result(
        EngineUtils.tableExistsAsync(ClickHouseEngine, "default", tableName), 30.seconds)
      assert(exists)
    } finally {
      // DROP TABLE
      Await.result(
        EngineUtils.executeUpdateAsync(ClickHouseEngine,
          s"DROP TABLE IF EXISTS default.$tableName"), 30.seconds)
    }
  }

  test("createTableAsync uses custom columns", Tag("integration")) {
    val tableName = s"it_ct_${System.currentTimeMillis()}"
    try {
      val columns = Seq(
        Column("id", "INT", "\u7528\u6237ID"),
        Column("name", "VARCHAR(100)", "\u7528\u6237\u540d"),
        Column("age", "INT", "\u5e74\u9f84")
      )
      Await.result(
        EngineUtils.createTableAsync(DorisEngine, "test", tableName, columns), 30.seconds)

      val exists = Await.result(
        EngineUtils.tableExistsAsync(DorisEngine, "test", tableName), 30.seconds)
      assert(exists)

      val desc = Await.result(
        EngineUtils.describeTableAsync(DorisEngine, "test", tableName), 30.seconds)
      assert(desc.size >= 3)
    } finally {
      Await.result(EngineUtils.dropTableAsync(DorisEngine, "test", tableName), 30.seconds)
    }
  }
}
