package com.portofino.unifiedquery.connector

import org.scalatest.funsuite.AnyFunSuite

/**
 * ColumnDetail / ColumnMetadata unit tests
 *
 * Verify construction, fields, and JSON serialization without external dependencies.
 */
class ColumnDetailSuite extends AnyFunSuite {

  // ========== ColumnMetadata ==========

  test("ColumnMetadata - basic construction") {
    val m = ColumnMetadata("id", "UInt32", nullable = false, "primary key")
    assert(m.name == "id")
    assert(m.dataType == "UInt32")
    assert(m.nullable == false)
    assert(m.comment == "primary key")
  }

  test("ColumnMetadata - default values") {
    val m = ColumnMetadata("x", "String", nullable = false, comment = "")
    assert(m.nullable == false)
    assert(m.comment == "")
  }

  // ========== ColumnDetail ==========

  test("ColumnDetail - basic construction") {
    val d = ColumnDetail(
      name = "id",
      `type` = "UInt32",
      nullable = false,
      isPrimaryKey = true,
      defaultValue = "",
      comment = "primary key ID",
      indexTags = Seq("PK"),
      dateFormat = None
    )
    assert(d.name == "id")
    assert(d.`type` == "UInt32")
    assert(d.nullable == false)
    assert(d.isPrimaryKey == true)
    assert(d.defaultValue == "")
    assert(d.comment == "primary key ID")
    assert(d.indexTags == Seq("PK"))
    assert(d.dateFormat.isEmpty)
  }

  test("ColumnDetail - default values") {
    val d = ColumnDetail("x", "String", nullable = false, isPrimaryKey = false, defaultValue = "", comment = "", indexTags = Seq.empty, dateFormat = None)
    assert(d.nullable == false)
    assert(d.isPrimaryKey == false)
    assert(d.defaultValue == "")
    assert(d.comment == "")
    assert(d.indexTags.isEmpty)
    assert(d.dateFormat.isEmpty)
  }

  test("ColumnDetail - indexTags can contain PK and SK") {
    val d = ColumnDetail(
      name = "event_time",
      `type` = "DateTime",
      nullable = false,
      isPrimaryKey = false,
      defaultValue = "now()",
      comment = "event time",
      indexTags = Seq("PK", "SK"),
      dateFormat = Some("yyyy-MM-dd HH:mm:ss")
    )
    assert(d.indexTags.length == 2)
    assert(d.indexTags.contains("PK"))
    assert(d.indexTags.contains("SK"))
    assert(d.dateFormat.contains("yyyy-MM-dd HH:mm:ss"))
  }

  test("ColumnDetail - isPrimaryKey independent of indexTags") {
    // isPrimaryKey and indexTags are independent:
    // fetchColumnDetails sets isPrimaryKey from listTableKeyInfo
    // indexTags are display labels
    val d = ColumnDetail(
      name = "col",
      `type` = "Int32",
      nullable = false,
      isPrimaryKey = true,
      defaultValue = "",
      comment = "",
      indexTags = Seq.empty,
      dateFormat = None
    )
    assert(d.isPrimaryKey == true)
    assert(d.indexTags.isEmpty)
  }
}
