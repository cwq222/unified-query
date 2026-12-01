package com.portofino.unifiedquery.utils

import org.scalatest.funsuite.AnyFunSuite

class SQLIdentifierSuite extends AnyFunSuite {

  // ==================== validateIdentifier ====================

  test("validateIdentifier - return valid identifiers unchanged") {
    assert(SQLIdentifier.validateIdentifier("users", "table") == "users")
    assert(SQLIdentifier.validateIdentifier("my_table_123", "table") == "my_table_123")
    assert(SQLIdentifier.validateIdentifier("_private", "column") == "_private")
  }

  test("validateIdentifier - reject null") {
    val ex = intercept[IllegalArgumentException] {
      SQLIdentifier.validateIdentifier(null, "table")
    }
    assert(ex.getMessage.contains("table is null"))
  }

  test("validateIdentifier - reject an empty string") {
    val ex = intercept[IllegalArgumentException] {
      SQLIdentifier.validateIdentifier("", "table")
    }
    assert(ex.getMessage.contains("empty"))
  }

  test("validateIdentifier - reject leading or trailing whitespace") {
    val ex = intercept[IllegalArgumentException] {
      SQLIdentifier.validateIdentifier(" users ", "table")
    }
    assert(ex.getMessage.contains("whitespace"))
  }

  test("validateIdentifier - reject an excessively long identifier") {
    val long = "a" * 129
    val ex = intercept[IllegalArgumentException] {
      SQLIdentifier.validateIdentifier(long, "table")
    }
    assert(ex.getMessage.contains("too long"))
  }

  test("validateIdentifier - reject special characters") {
    Seq("a-b", "a.b", "1abc", "a b", "db;table").foreach { v =>
      intercept[IllegalArgumentException] {
        SQLIdentifier.validateIdentifier(v, "table")
      }
    }
  }

  // ==================== validateSqlType ====================

  test("validateSqlType - accept valid types") {
    SQLIdentifier.validateSqlType("UInt32")
    SQLIdentifier.validateSqlType("Decimal(10, 2)")
    SQLIdentifier.validateSqlType("Array(Nullable(Int32))")
    SQLIdentifier.validateSqlType("String")
  }

  test("validateSqlType - reject SQL injection tokens") {
    Seq("UInt32;", "Int--", "String/*comment", "*/").foreach { v =>
      intercept[IllegalArgumentException] {
        SQLIdentifier.validateSqlType(v)
      }
    }
  }

  // ==================== validateQualifiedName ====================

  test("validateQualifiedName - accept db.table") {
    assert(SQLIdentifier.validateQualifiedName("example_db.users", "table") == "example_db.users")
  }

  test("validateQualifiedName - accept a single segment") {
    assert(SQLIdentifier.validateQualifiedName("users", "table") == "users")
  }

  test("validateQualifiedName - reject too many segments") {
    val ex = intercept[IllegalArgumentException] {
      SQLIdentifier.validateQualifiedName("a.b.c", "table")
    }
    assert(ex.getMessage.contains("Expected 1 to 2"))
  }

  test("validateQualifiedName - reject empty segments") {
    Seq(".users", "users.", "users..table").foreach { v =>
      intercept[IllegalArgumentException] {
        SQLIdentifier.validateQualifiedName(v, "table")
      }
    }
  }

  test("validateQualifiedName - reject invalid segment identifiers") {
    val ex = intercept[IllegalArgumentException] {
      SQLIdentifier.validateQualifiedName("example_catalog.invalid-name", "table")
    }
    assert(ex.getMessage.contains("Invalid"))
  }
}
