# Changelog

Major changes are recorded in the style of [Keep a Changelog](https://keepachangelog.com/en/1.0.0/). Versions follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased

No unreleased changes.

## 2.1.0 — 2026-09-03

### Added

- Structured SQL resource estimates for Scala/Java and Python; Go remains a metadata SDK.
- Recursive Gravitino parsing for Hive `list`, `map`, `struct`, `union`, `unparsed`, and `external` type objects.
- Partition source columns, nullable compatibility, and structured errors in table details, with shared cross-language fixtures and Hive 3.1.3/Gravitino 1.2.0 integration coverage.

### Fixed

- Correct handling of valid type objects in Go and Python, and aligned fail-closed behavior for nullable values, aliases, missing fields, and nonzero Gravitino codes.
- Preserved field-level mapping errors and sanitized server error details. Successful Gravitino responses are limited to 10 MiB and type nesting to 64 levels.

## 2.0.0 — 2026-08-24

### Breaking changes

- Hive direct metadata now uses HiveServer2 and reports `source=JDBC` with `metadataTransport=hiveserver2`; direct metastore database access and its configuration were removed. Owner, location, SerDe, full table properties, separate partition keys, and partition instances are unavailable; `listPartitions` returns `UNAVAILABLE`.
- Scala/Java, Python, and Go share explicit direct, Gravitino, and Gravitino-then-direct resolver modes, a `ListCatalogs` entry point, and hierarchical metadata APIs. `ListSchemas` includes visible system schemas by default; MySQL and Doris enumerate all visible databases.
- Removed `tenant_id`, additional routing and binding maps, and legacy factories. Factories construct and close their own connections; Go callers use `metadatafactory.NewResolver(config)`.
- Replaced the ClickHouse and Doris properties files with `application.yml`; JVM and Python artifact versions moved to 2.0.0. The Go SDK provides a separate metadata module.

### Added

- Direct metadata for ClickHouse, Doris, MySQL, PostgreSQL, and HiveServer2. Database privileges are a public provider API and retain unknown values as `null`/`None`/`nil`. Production ClickHouse, Doris, and MySQL metadata paths use accessible `SHOW`/`CHECK GRANT` interfaces.
- Python ClickHouse native TCP pooling, protocol selection, parameter binding, streaming, batch inserts, and direct metadata, alongside HTTP and MySQL protocols.
- Scala/Python Gravitino and catalog-privilege clients, privilege orchestration, configuration loading, connection-pool controls, SQL identifier validation, and compact JSON utilities.
- Bounded parallel Python batch inserts and integration coverage for Doris, ClickHouse, MySQL, PostgreSQL, HiveServer2, and Gravitino.

### Fixed and security

- Fixed native parameter binding, connection return and shutdown races, low-privilege MySQL metadata access, connection leaks, MySQL autocommit contamination, and batch materialization.
- Corrected table creation columns, database propagation, HTTP parameter handling, empty-password configuration, and Gravitino error truncation. ClickHouse transaction handling is disabled.
- Upgraded Bouncy Castle, Netty, Protobuf, MySQL Connector/J, Log4j2, ClickHouse JDBC, and Jackson. Added identifier/type validation, safe comment escaping, URL encoding, and credential redaction.

## 1.1.0 — 2026-02-09

### Breaking changes

- Refactored table and insertion APIs to require an explicit database; removed Python business-driven table management in favor of explicit table creation and batch insertion.

### Changed

- Aligned Scala/Java and Python APIs, updated tests and documentation, and added identifier safety checks.

## 1.0.0 — 2026-02-06

Initial release with Doris and ClickHouse support, Scala/Java and Python clients, asynchronous operations, HikariCP connection pooling, streaming queries, and bounded batch/RoaringBitmap insertion.
