# HiveServer2 metadata

The Scala/Java, Python, and Go SDKs obtain Hive metadata through HiveServer2. They do not read the Hive Metastore's MySQL or PostgreSQL backend directly.

- Scala/Java use the existing Hive JDBC connection pool and `DatabaseMetaData`.
- Python uses the Hive connector and HiveServer2 metadata operations to list schemas, tables, and columns.
- Go uses GoHive/Thrift to call HiveServer2 CLI Service metadata operations.

Each metadata factory owns the connection for `engine=hive`. Callers use the same Catalog → Schema → Table → Column API as for other engines. `includeSystemSchemas` defaults to including system schemas visible to the server; `false` filters `sys` and `information_schema`. Database privileges remain unknown, and partition enumeration returns `UNAVAILABLE`.

HiveServer2 may use Hive Metastore internally. That server-side dependency is not an SDK metadata source.
