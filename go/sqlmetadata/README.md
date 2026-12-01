# Go SQL metadata provider

`sqlmetadata` provides fixed, read-only metadata for ClickHouse, Doris, MySQL, and PostgreSQL. It does not execute arbitrary SQL, query business data, write data, or expose DDL APIs.

## Factory

Applications provide structured configuration to the factory, which owns driver selection, DSN construction, and the connection pool:

```go
resolver, err := metadatafactory.NewResolver(unifiedquery.MetadataResolverConfig{
    Mode: unifiedquery.DirectOnly,
    Direct: &unifiedquery.DirectMetadataConfig{
        Catalog: "analytics", Engine: unifiedquery.EnginePostgreSQL,
        Host: "postgres.example.internal", Port: 5432,
        Username: os.Getenv("POSTGRES_USERNAME"),
        Password: os.Getenv("POSTGRES_PASSWORD"),
        Database: "analytics",
    },
})
if err != nil {
    return err
}
defer resolver.Close()
```

The lower-level `sqlmetadata.New` is an internal assembly and testing seam. The unified engine constants are in `unifiedquery`; Hive uses `unifiedquery.EngineHive` and [`hiveserver2metadata`](../hiveserver2metadata/README.md).

## Supported schema scope

| Engine | `ListSchemas` scope |
| --- | --- |
| `EngineClickHouse` | Databases visible to the current identity |
| `EngineDoris` | Visible databases returned by ``SHOW DATABASES FROM `internal``` |
| `EngineMySQL` | Databases visible to the current identity |
| `EnginePostgreSQL` | Visible schemas in the configured physical database |

The configured database is the initial connection target and does not limit MySQL or Doris enumeration. `ListSchemas` includes visible system schemas by default; `false` filters them. Returned application databases can be used for table and column discovery.

The provider implements the fixed `unifiedquery.MetadataProvider` catalog, schema, table, column, catalog-property, and database-privilege APIs. ClickHouse uses `SHOW DATABASES`, `SHOW TABLES`, `SHOW FULL COLUMNS`, and `SHOW CREATE TABLE` without reading `system.databases`, `system.tables`, or `system.columns`. Its database privilege checks use `CHECK GRANT`; Distributed capability also checks cluster, TABLE ENGINE, and global REMOTE permissions. Doris, MySQL, and PostgreSQL retain their existing information-schema paths.

## Validation

```bash
cd go
go test ./...

cd sqlmetadata/integration
go test -tags=integration ./...
```

The repository's `it-versions.json` specifies the real infrastructure versions.
