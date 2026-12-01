# HiveServer2 metadata provider

`hiveserver2metadata` provides fixed, read-only metadata through HiveServer2 TCLI `GetSchemas`, `GetTables`, and `GetColumns`. It does not execute caller SQL or connect to the metastore database.

## Factory

```go
resolver, err := metadatafactory.NewResolver(unifiedquery.MetadataResolverConfig{
    Mode: unifiedquery.DirectOnly,
    Direct: &unifiedquery.DirectMetadataConfig{
        Catalog: "warehouse", Engine: unifiedquery.EngineHive,
        Host: "hive.example.internal", Port: 10000,
        Database: "default",
        Username: os.Getenv("HIVE_USERNAME"),
        Password: os.Getenv("HIVE_PASSWORD"),
    },
})
```

The factory uses PLAIN when a username is provided, otherwise NOSASL. HiveServer2 decides whether PLAIN uses LDAP, PAM, CUSTOM, or NONE; authentication failures do not fall back to NOSASL. Callers should set a deadline or cancel the context.

The metadata resolver supports username/password authentication, transport mode, HTTP path, and timeouts. Its public configuration does not include CA files, certificate verification, or truststores.

## Metadata semantics

- `Source()` returns `JDBC`; catalog properties include `engine=hive`, the initial `database`, and `metadataTransport=hiveserver2`.
- Table type and comment, and column type, comment, and ordinal come from the structured server response.
- `defaultValue` is always `nil`. SQL NULL or `columnNullableUnknown` yields `nullable=true` and `properties.hiveNullable=unknown`.
- `ListPartitions` returns `UNAVAILABLE`; all six `ListDatabasePrivileges` pointers are `nil`.
- `ListSchemas` includes visible `sys` and `information_schema` schemas by default; `false` filters them.
- `GetColumns` maps an error to `PERMISSION` only when its chain or info message contains the exact remote `HiveAccessControlException` class marker. SQLState `42000` alone does not establish an authorization failure; other unknown errors fail closed.

The lower-level `hiveserver2metadata.New` is an internal assembly and testing seam; applications should use the factory.
