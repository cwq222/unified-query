package com.portofino.unifiedquery.config

import com.portofino.unifiedquery.metadata.{GravitinoThenDirect, MetadataResolverConfig}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.BeforeAndAfterAll

class ConfigSuite extends AnyFunSuite with BeforeAndAfterAll {

  test("YamlConfigSection.boolean parses YAML booleans and common explicit forms") {
    assert(YamlConfigSection.boolean(Map("enabled" -> java.lang.Boolean.TRUE), "enabled", default = false))
    assert(YamlConfigSection.boolean(Map("enabled" -> Int.box(1)), "enabled", default = false))
    assert(!YamlConfigSection.boolean(Map("enabled" -> Int.box(0)), "enabled", default = true))
    assert(YamlConfigSection.boolean(Map("enabled" -> "yes"), "enabled", default = false))
    assert(!YamlConfigSection.boolean(Map("enabled" -> "off"), "enabled", default = true))

    val error = intercept[IllegalArgumentException] {
      YamlConfigSection.boolean(Map("readOnly" -> "sometimes"), "readOnly", default = false)
    }
    assert(error.getMessage.contains("readOnly"))
  }

  test("YamlConfigSection.int reports the invalid configuration key") {
    val error = intercept[IllegalArgumentException] {
      YamlConfigSection.int(Map("fetchSize" -> "many"), "fetchSize", default = 1000)
    }
    assert(error.getMessage.contains("fetchSize"))
  }

  override def beforeAll(): Unit = {
    println("========== Starting Config Test Suite ==========")
  }

  override def afterAll(): Unit = {
    println("========== Config Test Suite Completed ==========")
  }

  test("ClickHouseConfig - load defaults from application.yml") {
    println("Testing ClickHouseConfig loading from application.yml")
    val config = ClickHouseConfig("/application.yml")
    assert(config.host.nonEmpty, "Host should not be empty")
    assert(config.port.nonEmpty, "Port should not be empty")
    assert(config.username.nonEmpty, "Username should not be empty")
    assert(config.database == "default")
    println(s"ClickHouse config: ${config.host}:${config.port}, user=${config.username}")
  }

  test("ClickHouseConfig - construct configuration from arguments") {
    println("Testing ClickHouseConfig with custom parameters")
    val config = ClickHouseConfig(
      host = "192.168.1.100",
      port = "8123",
      username = "test_user",
      password = "test_pass",
      protocol = "http",
      database = "analytics"
    )
    assert(config.host == "192.168.1.100")
    assert(config.port == "8123")
    assert(config.username == "test_user")
    assert(config.database == "analytics")
    println(s"Custom config: ${config.host}:${config.port}")
  }

  test("ClickHouseConfig - protocol maps to JDBC URL and driver") {
    println("Testing protocol → JDBC URL mapping")
    val http = ClickHouseConfig("ch.example.com", "8123", "u", "p", "http")
    assert(http.jdbcUrl == "jdbc:clickhouse://ch.example.com:8123/default")
    assert(http.driverClass == "com.clickhouse.jdbc.ClickHouseDriver")

    val clickhouse = ClickHouseConfig("ch.example.com", "8123", "u", "p", "clickhouse")
    assert(clickhouse.jdbcUrl == "jdbc:clickhouse://ch.example.com:8123/default")
    assert(clickhouse.driverClass == "com.clickhouse.jdbc.ClickHouseDriver")

    val mysql = ClickHouseConfig("ch.example.com", "9004", "u", "p", "mysql")
    assert(mysql.jdbcUrl == "jdbc:mysql://ch.example.com:9004/default")
    assert(mysql.driverClass == "com.mysql.cj.jdbc.Driver")
    println("Protocol mappings verified: http/clickhouse → jdbc:clickhouse://, mysql → jdbc:mysql://")
  }

  test("ClickHouseConfig - native/TCP maps to the native JDBC driver") {
    println("Testing native protocol mapping")
    val native = ClickHouseConfig("ch.example.com", "9000", "u", "p", "native")
    assert(native.jdbcUrl == "jdbc:clickhouse://ch.example.com:9000/default")
    assert(native.driverClass == "com.github.housepower.jdbc.ClickHouseDriver")

    val tcp = ClickHouseConfig("ch.example.com", "9000", "u", "p", "tcp")
    assert(tcp.jdbcUrl == native.jdbcUrl)
    assert(tcp.driverClass == native.driverClass)

    // Unknown protocols such as https fail rather than selecting MySQL.
    assertThrows[IllegalArgumentException] {
      ClickHouseConfig("ch.example.com", "8123", "u", "p", "https")
    }
    println("native/tcp mapped and https rejected with IllegalArgumentException")
  }

  test("ClickHouse protocols preserve the existing driver properties") {
    Seq("http", "clickhouse").foreach { protocol =>
      val config = ClickHouseConfig("ch.example.com", "8123", "user", "password", protocol)
      assert(config.dataSourceProperties.isEmpty)
      val properties = DBConfigImplicits.toHikari(config).getDataSourceProperties
      assert(properties.getProperty("custom_http_params") == null)
      assert(properties.getProperty("compress") == null)
      assert(config.jdbcUrl == "jdbc:clickhouse://ch.example.com:8123/default")
      assert(config.driverClass == "com.clickhouse.jdbc.ClickHouseDriver")
    }
    Seq("native", "tcp", "mysql").foreach { protocol =>
      val config = ClickHouseConfig("ch.example.com", "9000", "user", "password", protocol)
      assert(config.dataSourceProperties.isEmpty)
    }
  }

  test("DorisConfig - load defaults from application.yml") {
    println("Testing DorisConfig loading from application.yml")
    val config = DorisConfig("/application.yml")
    assert(config.host.nonEmpty, "Host should not be empty")
    assert(config.port.nonEmpty, "Port should not be empty")
    assert(config.username.nonEmpty, "Username should not be empty")
    println(s"Doris config: ${config.host}:${config.port}, user=${config.username}")
  }

  test("Doris Hikari internally forces Connector/J SHOW metadata without changing public config") {
    val config = DorisConfig(
      host = "doris.example.com",
      port = "9030",
      username = "reader",
      password = "secret",
      database = "analytics")
    val originalUrl = config.jdbcUrl
    val originalProperties = config.dataSourceProperties

    val hikari = DBConfigImplicits.toHikari(config)

    assert(hikari.getDataSourceProperties.getProperty("useInformationSchema") == "false")
    assert(config.jdbcUrl == originalUrl)
    assert(config.dataSourceProperties == originalProperties)
  }

  test("MySQLConfig - explicit arguments produce a safe and stable JDBC URL") {
    val config = MySQLConfig(
      host = "mysql.example.com",
      port = "3306",
      username = "user",
      password = "secret-password",
      database = "analytics",
      sslMode = "required",
      connectTimeoutMs = 5000,
      socketTimeoutMs = 7000,
      readOnly = true,
      connectionInitSql = Some("SET time_zone = '+00:00'"),
      extraProperties = Map("sessionVariables" -> "sql_mode='STRICT ALL TABLES'"),
      dataSourceProperties = Map("trustCertificateKeyStorePassword" -> "store-secret")
    )

    assert(config.driverClass == "com.mysql.cj.jdbc.Driver")
    assert(config.effectiveSslMode == "REQUIRED")
    assert(config.jdbcUrl ==
      "jdbc:mysql://mysql.example.com:3306/analytics?" +
        "connectTimeout=5000&rewriteBatchedStatements=true&" +
        "sessionVariables=sql_mode%3D%27STRICT%20ALL%20TABLES%27&" +
        "socketTimeout=7000&sslMode=REQUIRED")
    assert(!config.jdbcUrl.contains("secret-password"))
    assert(!config.jdbcUrl.contains("store-secret"))
    assert(!config.toString.contains("secret-password"))

    val hikari = DBConfigImplicits.toHikari(config)
    assert(hikari.isReadOnly)
    assert(hikari.getConnectionInitSql == "SET time_zone = '+00:00'")
    assert(hikari.getDataSourceProperties
      .getProperty("trustCertificateKeyStorePassword") == "store-secret")
  }

  test("MySQLConfig - default TLS behavior matches Python") {
    val config = MySQLConfig("host", "3306", "user", "password", "db")
    assert(config.effectiveSslMode == "PREFERRED")
    assert(!config.jdbcUrl.contains("allowPublicKeyRetrieval=true"))
  }

  test("Required JDBC URL properties override conflicting extras case-insensitively") {
    val config = MySQLConfig(
      "host", "3306", "user", "password", "db",
      sslMode = "required",
      extraProperties = Map("sslmode" -> "DISABLED"))
    assert(config.jdbcUrl.contains("sslMode=REQUIRED"))
    assert(!config.jdbcUrl.contains("sslmode=DISABLED"))
  }

  test("MySQLConfig - load application.yml") {
    val config = MySQLConfig("/application.yml")
    assert(config.host == "mysql-placeholder")
    assert(config.database == "test_db")
    assert(config.effectiveSslMode == "DISABLED")
    assert(config.readOnly)
    assert(config.extraProperties("useUnicode") == "true")
    assert(config.dataSourceProperties("trustCertificateKeyStorePassword") ==
      "local-test-secret")
  }

  test("PostgreSQLConfig - explicit arguments produce a safe and stable JDBC URL") {
    val config = PostgreSQLConfig(
      host = "postgres.example.com",
      port = "5432",
      username = "user",
      password = "secret-password",
      database = "analytics",
      schema = "reporting",
      sslMode = "VERIFY-FULL",
      connectTimeoutSeconds = 5,
      socketTimeoutSeconds = 7,
      applicationName = "unified query",
      sslRootCert = Some("/certs/root cert.pem"),
      extraProperties = Map("tcpKeepAlive" -> "true"),
      dataSourceProperties = Map("sslpassword" -> "key-secret")
    )

    assert(config.driverClass == "org.postgresql.Driver")
    assert(config.effectiveSslMode == "verify-full")
    assert(config.jdbcUrl ==
      "jdbc:postgresql://postgres.example.com:5432/analytics?" +
        "ApplicationName=unified%20query&connectTimeout=5&currentSchema=reporting&" +
        "socketTimeout=7&sslmode=verify-full&" +
        "sslrootcert=%2Fcerts%2Froot%20cert.pem&tcpKeepAlive=true")
    assert(!config.jdbcUrl.contains("secret-password"))
    assert(!config.jdbcUrl.contains("key-secret"))
  }

  test("PostgreSQLConfig - load application.yml") {
    val config = PostgreSQLConfig("/application.yml")
    assert(config.host == "postgres-placeholder")
    assert(config.schema == "analytics")
    assert(config.effectiveSslMode == "prefer")
    assert(config.applicationName == "unified-query-test")
    assert(config.queryTimeoutSeconds == 30)
    assert(config.readOnly)
    assert(config.extraProperties("tcpKeepAlive") == "true")
    assert(config.dataSourceProperties("sslpassword") == "local-test-secret")
  }

  test("MySQLConfig and PostgreSQLConfig reject invalid SSL and timeout values") {
    assertThrows[IllegalArgumentException] {
      MySQLConfig("host", "3306", "user", "password", "db", sslMode = "invalid")
    }
    assertThrows[IllegalArgumentException] {
      MySQLConfig("host", "3306", "user", "password", "db", connectTimeoutMs = -1)
    }
    assertThrows[IllegalArgumentException] {
      PostgreSQLConfig("host", "5432", "user", "password", "db", sslMode = "invalid")
    }
    assertThrows[IllegalArgumentException] {
      PostgreSQLConfig(
        "host", "5432", "user", "password", "db", socketTimeoutSeconds = -1)
    }
    assertThrows[IllegalArgumentException] {
      PostgreSQLConfig(
        "host", "5432", "user", "password", "db", queryTimeoutSeconds = -1)
    }
  }

  test("HiveConfig - load YAML and generate a credential-safe JDBC URL") {
    val config = HiveConfig("/application.yml")
    assert(config.host == "hive-placeholder")
    assert(config.database == "default")
    assert(config.driverClass == "org.apache.hive.jdbc.HiveDriver")
    assert(config.defaultFetchSize == 256)
    assert(config.queryTimeoutSeconds == 30)
    assert(config.jdbcUrl ==
      "jdbc:hive2://hive-placeholder:10000/default;hive.server2.logging.operation.enabled=false")
    assert(!config.jdbcUrl.contains("password"))
  }

  test("HiveConfig - standard URL and URL override do not leak secrets") {
    val standard = HiveConfig("host", "10000", "user", "password")
    assert(standard.jdbcUrl == "jdbc:hive2://host:10000/default")
    assertThrows[IllegalArgumentException] {
      HiveConfig(
        "", "", "user", "password",
        jdbcUrlOverride = Some("jdbc:hive2://host:10000/default;password=leak"))
    }
    assertThrows[IllegalArgumentException] {
      HiveConfig(
        "", "", "user", "password",
        jdbcUrlOverride = Some("jdbc:hive2://host:10000/default;credential=leak"))
    }
    assertThrows[IllegalArgumentException] {
      HiveConfig(
        "", "", "user", "password",
        jdbcUrlOverride = Some("jdbc:hive2://user:password@host:10000/default"))
    }
    assertThrows[IllegalArgumentException] {
      HiveConfig(
        "host", "10000", "user", "password",
        sessionVariables = Map("accessToken" -> "leak"))
    }
    assertThrows[IllegalArgumentException] {
      HiveConfig(
        "host", "10000", "user", "password",
        sessionVariables = Map("safe" -> "value;password=leak"))
    }
    assertThrows[IllegalArgumentException] {
      HiveConfig(
        "host", "10000", "user", "password",
        sessionVariables = Map("unsafe=key" -> "value"))
    }
  }

  test("HiveConfig - YAML accepts a JDBC URL alone") {
    val config = HiveConfig("/hive-jdbc-url-only.yml")
    assert(config.host.isEmpty)
    assert(config.port.isEmpty)
    assert(config.username.isEmpty)
    assert(config.jdbcUrl == "jdbc:hive2://hive.example:10000/default")
  }

  test("HiveConfig - default to the official JDBC driver and its default fetch size") {
    val config = HiveConfig("host", "10000", "user", "password", fetchSize = 0)
    assert(config.driverClass == "org.apache.hive.jdbc.HiveDriver")
    assert(config.defaultFetchSize == 0)
  }

  test("HiveConfig - PLAIN/NOSASL select client mechanisms without asserting server authentication") {
    val base = HiveConfig("host", "10000", "user", "password")
    val plain = HiveConfig.withConnectionOptions(
      base, HiveConnectionOptions(authMechanism = "plain"))
    val noSasl = HiveConfig.withConnectionOptions(
      base, HiveConnectionOptions(authMechanism = "nosasl"))

    assert(plain.jdbcUrl == "jdbc:hive2://host:10000/default")
    assert(noSasl.jdbcUrl == "jdbc:hive2://host:10000/default;auth=noSasl")
    assertThrows[IllegalArgumentException] {
      HiveConnectionOptions(authMechanism = "LDAP")
    }
  }

  test("HiveConfig - HTTP and TLS use official Hive JDBC session parameters") {
    val config = HiveConfig.withConnectionOptions(
      HiveConfig("host", "10001", "user", "password"),
      HiveConnectionOptions(
      transportMode = "HTTP",
      httpPath = "gateway/cliservice",
      sslEnabled = true,
      sslTrustStore = Some("/secure/hive-truststore.jks"),
      sslTrustStorePassword = Some("trust-secret")))

    assert(config.jdbcUrl ==
      "jdbc:hive2://host:10001/default;httpPath=gateway/cliservice;ssl=true;" +
        "sslTrustStore=/secure/hive-truststore.jks;transportMode=http;" +
        "trustStorePassword=trust-secret")
    assert(config.safeJdbcUrl ==
      "jdbc:hive2://host:10001/default;httpPath=gateway/cliservice;ssl=true;" +
        "sslTrustStore=/secure/hive-truststore.jks;transportMode=http;" +
        "trustStorePassword=***")
    assert(!config.toString.contains("trust-secret"))
    val sanitizedFailure = EngineConfig.redactSensitive(
      s"Failed with JDBC Uri: ${config.jdbcUrl}: authentication rejected")
    assert(!sanitizedFailure.contains("trust-secret"))
    assert(sanitizedFailure.contains("trustStorePassword=***"))
    assertThrows[IllegalArgumentException] {
      HiveConnectionOptions(transportMode = "grpc")
    }
    assertThrows[IllegalArgumentException] {
      HiveConnectionOptions(
        sslEnabled = true,
        sslTrustStore = Some("/secure/hive-truststore.jks"))
    }
    assertThrows[IllegalArgumentException] {
      HiveConnectionOptions(
        sslEnabled = false,
        sslTrustStore = Some("/secure/hive-truststore.jks"),
        sslTrustStorePassword = Some("trust-secret"))
    }
  }

  test("HiveConfig - preserve the case class ABI and product shape") {
    val arguments = (
      "host", "10000", "user", "password", "default", 1000, 0,
      Option.empty[String], Map.empty[String, String], false, Option.empty[String],
      Map.empty[String, String], "org.apache.hive.jdbc.HiveDriver")
    val constructed = new HiveConfig(
      arguments._1, arguments._2, arguments._3, arguments._4, arguments._5,
      arguments._6, arguments._7, arguments._8, arguments._9, arguments._10,
      arguments._11, arguments._12, arguments._13)
    val applied = HiveConfig(
      arguments._1, arguments._2, arguments._3, arguments._4, arguments._5,
      arguments._6, arguments._7, arguments._8, arguments._9, arguments._10,
      arguments._11, arguments._12, arguments._13)

    assert(constructed.jdbcUrl == "jdbc:hive2://host:10000/default")
    assert(applied.jdbcUrl == constructed.jdbcUrl)
    assert(applied.productArity == 13)
    assert(classOf[HiveConfig].getMethods.exists { method =>
      method.getName == "copy" && method.getParameterCount == 13
    })
    val HiveConfig(host, port, username, password, database, fetchSize, queryTimeoutSeconds,
      jdbcUrlOverride, sessionVariables, readOnly, connectionInitSql,
      dataSourceProperties, driverClassName) = applied
    assert((host, port, username, password, database, fetchSize, queryTimeoutSeconds,
      jdbcUrlOverride, sessionVariables, readOnly, connectionInitSql,
      dataSourceProperties, driverClassName) == arguments)
  }

  test("HiveConfig - retain legacy YAML sessionVariables authentication and transport") {
    val config = HiveConfig("/hive-legacy-session-options.yml")

    assert(config.jdbcUrl ==
      "jdbc:hive2://legacy-hive:10000/default;auth=noSasl;httpPath=legacy/cliservice;" +
        "transportMode=http")
  }

  test("HiveConfig - mixed YAML overrides legacy values only when new fields are explicit") {
    val config = HiveConfig("/hive-mixed-session-options.yml")

    assert(config.jdbcUrl ==
      "jdbc:hive2://mixed-hive:10000/default;auth=noSasl;httpPath=legacy/cliservice;" +
        "ssl=true;sslTrustStore=/secure/mixed-truststore.jks;transportMode=http;" +
        "trustStorePassword=mixed-trust-secret")
  }

  test("MetadataResolverConfig - direct and Gravitino configurations reuse application.yml loading") {
    val config = MetadataResolverConfig.fromYaml("/application.yml")
    assert(config.mode == GravitinoThenDirect)
    assert(config.direct.exists(_.engine == "mysql"))
    assert(config.direct.exists(_.username == "metadata-user"))
    assert(config.direct.flatMap(_.database).contains("analytics"))
    assert(config.direct.flatMap(_.catalog).contains("sales"))
    assert(config.gravitino.exists(_.connection.username == "gravitino-user"))
    assert(config.gravitino.exists(_.metalake == "sales_metalake"))
    assert(!config.toString.contains("metadata-password"))
    assert(!config.toString.contains("gravitino-password"))

    val clientConfig = GravitinoConfig(
      "gravitino.example", "8090", "lake", "api-user", "api-secret")
    assert(!clientConfig.toString.contains("api-secret"))
  }

  test("JDBC URL extra properties reject sensitive data") {
    val error = intercept[IllegalArgumentException] {
      MySQLConfig(
        "host", "3306", "user", "password", "db",
        extraProperties = Map("sslPassword" -> "must-not-leak"))
    }
    assert(error.getMessage.contains("Use dataSourceProperties instead"))
  }

  test("Column - create a column definition") {
    println("Testing Column creation")
    val col = Column("id", "UInt32", "\u7528\u6237ID")
    assert(col.name == "id")
    assert(col.dataType == "UInt32")
    assert(col.comment == "\u7528\u6237ID")
    println(s"Column: ${col.name} (${col.dataType})")
  }
}
