// ═══════════════════════════════════════════════════════════
// Database Type Constants
// ═══════════════════════════════════════════════════════════

export const DB_TYPES = [
  {
    value: "postgres",
    label: "PostgreSQL / AWS Aurora PG",
    defaultPort: 5432,
    driverClass: "org.postgresql.Driver",
    jdbcPrefix: "postgresql",
    driverJarHint: "gs://your-jars/postgresql-42.7.3.jar",
  },
  {
    value: "mysql",
    label: "MySQL / AWS Aurora MySQL",
    defaultPort: 3306,
    driverClass: "com.mysql.cj.jdbc.Driver",
    jdbcPrefix: "mysql",
    driverJarHint: "gs://your-jars/mysql-connector-j-8.2.0.jar",
  },
  {
    value: "mssql",
    label: "SQL Server (MSSQL)",
    defaultPort: 1433,
    driverClass: "com.microsoft.sqlserver.jdbc.SQLServerDriver",
    jdbcPrefix: "sqlserver",
    driverJarHint: "gs://your-jars/mssql-jdbc-12.4.2.jre11.jar",
  },
  {
    value: "GOOGLE_SHEETS",
    label: "Google Sheets",
    defaultPort: null,
    driverClass: null,
    jdbcPrefix: null,
    driverJarHint: null,
  },
  {
    value: "GOOGLE_DRIVE",
    label: "Google Drive",
    defaultPort: null,
    driverClass: null,
    jdbcPrefix: null,
    driverJarHint: null,
  },
];

export const getDbMeta = (dbType) =>
  DB_TYPES.find((d) => d.value === dbType || d.value === dbType?.toUpperCase()) || DB_TYPES[0];
