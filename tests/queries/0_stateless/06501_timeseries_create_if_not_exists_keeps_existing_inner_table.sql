-- With `create_if_not_exists` the `CREATE` of an inner table of a `TimeSeries` table succeeds and creates nothing if a table with its
-- name exists, as it may in an `Ordinary` database. If the `CREATE` of the `TimeSeries` table then fails, that table keeps its rows.

SET allow_experimental_time_series_table = 1;
SET allow_deprecated_database_ordinary = 1;

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Ordinary;

CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.`.inner.samples.ts` (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.`.inner.samples.ts` VALUES (42);

SET create_if_not_exists = 1;

-- The inner table of the recent samples, which is created after the one of the samples, has an invalid partition key.
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.ts ENGINE = TimeSeries
    SETTINGS recent_samples_partition_by = 'toStartOfHour(time)'; -- { serverError UNKNOWN_IDENTIFIER }

SELECT x FROM {CLICKHOUSE_DATABASE_1:Identifier}.`.inner.samples.ts`;
-- Only the table that existed before is left. `CLICKHOUSE_DATABASE_1` is the name of the test database with `_1` appended.
SELECT name FROM system.tables WHERE database = currentDatabase() || '_1' ORDER BY name;

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
