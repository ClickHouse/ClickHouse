-- Tags: no-replicated-database
-- Tag no-replicated-database: the test checks a plain `MergeTree` outside a `Replicated` database, and creates its own one

-- The tuple elements `a`.`b` and `a.b` collide in file names only under `basic`. Other replicas of a Replicated table,
-- or of a table in a `Replicated` database, can have `basic` parts that the replica running the `ALTER` does not see,
-- so the column is rejected even with no local parts.

DROP TABLE IF EXISTS t_naming_alter_replicated;
DROP TABLE IF EXISTS t_naming_alter;
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};

CREATE TABLE t_naming_alter_replicated (id UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_naming_alter_replicated', 'r1') ORDER BY id
SETTINGS substream_naming_version = 'namespaced', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
ALTER TABLE t_naming_alter_replicated ADD COLUMN c Tuple(a Tuple(b UInt64), `a.b` UInt64); -- { serverError BAD_ARGUMENTS }

CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier}
ENGINE = Replicated('/clickhouse/06509_substream_naming/{database}', 'shard1', 'replica1') FORMAT Null;
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_naming_alter (id UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS substream_naming_version = 'namespaced', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
ALTER TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_naming_alter ADD COLUMN c Tuple(a Tuple(b UInt64), `a.b` UInt64); -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_naming_alter (id UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS substream_naming_version = 'namespaced', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
ALTER TABLE t_naming_alter ADD COLUMN c Tuple(a Tuple(b UInt64), `a.b` UInt64);
INSERT INTO t_naming_alter VALUES (1, ((42), 73));
SELECT c FROM t_naming_alter;

DROP TABLE t_naming_alter_replicated;
DROP TABLE t_naming_alter;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
