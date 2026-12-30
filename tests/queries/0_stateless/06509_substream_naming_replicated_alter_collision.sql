-- The tuple elements `a`.`b` and `a.b` collide in file names only under `basic`. Other replicas of a Replicated table can
-- have `basic` parts that the replica running the `ALTER` does not see, so the column is rejected even with no local parts.

DROP TABLE IF EXISTS t_naming_alter_replicated;
DROP TABLE IF EXISTS t_naming_alter;

CREATE TABLE t_naming_alter_replicated (id UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_naming_alter_replicated', 'r1') ORDER BY id
SETTINGS substream_naming_version = 'namespaced', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
ALTER TABLE t_naming_alter_replicated ADD COLUMN c Tuple(a Tuple(b UInt64), `a.b` UInt64); -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_naming_alter (id UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS substream_naming_version = 'namespaced', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
ALTER TABLE t_naming_alter ADD COLUMN c Tuple(a Tuple(b UInt64), `a.b` UInt64);
INSERT INTO t_naming_alter VALUES (1, ((42), 73));
SELECT c FROM t_naming_alter;

DROP TABLE t_naming_alter_replicated;
DROP TABLE t_naming_alter;
