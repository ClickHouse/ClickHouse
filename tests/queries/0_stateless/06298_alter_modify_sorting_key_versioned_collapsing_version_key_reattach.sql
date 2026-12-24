-- Tags: zookeeper
-- A previous key that consists of the version column of `VersionedCollapsingMergeTree` is a valid key,
-- not a retired one, even though it has as many columns as the engine adds to the sorting key.
SET allow_experimental_modify_sorting_key = 1;

DROP TABLE IF EXISTS t_vcmt_version_key;
DROP TABLE IF EXISTS t_vcmt_version_key_pk;
DROP TABLE IF EXISTS t_vcmt_version_key_replicated;
DROP TABLE IF EXISTS t_vcmt_version_key_implicit;

CREATE TABLE t_vcmt_version_key (a UInt64, s Int8, v UInt64)
ENGINE = VersionedCollapsingMergeTree(s, v) ORDER BY v
SETTINGS merge_parts_with_previous_sorting_key = 0;

INSERT INTO t_vcmt_version_key VALUES (1, 1, 1);
ALTER TABLE t_vcmt_version_key MODIFY ORDER BY a;
DETACH TABLE t_vcmt_version_key;
ATTACH TABLE t_vcmt_version_key;
SELECT * FROM t_vcmt_version_key;
SELECT sorting_key, primary_key FROM system.tables WHERE database = currentDatabase() AND name = 't_vcmt_version_key';

CREATE TABLE t_vcmt_version_key_pk (a UInt64, s Int8, v UInt64)
ENGINE = VersionedCollapsingMergeTree(s, v) ORDER BY v
SETTINGS merge_parts_with_previous_sorting_key = 0;

INSERT INTO t_vcmt_version_key_pk VALUES (2, 1, 2);
ALTER TABLE t_vcmt_version_key_pk MODIFY PRIMARY KEY tuple();
DETACH TABLE t_vcmt_version_key_pk;
ATTACH TABLE t_vcmt_version_key_pk;
SELECT * FROM t_vcmt_version_key_pk;

CREATE TABLE t_vcmt_version_key_replicated (a UInt64, s Int8, v UInt64)
ENGINE = ReplicatedVersionedCollapsingMergeTree('/clickhouse/tables/{database}/t_vcmt_version_key_replicated', 'r1', s, v) ORDER BY v
SETTINGS merge_parts_with_previous_sorting_key = 0;

INSERT INTO t_vcmt_version_key_replicated VALUES (3, 1, 3);
ALTER TABLE t_vcmt_version_key_replicated MODIFY ORDER BY a;
DETACH TABLE t_vcmt_version_key_replicated;
ATTACH TABLE t_vcmt_version_key_replicated;
SELECT * FROM t_vcmt_version_key_replicated;
SELECT sorting_key, primary_key FROM system.tables WHERE database = currentDatabase() AND name = 't_vcmt_version_key_replicated';

-- The version column is in the primary key explicitly, and the engine adds it to the sorting key `tuple()`.
CREATE TABLE t_vcmt_version_key_implicit (a UInt64, s Int8, v UInt64)
ENGINE = VersionedCollapsingMergeTree(s, v) PRIMARY KEY v ORDER BY tuple()
SETTINGS merge_parts_with_previous_sorting_key = 0;

INSERT INTO t_vcmt_version_key_implicit VALUES (4, 1, 4);
ALTER TABLE t_vcmt_version_key_implicit MODIFY PRIMARY KEY a, MODIFY ORDER BY a;
DETACH TABLE t_vcmt_version_key_implicit;
ATTACH TABLE t_vcmt_version_key_implicit;
SELECT * FROM t_vcmt_version_key_implicit;
SELECT sorting_key, primary_key FROM system.tables WHERE database = currentDatabase() AND name = 't_vcmt_version_key_implicit';

DROP TABLE t_vcmt_version_key;
DROP TABLE t_vcmt_version_key_pk;
DROP TABLE t_vcmt_version_key_implicit;
DROP TABLE t_vcmt_version_key_replicated;
