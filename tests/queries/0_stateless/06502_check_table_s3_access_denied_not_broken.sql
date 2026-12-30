-- Tags: zookeeper, no-parallel, no-fasttest, no-shared-merge-tree
-- An S3 authentication error (an expired, rotated or not yet updated credential) while a part is checked
-- is transient: `CHECK TABLE` must fail with it instead of reporting the part as broken, and a replica
-- must not detach the part as broken.
-- Related: https://github.com/ClickHouse/ClickHouse/issues/90555
-- The failpoint is server-global, hence no-parallel. It throws an `S3Exception`, which exists only in
-- builds with S3, hence no-fasttest. The replica check path is specific to ReplicatedMergeTree, hence
-- no-shared-merge-tree.

SET check_query_single_value_result = 1;

DROP TABLE IF EXISTS t_mt;
DROP TABLE IF EXISTS t_rmt SYNC;

CREATE TABLE t_mt (a UInt64) ENGINE = MergeTree ORDER BY a;
CREATE TABLE t_rmt (a UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_rmt', 'r1') ORDER BY a;

INSERT INTO t_mt SELECT number FROM numbers(10);
INSERT INTO t_rmt SELECT number FROM numbers(10);

CHECK TABLE t_mt;
CHECK TABLE t_rmt;

SYSTEM ENABLE FAILPOINT check_data_part_s3_access_denied;

CHECK TABLE t_mt; -- { serverError S3_ERROR }
CHECK TABLE t_rmt; -- { serverError S3_ERROR }

SYSTEM DISABLE FAILPOINT check_data_part_s3_access_denied;

-- The parts are kept and pass the check once the credential works again.
SELECT count() FROM system.detached_parts WHERE database = currentDatabase();
SELECT table, count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND active GROUP BY table ORDER BY table;
SELECT sum(a) FROM t_mt;
SELECT sum(a) FROM t_rmt;

CHECK TABLE t_mt;
CHECK TABLE t_rmt;

DROP TABLE t_mt;
DROP TABLE t_rmt SYNC;
