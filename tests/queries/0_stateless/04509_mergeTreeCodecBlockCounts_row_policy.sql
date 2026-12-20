DROP TABLE IF EXISTS t_row_policy;
DROP TABLE IF EXISTS t_row_policy_partitioned;

-- Explicit codecs, CI randomises the server-level default compression codec.
CREATE TABLE t_row_policy (a UInt64 CODEC(LZ4), b UInt64 CODEC(LZ4))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0;

INSERT INTO t_row_policy SELECT number, number FROM numbers(1000);

CREATE ROW POLICY 04509_policy ON t_row_policy FOR SELECT USING a < 100 TO CURRENT_USER;

SELECT 'with row policy, every column denied';
SELECT count() FROM t_row_policy;
SELECT DISTINCT column FROM mergeTreeCodecBlockCounts(currentDatabase(), t_row_policy) ORDER BY column; -- { serverError ACCESS_DENIED }
SELECT DISTINCT part_name FROM mergeTreeCodecBlockCounts(currentDatabase(), t_row_policy); -- { serverError ACCESS_DENIED }
SELECT sum(data_uncompressed_bytes) FROM mergeTreeCodecBlockCounts(currentDatabase(), t_row_policy); -- { serverError ACCESS_DENIED }
SELECT count() FROM mergeTreeCodecBlockCounts(currentDatabase(), t_row_policy); -- { serverError ACCESS_DENIED }
SELECT * FROM mergeTreeCodecBlockCounts(currentDatabase(), t_row_policy); -- { serverError ACCESS_DENIED }
SELECT part_name FROM mergeTreeCodecBlockCounts(currentDatabase(), t_row_policy) WHERE mapContains(codec_block_counts, 'LZ4'); -- { serverError ACCESS_DENIED }

DROP ROW POLICY 04509_policy ON t_row_policy;

SELECT 'row policy dropped';
SELECT DISTINCT column FROM mergeTreeCodecBlockCounts(currentDatabase(), t_row_policy) ORDER BY column;
SELECT DISTINCT mapKeys(codec_block_counts) FROM mergeTreeCodecBlockCounts(currentDatabase(), t_row_policy);

-- A matched policy whose condition is literally true hides nothing, so nothing is denied.
CREATE ROW POLICY 04509_policy_true ON t_row_policy FOR SELECT USING 1 TO CURRENT_USER;

SELECT 'row policy with always-true condition';
SELECT DISTINCT mapKeys(codec_block_counts) FROM mergeTreeCodecBlockCounts(currentDatabase(), t_row_policy);
SELECT count() FROM t_row_policy;

DROP ROW POLICY 04509_policy_true ON t_row_policy;

-- The ID of a partition that holds only rows hidden by the policy is part of the part name.
CREATE TABLE t_row_policy_partitioned (id UInt64, tenant String, bucket UInt64)
ENGINE = MergeTree PARTITION BY bucket ORDER BY id
SETTINGS min_bytes_for_wide_part = 0;

INSERT INTO t_row_policy_partitioned VALUES (1, 'a', 1), (2, 'b', 424242);

CREATE ROW POLICY 04509_policy_partitioned ON t_row_policy_partitioned FOR SELECT USING tenant = 'a' TO CURRENT_USER;

SELECT 'partition of hidden rows, with row policy';
SELECT DISTINCT _partition_id FROM t_row_policy_partitioned ORDER BY 1;
SELECT DISTINCT part_name FROM mergeTreeCodecBlockCounts(currentDatabase(), t_row_policy_partitioned); -- { serverError ACCESS_DENIED }

DROP ROW POLICY 04509_policy_partitioned ON t_row_policy_partitioned;

SELECT 'partition of hidden rows, row policy dropped';
SELECT DISTINCT extract(part_name, '^[^_]+') FROM mergeTreeCodecBlockCounts(currentDatabase(), t_row_policy_partitioned) ORDER BY 1;

DROP TABLE t_row_policy_partitioned;
DROP TABLE t_row_policy;
