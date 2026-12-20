-- Tags: zookeeper, no-replicated-database
-- Tag no-replicated-database: a Replicated database refuses a partition value that is not a literal.
-- A mutation of a MergeTree table is validated under `variant_throw_on_type_mismatch = 1`, because it is executed
-- in the background, but its partitions are resolved with the session's setting when it is submitted, so they are accepted.

SET allow_suspicious_variant_types = 1;
SET variant_throw_on_type_mismatch = 0;

CREATE TABLE t_mut_variant_parts (v Variant(UInt64, String)) ENGINE = Memory;
INSERT INTO t_mut_variant_parts VALUES (1), ('2026-12-16');
CREATE TABLE t_mut_variant_p (p UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY tuple();
INSERT INTO t_mut_variant_p VALUES (10), (20);
ALTER TABLE t_mut_variant_p DELETE IN PARTITION tuple((SELECT max(length(v)) FROM t_mut_variant_parts)) WHERE 1 SETTINGS mutations_sync = 2;
SELECT p FROM t_mut_variant_p;
CREATE TABLE t_mut_variant_p_r (p UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_mut_variant_p_r', 'r1') PARTITION BY p ORDER BY tuple();
INSERT INTO t_mut_variant_p_r VALUES (10), (20);
ALTER TABLE t_mut_variant_p_r DELETE IN PARTITION tuple((SELECT max(length(v)) FROM t_mut_variant_parts)) WHERE 1 SETTINGS mutations_sync = 2;
SELECT p FROM t_mut_variant_p_r;

DROP TABLE t_mut_variant_p;
DROP TABLE t_mut_variant_p_r;
DROP TABLE t_mut_variant_parts;
