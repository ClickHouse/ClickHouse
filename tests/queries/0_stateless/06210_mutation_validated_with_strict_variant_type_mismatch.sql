-- Tags: zookeeper
-- A mutation of a MergeTree table is executed in the background with the server's settings, where a function
-- that fits no type of a Variant argument throws. With `variant_throw_on_type_mismatch = 0` such a mutation
-- must be refused when it is submitted, not accepted and then failed on every retry.

SET allow_suspicious_variant_types = 1;

CREATE TABLE t_mut_variant (c0 Variant(IPv6, UInt128), c1 Nullable(UInt8)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_mut_variant (c0) VALUES ('::1'::IPv6), (1::UInt128);
ALTER TABLE t_mut_variant DELETE WHERE variantType(c0) = 'UInt128' SETTINGS mutations_sync = 2;

SET variant_throw_on_type_mismatch = 0;
-- A query keeps the session's setting.
SELECT count() FROM t_mut_variant WHERE hasPhrase(c0, 'want came sound', 'unicodeWord');
ALTER TABLE t_mut_variant DELETE WHERE hasPhrase(c0, 'want came sound', 'unicodeWord'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
DELETE FROM t_mut_variant IN PARTITION tuple() WHERE hasPhrase(c0, 'want came sound', 'unicodeWord') SETTINGS lightweight_delete_mode = 'alter_update'; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
ALTER TABLE t_mut_variant UPDATE c1 = hasPhrase(c0, 'want came sound', 'unicodeWord') WHERE 1; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- An Alias forwards the mutation to its MergeTree target.
CREATE TABLE t_mut_variant_alias ENGINE = Alias(t_mut_variant);
ALTER TABLE t_mut_variant_alias DELETE WHERE hasPhrase(c0, 'want came sound', 'unicodeWord'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT count(), countIf(NOT is_done) FROM system.mutations WHERE database = currentDatabase() AND table = 't_mut_variant';
SELECT c0 FROM t_mut_variant;

CREATE TABLE t_mut_variant_r (c0 Variant(IPv6, UInt128)) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_mut_variant_r', 'r1') ORDER BY tuple();
INSERT INTO t_mut_variant_r VALUES ('::1'::IPv6);
DELETE FROM t_mut_variant_r WHERE hasPhrase(c0, 'want came sound', 'unicodeWord') SETTINGS lightweight_delete_mode = 'alter_update'; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_mut_variant_r';

-- A materialized view forwards the mutation to its MergeTree target.
CREATE TABLE t_mut_variant_src (c0 Variant(IPv6, UInt128)) ENGINE = Null;
CREATE MATERIALIZED VIEW t_mut_variant_mv ENGINE = MergeTree ORDER BY tuple() AS SELECT c0 FROM t_mut_variant_src;
INSERT INTO t_mut_variant_src VALUES ('::1'::IPv6);
ALTER TABLE t_mut_variant_mv DELETE WHERE hasPhrase(c0, 'want came sound', 'unicodeWord'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- A Memory table executes the mutation at once with the session's setting, so it is accepted.
CREATE TABLE t_mut_variant_mem (c0 Variant(IPv6, UInt128), c1 Nullable(UInt8) DEFAULT 1) ENGINE = Memory;
INSERT INTO t_mut_variant_mem (c0) VALUES ('::1'::IPv6);
ALTER TABLE t_mut_variant_mem UPDATE c1 = hasPhrase(c0, 'want came sound', 'unicodeWord') WHERE 1 SETTINGS mutations_sync = 2;
SELECT c1 FROM t_mut_variant_mem;
-- So does an Alias of the Memory table.
CREATE TABLE t_mut_variant_mem_alias ENGINE = Alias(t_mut_variant_mem);
INSERT INTO t_mut_variant_mem (c0) VALUES ('::1'::IPv6);
ALTER TABLE t_mut_variant_mem_alias UPDATE c1 = hasPhrase(c0, 'want came sound', 'unicodeWord') WHERE 1 SETTINGS mutations_sync = 2;
SELECT count(), countIf(c1 IS NULL) FROM t_mut_variant_mem;

-- The partitions of a mutation are resolved with the session's setting when it is submitted, so they are accepted.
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

DROP TABLE t_mut_variant_alias;
DROP TABLE t_mut_variant_mem_alias;
DROP TABLE t_mut_variant;
DROP TABLE t_mut_variant_r;
DROP TABLE t_mut_variant_mv;
DROP TABLE t_mut_variant_src;
DROP TABLE t_mut_variant_mem;
DROP TABLE t_mut_variant_p;
DROP TABLE t_mut_variant_p_r;
DROP TABLE t_mut_variant_parts;
