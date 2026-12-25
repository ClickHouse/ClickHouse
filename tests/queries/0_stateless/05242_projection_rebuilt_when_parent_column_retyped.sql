-- Once a mutation or a merge has rewritten a part whose projection was computed from an older type
-- of one of its columns, the new part records the current type while the projection still holds the
-- old values, and nothing on disk distinguishes it from a projection that is up to date. So a
-- mutation must not carry such a projection over, and a merge must not merge it through. This test
-- asserts that, for both kinds of mutation and for a merge, and that an ordinary mutation with no
-- type change keeps its projections.

SET optimize_read_in_order = 0;

SELECT '-- B2. a completed conversion on a part written column per column';
DROP TABLE IF EXISTS t_carry_wide;
CREATE TABLE t_carry_wide
(
    id UInt64,
    b Int32,
    PROJECTION p (SELECT toInt64(b), count() GROUP BY toInt64(b))
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 4, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_carry_wide SELECT number, toInt32(1073741825 + number * 2) FROM numbers(4);
ALTER TABLE t_carry_wide MODIFY COLUMN b Float32 SETTINGS mutations_sync = 2, alter_sync = 2;
-- the part now records the new type, so its projection cannot be recognised as out of date any more
SELECT 'B2 recorded type', type FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_carry_wide' AND active AND column = 'b';
SELECT 'B2 projection kept', count() FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_carry_wide' AND active AND name = 'p';
SELECT 'B2 authoritative', toInt64(b) AS k, count() AS c FROM t_carry_wide GROUP BY k ORDER BY k
SETTINGS optimize_use_projections = 0;
SELECT 'B2 with projections', toInt64(b) AS k, count() AS c FROM t_carry_wide GROUP BY k ORDER BY k
SETTINGS optimize_use_projections = 1;
SELECT 'B2 check';
CHECK TABLE t_carry_wide SETTINGS check_query_single_value_result = 1;
-- this rewrite path reads only the columns it changes, so the projection is left out rather than
-- rebuilt; asking for it explicitly is what puts it back
ALTER TABLE t_carry_wide MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2, alter_sync = 2;
SELECT 'B2 restored', toInt64(b) AS k, count() AS c FROM t_carry_wide GROUP BY k ORDER BY k
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
DROP TABLE t_carry_wide;

SELECT '-- B3. a completed conversion on a part written as one file';
DROP TABLE IF EXISTS t_carry_compact;
CREATE TABLE t_carry_compact
(
    id UInt64,
    b Int32,
    PROJECTION p (SELECT toInt64(b), count() GROUP BY toInt64(b))
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 4, min_bytes_for_full_part_storage = 0, min_bytes_for_wide_part = 1000000000;
INSERT INTO t_carry_compact SELECT number, toInt32(1073741825 + number * 2) FROM numbers(4);
ALTER TABLE t_carry_compact MODIFY COLUMN b Float32 SETTINGS mutations_sync = 2, alter_sync = 2;
SELECT 'B3 recorded type', type FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_carry_compact' AND active AND column = 'b';
SELECT 'B3 authoritative', toInt64(b) AS k, count() AS c FROM t_carry_compact GROUP BY k ORDER BY k
SETTINGS optimize_use_projections = 0;
-- this rewrite path reads every column, so the projection is rebuilt and stays usable
SELECT 'B3 projection kept', count() FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_carry_compact' AND active AND name = 'p';
SELECT 'B3 with projections', toInt64(b) AS k, count() AS c FROM t_carry_compact GROUP BY k ORDER BY k
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT 'B3 check';
CHECK TABLE t_carry_compact SETTINGS check_query_single_value_result = 1;
DROP TABLE t_carry_compact;

SELECT '-- C2. merging parts cloned from a table where the conversion was still pending';
DROP TABLE IF EXISTS t_merge_src;
DROP TABLE IF EXISTS t_merge_dst;
CREATE TABLE t_merge_src
(
    id UInt64,
    b Int32,
    p UInt8,
    PROJECTION p_e (SELECT toInt64(b), count() GROUP BY toInt64(b))
)
ENGINE = MergeTree PARTITION BY p ORDER BY id
SETTINGS index_granularity = 4, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
SYSTEM STOP MERGES t_merge_src;
INSERT INTO t_merge_src SELECT number, toInt32(1073741825 + number * 2), 1 FROM numbers(4);
INSERT INTO t_merge_src SELECT 10 + number, toInt32(1073741841 + number * 2), 1 FROM numbers(4);
ALTER TABLE t_merge_src MODIFY COLUMN b Float32 SETTINGS mutations_sync = 0, alter_sync = 0;
CREATE TABLE t_merge_dst
(
    id UInt64,
    b Float32,
    p UInt8,
    PROJECTION p_e (SELECT toInt64(b), count() GROUP BY toInt64(b))
)
ENGINE = MergeTree PARTITION BY p ORDER BY id
SETTINGS index_granularity = 4, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
ALTER TABLE t_merge_dst ATTACH PARTITION 1 FROM t_merge_src;
OPTIMIZE TABLE t_merge_dst FINAL;
SELECT 'C2 parts', count() FROM system.parts
WHERE database = currentDatabase() AND table = 't_merge_dst' AND active;
SELECT 'C2 authoritative', toInt64(b) AS k, count() AS c FROM t_merge_dst GROUP BY k ORDER BY k
SETTINGS optimize_use_projections = 0;
SELECT 'C2 with projections', toInt64(b) AS k, count() AS c FROM t_merge_dst GROUP BY k ORDER BY k
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT 'C2 check';
CHECK TABLE t_merge_dst SETTINGS check_query_single_value_result = 1;
DROP TABLE t_merge_src;
DROP TABLE t_merge_dst;

SELECT '-- K. a cancelled conversion, then an unrelated mutation that rewrites the part';
DROP TABLE IF EXISTS t_killed;
CREATE TABLE t_killed
(
    id UInt64,
    b Int32,
    pad UInt64,
    PROJECTION p (SELECT toInt64(b), count() GROUP BY toInt64(b))
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 4, min_bytes_for_full_part_storage = 0, min_bytes_for_wide_part = 1000000000;
INSERT INTO t_killed SELECT number, toInt32(1073741825 + number * 2), number FROM numbers(4);
SYSTEM STOP MERGES t_killed;
ALTER TABLE t_killed MODIFY COLUMN b Float32 SETTINGS mutations_sync = 0, alter_sync = 0;
KILL MUTATION WHERE database = currentDatabase() AND table = 't_killed' FORMAT Null;
SYSTEM START MERGES t_killed;
-- nothing is left that would ever convert the data, and this mutation rewrites the part anyway
ALTER TABLE t_killed UPDATE pad = pad + 1 WHERE 1 SETTINGS mutations_sync = 2, alter_sync = 2;
SELECT 'K recorded type', type FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_killed' AND active AND column = 'b';
SELECT 'K authoritative', toInt64(b) AS k, count() AS c FROM t_killed GROUP BY k ORDER BY k
SETTINGS optimize_use_projections = 0;
SELECT 'K with projections', toInt64(b) AS k, count() AS c FROM t_killed GROUP BY k ORDER BY k
SETTINGS optimize_use_projections = 1;
-- the projection is rebuilt from the current data rather than dropped from the new part
SELECT 'K projection present', count() FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_killed' AND active AND name = 'p';
SELECT 'K forced', toInt64(b) AS k, count() AS c FROM t_killed GROUP BY k ORDER BY k
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT 'K check';
CHECK TABLE t_killed SETTINGS check_query_single_value_result = 1;
DROP TABLE t_killed;

SELECT '-- F2. control: an ordinary mutation with no type change keeps its projections';
DROP TABLE IF EXISTS t_plain_mutation;
CREATE TABLE t_plain_mutation
(
    id UInt64,
    b Int32,
    pad UInt64,
    PROJECTION p (SELECT toInt64(b), count() GROUP BY toInt64(b))
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 4, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_plain_mutation SELECT number, toInt32(1073741825 + number * 2), number FROM numbers(4);
ALTER TABLE t_plain_mutation UPDATE pad = pad + 1 WHERE 1 SETTINGS mutations_sync = 2, alter_sync = 2;
SELECT 'F2 projection kept', count() FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_plain_mutation' AND active AND name = 'p';
SELECT 'F2 with projections', toInt64(b) AS k, count() AS c FROM t_plain_mutation GROUP BY k ORDER BY k
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT 'F2 check';
CHECK TABLE t_plain_mutation SETTINGS check_query_single_value_result = 1;
DROP TABLE t_plain_mutation;

SELECT '-- L. control: a mutation that only removes files keeps the projection on disk';
DROP TABLE IF EXISTS t_files_only;
CREATE TABLE t_files_only
(
    id UInt64,
    b Int32,
    unrelated String,
    PROJECTION p (SELECT toInt64(b), count() GROUP BY toInt64(b))
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 4, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_files_only SELECT number, toInt32(1073741825 + number * 2), 'x' FROM numbers(4);
SYSTEM STOP MERGES t_files_only;
ALTER TABLE t_files_only MODIFY COLUMN b Float32 SETTINGS mutations_sync = 0, alter_sync = 0;
KILL MUTATION WHERE database = currentDatabase() AND table = 't_files_only' FORMAT Null;
SYSTEM START MERGES t_files_only;
ALTER TABLE t_files_only DROP COLUMN unrelated SETTINGS mutations_sync = 2, alter_sync = 2;
-- no column data was rewritten, so the part still records the old type and the read falls back
SELECT 'L recorded type', type FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_files_only' AND active AND column = 'b';
SELECT 'L projection kept', count() FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_files_only' AND active AND name = 'p';
SELECT 'L authoritative', toInt64(b) AS k, count() AS c FROM t_files_only GROUP BY k ORDER BY k
SETTINGS optimize_use_projections = 0;
SELECT 'L with projections', toInt64(b) AS k, count() AS c FROM t_files_only GROUP BY k ORDER BY k
SETTINGS optimize_use_projections = 1;
SELECT 'L check';
CHECK TABLE t_files_only SETTINGS check_query_single_value_result = 1;
DROP TABLE t_files_only;

SELECT '-- U. a merge of a projection whose key the source part does not record';
DROP TABLE IF EXISTS t_carry_missing_key;
CREATE TABLE t_carry_missing_key (id UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 4, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
-- a materialised `_block_number` / `_block_offset` makes a filter on a column the part does not
-- record match no rows at all, which is wrong before any projection is considered
         enable_block_number_column = 0, enable_block_offset_column = 0;
INSERT INTO t_carry_missing_key SELECT number FROM numbers(4);
ALTER TABLE t_carry_missing_key ADD COLUMN dt DateTime('UTC') DEFAULT '2026-01-01 05:00:00'
SETTINGS mutations_sync = 2, alter_sync = 2;
ALTER TABLE t_carry_missing_key ADD PROJECTION p (SELECT id, dt ORDER BY dt) SETTINGS alter_sync = 2;
ALTER TABLE t_carry_missing_key MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2, alter_sync = 2;
SYSTEM STOP MERGES t_carry_missing_key;
ALTER TABLE t_carry_missing_key MODIFY COLUMN dt DateTime('Asia/Tokyo')
SETTINGS mutations_sync = 2, alter_sync = 2;
-- the second part is written after the retype, so it records `dt` at the declared type and carries a
-- projection of its own; the merge then sees a projection part for every source part
INSERT INTO t_carry_missing_key (id) SELECT 100 + number FROM numbers(2);
SYSTEM START MERGES t_carry_missing_key;
OPTIMIZE TABLE t_carry_missing_key FINAL;
SELECT 'U parts', count() FROM system.parts
WHERE database = currentDatabase() AND table = 't_carry_missing_key' AND active;
SELECT 'U authoritative', count(), min(toUInt32(dt)) FROM t_carry_missing_key
WHERE dt = toDateTime('2026-01-01 05:00:00', 'Asia/Tokyo')
SETTINGS optimize_use_projections = 0, use_query_condition_cache = 0, optimize_trivial_count_query = 0;
SELECT 'U with projections', count(), min(toUInt32(dt)) FROM t_carry_missing_key
WHERE dt = toDateTime('2026-01-01 05:00:00', 'Asia/Tokyo')
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1,
         use_query_condition_cache = 0, optimize_trivial_count_query = 0;
SELECT 'U check';
CHECK TABLE t_carry_missing_key SETTINGS check_query_single_value_result = 1;
DROP TABLE t_carry_missing_key;

SELECT '-- X. a merge of an aggregate projection grouped by a column the source part does not record';
DROP TABLE IF EXISTS t_carry_agg_default;
CREATE TABLE t_carry_agg_default (id UInt64, dt DateTime('UTC')) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 4, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
-- the two block columns are pinned off for the reason given in case U
         enable_block_number_column = 0, enable_block_offset_column = 0;
INSERT INTO t_carry_agg_default SELECT number, toDateTime('2026-01-01 00:00:00', 'UTC') + INTERVAL number HOUR
FROM numbers(4);
-- a metadata-only add, so the part records no `h` and the projection freezes the hours the DEFAULT
-- produced while `dt` read as DateTime('UTC')
ALTER TABLE t_carry_agg_default ADD COLUMN h UInt8 DEFAULT toHour(dt) SETTINGS mutations_sync = 2, alter_sync = 2;
ALTER TABLE t_carry_agg_default ADD PROJECTION p (SELECT h, count() GROUP BY h) SETTINGS alter_sync = 2;
ALTER TABLE t_carry_agg_default MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2, alter_sync = 2;
SYSTEM STOP MERGES t_carry_agg_default;
ALTER TABLE t_carry_agg_default MODIFY COLUMN dt DateTime('Asia/Tokyo')
SETTINGS mutations_sync = 2, alter_sync = 2;
-- the second part is written after the retype, so it records `dt` and `h` at the declared types and
-- carries a projection of its own; the merge then sees a projection part for every source part
INSERT INTO t_carry_agg_default (id, dt)
SELECT 100 + number, toDateTime('2026-01-01 00:00:00', 'Asia/Tokyo') + INTERVAL number HOUR FROM numbers(2);
SYSTEM START MERGES t_carry_agg_default;
OPTIMIZE TABLE t_carry_agg_default FINAL;
SELECT 'X parts', count() FROM system.parts
WHERE database = currentDatabase() AND table = 't_carry_agg_default' AND active;
SELECT 'X authoritative', h, count() AS n FROM t_carry_agg_default GROUP BY h ORDER BY h
SETTINGS optimize_use_projections = 0;
SELECT 'X with projections', h, count() AS n FROM t_carry_agg_default GROUP BY h ORDER BY h
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT 'X check';
CHECK TABLE t_carry_agg_default SETTINGS check_query_single_value_result = 1;
DROP TABLE t_carry_agg_default;

SELECT '-- D1. a part detached before the type change and attached after it, projection sorted by the column';
DROP TABLE IF EXISTS t_carry_detached_key;
CREATE TABLE t_carry_detached_key (id UInt64, s String, PROJECTION p (SELECT id, s ORDER BY s))
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_carry_detached_key SELECT number, toString(number + 8) FROM numbers(4);
ALTER TABLE t_carry_detached_key DETACH PARTITION tuple();
ALTER TABLE t_carry_detached_key MODIFY COLUMN s UInt64 SETTINGS mutations_sync = 2, alter_sync = 2;
ALTER TABLE t_carry_detached_key ATTACH PARTITION tuple();
SELECT 'D1 authoritative', groupArray(id) FROM (SELECT id FROM t_carry_detached_key WHERE s < 10 ORDER BY id)
SETTINGS optimize_use_projections = 0;
SELECT groupArray(id) FROM (SELECT id FROM t_carry_detached_key WHERE s < 10 ORDER BY id)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }
OPTIMIZE TABLE t_carry_detached_key FINAL;
SELECT 'D1 projection after the merge', groupArray(id) FROM (SELECT id FROM t_carry_detached_key WHERE s < 10 ORDER BY id)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT 'D1 check';
CHECK TABLE t_carry_detached_key SETTINGS check_query_single_value_result = 1;
DROP TABLE t_carry_detached_key;

SELECT '-- D2. the same with a projection that computes from the column';
DROP TABLE IF EXISTS t_carry_detached_agg;
CREATE TABLE t_carry_detached_agg (id UInt64, dt DateTime('UTC'), PROJECTION p (SELECT toHour(dt) AS h, count() GROUP BY h))
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_carry_detached_agg SELECT number, toDateTime('2026-01-01 00:00:00', 'UTC') + INTERVAL number HOUR FROM numbers(3);
ALTER TABLE t_carry_detached_agg DETACH PARTITION tuple();
ALTER TABLE t_carry_detached_agg MODIFY COLUMN dt DateTime('Asia/Tokyo') SETTINGS mutations_sync = 2, alter_sync = 2;
ALTER TABLE t_carry_detached_agg ATTACH PARTITION tuple();
SELECT 'D2 authoritative', groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_carry_detached_agg GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 0;
SELECT 'D2 with projections', groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_carry_detached_agg GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1;
OPTIMIZE TABLE t_carry_detached_agg FINAL;
SELECT 'D2 projection after the merge', groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_carry_detached_agg GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT 'D2 check';
CHECK TABLE t_carry_detached_agg SETTINGS check_query_single_value_result = 1;
DROP TABLE t_carry_detached_agg;

SELECT '-- L1. a new field of a named Tuple, read by the DEFAULT of a column that the part does not store';
DROP TABLE IF EXISTS t_carry_lazy_tuple;
CREATE TABLE t_carry_lazy_tuple (id UInt64, x Tuple(a String)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_carry_lazy_tuple SELECT number, tuple('x') FROM numbers(3);
ALTER TABLE t_carry_lazy_tuple ADD COLUMN h UInt64 DEFAULT length(toJSONString(x)) SETTINGS alter_sync = 2;
ALTER TABLE t_carry_lazy_tuple ADD PROJECTION p (SELECT id, sum(h) AS s GROUP BY id) SETTINGS alter_sync = 2;
ALTER TABLE t_carry_lazy_tuple MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2, alter_sync = 2;
SELECT 'L1 control, projection answers before the change', groupArray(s) FROM (SELECT sum(h) AS s FROM t_carry_lazy_tuple GROUP BY id ORDER BY id)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
ALTER TABLE t_carry_lazy_tuple MODIFY COLUMN x Tuple(a String, b UInt8)
SETTINGS allow_metadata_only_named_tuple_alter = 1, alter_sync = 2;
SELECT 'L1 authoritative', groupArray(s) FROM (SELECT sum(h) AS s FROM t_carry_lazy_tuple GROUP BY id ORDER BY id)
SETTINGS optimize_use_projections = 0;
SELECT groupArray(s) FROM (SELECT sum(h) AS s FROM t_carry_lazy_tuple GROUP BY id ORDER BY id)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }
OPTIMIZE TABLE t_carry_lazy_tuple FINAL;
SELECT 'L1 projection after the merge', groupArray(s) FROM (SELECT sum(h) AS s FROM t_carry_lazy_tuple GROUP BY id ORDER BY id)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT 'L1 check';
CHECK TABLE t_carry_lazy_tuple SETTINGS check_query_single_value_result = 1;
DROP TABLE t_carry_lazy_tuple;

SELECT '-- L2. a JSON type hint changed on a column that only the projection stores';
DROP TABLE IF EXISTS t_carry_lazy_json;
CREATE TABLE t_carry_lazy_json (id UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_carry_lazy_json SELECT number FROM numbers(3);
ALTER TABLE t_carry_lazy_json ADD COLUMN j JSON(a String) SETTINGS alter_sync = 2;
ALTER TABLE t_carry_lazy_json ADD PROJECTION p (SELECT id, j ORDER BY id) SETTINGS alter_sync = 2;
ALTER TABLE t_carry_lazy_json MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2, alter_sync = 2;
SELECT 'L2 control, projection answers before the change', groupArray(toJSONString(j)) FROM (SELECT j FROM t_carry_lazy_json WHERE id >= 0 ORDER BY id)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
ALTER TABLE t_carry_lazy_json MODIFY COLUMN j JSON(a Nullable(String)) SETTINGS enable_json_lazy_type_hints = 1, alter_sync = 2;
SELECT 'L2 authoritative', groupArray(toJSONString(j)) FROM (SELECT j FROM t_carry_lazy_json WHERE id >= 0 ORDER BY id)
SETTINGS optimize_use_projections = 0;
SELECT groupArray(toJSONString(j)) FROM (SELECT j FROM t_carry_lazy_json WHERE id >= 0 ORDER BY id)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }
OPTIMIZE TABLE t_carry_lazy_json FINAL;
SELECT 'L2 projection after the merge', groupArray(toJSONString(j)) FROM (SELECT j FROM t_carry_lazy_json WHERE id >= 0 ORDER BY id)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT 'L2 check';
CHECK TABLE t_carry_lazy_json SETTINGS check_query_single_value_result = 1;
DROP TABLE t_carry_lazy_json;

SELECT '-- L3. a time zone changed in a flattened Nested, read as a whole by the DEFAULT of a column that the part does not store';
DROP TABLE IF EXISTS t_carry_lazy_nested;
CREATE TABLE t_carry_lazy_nested (id UInt64, `n.dt` Array(DateTime('UTC')), `m.dt` Array(DateTime('UTC'))) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_carry_lazy_nested SELECT number, [toDateTime('2026-01-01 00:00:00', 'UTC') + INTERVAL number HOUR] AS a, a FROM numbers(3);
ALTER TABLE t_carry_lazy_nested ADD COLUMN h UInt64 DEFAULT arraySum(arrayMap(x -> toHour(x.dt), n)) SETTINGS alter_sync = 2;
ALTER TABLE t_carry_lazy_nested ADD PROJECTION p (SELECT h, count() GROUP BY h) SETTINGS alter_sync = 2;
ALTER TABLE t_carry_lazy_nested MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2, alter_sync = 2;
ALTER TABLE t_carry_lazy_nested MODIFY COLUMN `m.dt` Array(DateTime('Asia/Tokyo')) SETTINGS mutations_sync = 2, alter_sync = 2;
SELECT 'L3 control, projection answers after a change of another Nested', groupArray(h) FROM (SELECT h, count() FROM t_carry_lazy_nested GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
ALTER TABLE t_carry_lazy_nested MODIFY COLUMN `n.dt` Array(DateTime('Asia/Tokyo')) SETTINGS mutations_sync = 2, alter_sync = 2;
SELECT 'L3 authoritative', groupArray(h) FROM (SELECT h, count() FROM t_carry_lazy_nested GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 0;
SELECT groupArray(h) FROM (SELECT h, count() FROM t_carry_lazy_nested GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }
OPTIMIZE TABLE t_carry_lazy_nested FINAL;
SELECT 'L3 projection after the merge', groupArray(h) FROM (SELECT h, count() FROM t_carry_lazy_nested GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT 'L3 check';
CHECK TABLE t_carry_lazy_nested SETTINGS check_query_single_value_result = 1;
DROP TABLE t_carry_lazy_nested;

SELECT '-- L4. a time zone changed, then the column renamed by a mutation that writes the whole part again';
DROP TABLE IF EXISTS t_carry_rename;
CREATE TABLE t_carry_rename (id UInt64, dt DateTime('UTC'), h UInt64 DEFAULT toHour(dt), PROJECTION p (SELECT h, count() GROUP BY h))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = '1G', min_rows_for_wide_part = 1000000, min_bytes_for_full_part_storage = 0;
INSERT INTO t_carry_rename SELECT number, toDateTime('2026-01-01 00:00:00', 'UTC') + INTERVAL number HOUR, 77 FROM numbers(3);
-- the projection is computed again from the DEFAULT, and the part does not store `h`
ALTER TABLE t_carry_rename CLEAR COLUMN h SETTINGS mutations_sync = 2, alter_sync = 2;
SELECT 'L4 control, projection answers before the change', groupArray(h) FROM (SELECT h, count() FROM t_carry_rename GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
ALTER TABLE t_carry_rename MODIFY COLUMN dt DateTime('Asia/Tokyo') SETTINGS mutations_sync = 2, alter_sync = 2;
ALTER TABLE t_carry_rename RENAME COLUMN dt TO x SETTINGS mutations_sync = 2, alter_sync = 2;
SELECT 'L4 recorded type', type FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_carry_rename' AND active AND column = 'x';
SELECT 'L4 authoritative', groupArray(h) FROM (SELECT h, count() FROM t_carry_rename GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 0;
SELECT 'L4 projection after the mutation', groupArray(h) FROM (SELECT h, count() FROM t_carry_rename GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT 'L4 check';
CHECK TABLE t_carry_rename SETTINGS check_query_single_value_result = 1;
DROP TABLE t_carry_rename;

SELECT '-- M1. MATERIALIZE PROJECTION after a time zone change, on a part written column per column';
DROP TABLE IF EXISTS t_materialize;
CREATE TABLE t_materialize
(
    id UInt64,
    dt DateTime('UTC'),
    PROJECTION p (SELECT toHour(dt) AS h, count() GROUP BY h)
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_materialize SELECT number, toDateTime('2026-01-01 00:00:00', 'UTC') + INTERVAL number HOUR FROM numbers(3);
ALTER TABLE t_materialize MODIFY COLUMN dt DateTime('Asia/Tokyo') SETTINGS mutations_sync = 2, alter_sync = 2;
SELECT 'M1 before', groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_materialize GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }
ALTER TABLE t_materialize MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2, alter_sync = 2;
SELECT 'M1 recorded type', type FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_materialize' AND active AND column = 'dt';
SELECT 'M1 after', groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_materialize GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT 'M1 check';
CHECK TABLE t_materialize SETTINGS check_query_single_value_result = 1;
DROP TABLE t_materialize;

SELECT '-- M2. the same with a skip index that is not rebuilt: the part keeps the old type, which tells that the index is stale, and the projection waits for a merge';
DROP TABLE IF EXISTS t_materialize_index;
CREATE TABLE t_materialize_index
(
    id UInt64,
    dt DateTime('UTC'),
    INDEX i toHour(dt) TYPE minmax GRANULARITY 1,
    PROJECTION p (SELECT toHour(dt) AS h, count() GROUP BY h)
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 1, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, alter_column_secondary_index_mode = 'rebuild';
INSERT INTO t_materialize_index SELECT number, toDateTime('2026-01-01 00:00:00', 'UTC') + INTERVAL number HOUR FROM numbers(3);
ALTER TABLE t_materialize_index MODIFY COLUMN dt DateTime('Asia/Tokyo') SETTINGS mutations_sync = 2, alter_sync = 2;
ALTER TABLE t_materialize_index MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2, alter_sync = 2;
SELECT 'M2 by the index', groupArray(id) FROM t_materialize_index WHERE toHour(dt) = 10 SETTINGS optimize_use_projections = 0;
SELECT 'M2 with projections', groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_materialize_index GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1;
SELECT 'M2 before a merge', groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_materialize_index GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1; -- { serverError PROJECTION_NOT_USED }
OPTIMIZE TABLE t_materialize_index FINAL;
SELECT 'M2 by the index after a merge', groupArray(id) FROM t_materialize_index WHERE toHour(dt) = 10 SETTINGS optimize_use_projections = 0;
SELECT 'M2 after a merge', groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_materialize_index GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
DROP TABLE t_materialize_index;

SELECT '-- M3. a mutation of another column carries the projection over, and a merge can still rebuild it';
DROP TABLE IF EXISTS t_unrelated;
CREATE TABLE t_unrelated
(
    id UInt64,
    dt DateTime('UTC'),
    pad UInt64,
    PROJECTION p (SELECT toHour(dt) AS h, count() GROUP BY h)
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_unrelated SELECT number, toDateTime('2026-01-01 00:00:00', 'UTC') + INTERVAL number HOUR, 0 FROM numbers(3);
ALTER TABLE t_unrelated MODIFY COLUMN dt DateTime('Asia/Tokyo') SETTINGS mutations_sync = 2, alter_sync = 2;
ALTER TABLE t_unrelated UPDATE pad = 1 WHERE 1 SETTINGS mutations_sync = 2;
SELECT 'M3 with projections', groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_unrelated GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1;
OPTIMIZE TABLE t_unrelated FINAL;
SELECT 'M3 after a merge', groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_unrelated GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
DROP TABLE t_unrelated;

SELECT '-- M4. MATERIALIZE PROJECTION when the part does not store the column because all its values were defaults';
DROP TABLE IF EXISTS t_materialize_omitted;
CREATE TABLE t_materialize_omitted
(
    id UInt64,
    dt DateTime('UTC'),
    x Tuple(dt DateTime('UTC')),
    PROJECTION p (SELECT toHour(dt) AS h, count() GROUP BY h),
    PROJECTION q (SELECT toHour(x.dt) AS h, count() GROUP BY h)
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 4, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
         skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';
INSERT INTO t_materialize_omitted SELECT number, 0, tuple(0) FROM numbers(3);
SELECT 'M4 columns stored', groupArray(column) FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_materialize_omitted' AND active;
ALTER TABLE t_materialize_omitted MODIFY COLUMN dt DateTime('Asia/Tokyo'), MODIFY COLUMN x Tuple(dt DateTime('Asia/Tokyo'))
SETTINGS mutations_sync = 2, alter_sync = 2;
ALTER TABLE t_materialize_omitted MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2, alter_sync = 2;
ALTER TABLE t_materialize_omitted MATERIALIZE PROJECTION q SETTINGS mutations_sync = 2, alter_sync = 2;
SELECT 'M4 after', h, c FROM (SELECT toHour(dt) AS h, count() AS c FROM t_materialize_omitted GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT 'M4 after, by a subcolumn', h, c FROM (SELECT toHour(x.dt) AS h, count() AS c FROM t_materialize_omitted GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT 'M4 check';
CHECK TABLE t_materialize_omitted SETTINGS check_query_single_value_result = 1;
DROP TABLE t_materialize_omitted;
