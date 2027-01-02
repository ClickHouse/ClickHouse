-- With `share_nested_offsets = 1` the arrays of a `Nested` share their sizes in a data part. A mutation that would write one of them with
-- other sizes than the arrays that it leaves in the part has to fail and keep the part.

SET mutations_sync = 2, alter_sync = 2;

SELECT 'MATERIALIZE COLUMN with a DEFAULT of other sizes, Wide part';
CREATE TABLE materialize_wide (id UInt64, `n.a` Array(UInt64)) ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO materialize_wide VALUES (1, [1, 2]), (2, [3]);
ALTER TABLE materialize_wide ADD COLUMN `n.c` Array(UInt64) DEFAULT [7, 8, 9];
ALTER TABLE materialize_wide MATERIALIZE COLUMN `n.c`; -- { serverError UNFINISHED }
SELECT latest_fail_reason LIKE '%SIZES_OF_ARRAYS_DONT_MATCH%', latest_fail_reason LIKE '%REMOVE DEFAULT%', latest_fail_reason LIKE '%KILL MUTATION%'
FROM system.mutations WHERE database = currentDatabase() AND table = 'materialize_wide' AND NOT is_done;
KILL MUTATION WHERE database = currentDatabase() AND table = 'materialize_wide' SYNC FORMAT Null;
ALTER TABLE materialize_wide MODIFY COLUMN `n.c` DEFAULT arrayMap(x -> x * 10, `n.a`);
ALTER TABLE materialize_wide MATERIALIZE COLUMN `n.c`;
SELECT * FROM materialize_wide ORDER BY id;

SELECT 'MATERIALIZE COLUMN with a DEFAULT of other sizes, Compact part';
CREATE TABLE materialize_compact (id UInt64, `n.a` Array(UInt64)) ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000000, min_bytes_for_full_part_storage = 0;
INSERT INTO materialize_compact VALUES (1, [1, 2]), (2, [3]);
ALTER TABLE materialize_compact ADD COLUMN `n.c` Array(UInt64) DEFAULT [7, 8, 9];
ALTER TABLE materialize_compact MATERIALIZE COLUMN `n.c`; -- { serverError UNFINISHED }
SELECT latest_fail_reason LIKE '%SIZES_OF_ARRAYS_DONT_MATCH%', latest_fail_reason LIKE '%REMOVE DEFAULT%', latest_fail_reason LIKE '%KILL MUTATION%'
FROM system.mutations WHERE database = currentDatabase() AND table = 'materialize_compact' AND NOT is_done;
KILL MUTATION WHERE database = currentDatabase() AND table = 'materialize_compact' SYNC FORMAT Null;
ALTER TABLE materialize_compact MODIFY COLUMN `n.c` DEFAULT arrayMap(x -> x * 10, `n.a`);
ALTER TABLE materialize_compact MATERIALIZE COLUMN `n.c`;
SELECT * FROM materialize_compact ORDER BY id;

SELECT 'CLEAR of an array that another array of the Nested is calculated from';
CREATE TABLE clear_source (id UInt64, `n.a` Array(UInt64), `n.d` Array(UInt64), `n.e` Array(UInt64) MATERIALIZED arrayMap(x -> x + 1, `n.d`)) ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO clear_source VALUES (1, [1, 2], [3, 4]), (2, [5], [6]);
ALTER TABLE clear_source CLEAR COLUMN `n.d`;
SELECT `n.a`, `n.d`, `n.e` FROM clear_source ORDER BY id;

SELECT 'the same next to an array with a DEFAULT and a TTL';
CREATE TABLE clear_source_ttl (id UInt64, d DateTime, `n.a` Array(UInt64), `n.d` Array(UInt64), `n.e` Array(UInt64) MATERIALIZED arrayMap(x -> x + 1, `n.d`),
    `n.c` Array(UInt64) DEFAULT arrayMap(x -> 0, `n.a`) TTL d + INTERVAL length(`n.d`) DAY) ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO clear_source_ttl VALUES (1, '2100-01-01 00:00:00', [1, 2], [3, 4], [5, 6]);
ALTER TABLE clear_source_ttl CLEAR COLUMN `n.d`;
SELECT `n.a`, `n.d`, `n.e`, `n.c` FROM clear_source_ttl;

SELECT 'UPDATE of what an array of other sizes is calculated from';
CREATE TABLE recalculate (id UInt64, k UInt64, `n.a` Array(UInt64), `n.m` Array(UInt64) MATERIALIZED range(k)) ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO recalculate VALUES (1, 2, [1, 2]), (2, 1, [3]);
ALTER TABLE recalculate UPDATE k = 3 WHERE 1; -- { serverError UNFINISHED }
KILL MUTATION WHERE database = currentDatabase() AND table = 'recalculate' SYNC FORMAT Null;
SELECT k, `n.a`, `n.m` FROM recalculate ORDER BY id;

SELECT 'the last stored array of the Nested is removed';
CREATE TABLE last_stored (id UInt64, `n.b` Array(UInt64)) ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO last_stored VALUES (1, [3, 4]);
ALTER TABLE last_stored ADD COLUMN `n.a` Array(UInt64);
ALTER TABLE last_stored ADD COLUMN m Array(UInt64) MATERIALIZED arrayMap(x -> x + 1, `n.a`), ADD PROJECTION p (SELECT `n.a`, count() GROUP BY `n.a`);
ALTER TABLE last_stored MATERIALIZE COLUMN m, MATERIALIZE PROJECTION p;
CREATE TABLE last_stored_dropped AS last_stored;
ALTER TABLE last_stored_dropped ATTACH PARTITION ID 'all' FROM last_stored;
CREATE TABLE last_stored_converted AS last_stored;
ALTER TABLE last_stored_converted ATTACH PARTITION ID 'all' FROM last_stored;
ALTER TABLE last_stored CLEAR COLUMN `n.b`;
ALTER TABLE last_stored_dropped DROP COLUMN `n.b`;
ALTER TABLE last_stored_converted MODIFY COLUMN `n.b` String;
SELECT `n.a`, m FROM last_stored;
SELECT `n.a`, count() FROM last_stored GROUP BY `n.a` SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT `n.a`, m FROM last_stored_dropped;
SELECT `n.a`, count() FROM last_stored_dropped GROUP BY `n.a` SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT `n.a`, m FROM last_stored_converted;
SELECT `n.a`, count() FROM last_stored_converted GROUP BY `n.a` SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

SELECT 'the same in one task with an index build, and CLEAR of an ordinary column';
CREATE TABLE clear_with_index (id UInt64, v UInt64, b UInt64, mb UInt64 MATERIALIZED b + 1, `n.b` Array(UInt64)) ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO clear_with_index VALUES (1, 7, 10, [3, 4]);
ALTER TABLE clear_with_index ADD COLUMN `n.a` Array(UInt64);
ALTER TABLE clear_with_index ADD COLUMN m UInt64 MATERIALIZED length(`n.a`), ADD INDEX idx v TYPE minmax;
ALTER TABLE clear_with_index MATERIALIZE COLUMN m;
SELECT b, mb, `n.a`, m FROM clear_with_index;
SYSTEM STOP MERGES clear_with_index;
ALTER TABLE clear_with_index MATERIALIZE INDEX idx SETTINGS mutations_sync = 0;
ALTER TABLE clear_with_index CLEAR COLUMN b, DROP COLUMN `n.b` SETTINGS mutations_sync = 0, alter_sync = 0;
SYSTEM START MERGES clear_with_index;
ALTER TABLE clear_with_index MATERIALIZE INDEX idx;
SELECT b, mb, `n.a`, m FROM clear_with_index;

SELECT 'the same with a key calculated from an array that is not stored';
CREATE TABLE last_stored_key (id UInt64, `n.b` Array(UInt64), `n.a` Array(UInt64), mk UInt64 MATERIALIZED length(`n.a`) + id) ENGINE = MergeTree ORDER BY mk
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO last_stored_key VALUES (1, [3, 4, 5, 6, 7], [1, 1, 1, 1, 1]), (2, [5], [1]);
ALTER TABLE last_stored_key CLEAR COLUMN `n.a`;
ALTER TABLE last_stored_key CLEAR COLUMN `n.b`;
SELECT id, `n.a`, mk FROM last_stored_key ORDER BY mk SETTINGS optimize_read_in_order = 1;

SELECT 'UPDATE of an array that the part does not store';
CREATE TABLE update_new (id UInt64, `n.a` Array(UInt64)) ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO update_new VALUES (1, [1, 2]), (2, [3]);
ALTER TABLE update_new ADD COLUMN `n.x` Array(UInt64) DEFAULT [];
ALTER TABLE update_new UPDATE `n.x` = [] WHERE 1; -- { serverError UNFINISHED }
KILL MUTATION WHERE database = currentDatabase() AND table = 'update_new' SYNC FORMAT Null;
SELECT `n.a` FROM update_new ORDER BY id;
ALTER TABLE update_new UPDATE `n.x` = arrayMap(x -> x * 10, `n.a`) WHERE 1;
SELECT `n.a`, `n.x` FROM update_new ORDER BY id;

SELECT 'the same UPDATE on the fly';
CREATE TABLE on_fly (id UInt64, n Nested(a UInt64, c UInt64)) ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO on_fly VALUES (1, [1, 2], [3, 4]);
ALTER TABLE on_fly ADD COLUMN `n.x` Array(UInt64) DEFAULT [];
SYSTEM STOP MERGES on_fly;
ALTER TABLE on_fly UPDATE `n.x` = [5, 6] WHERE 1 SETTINGS mutations_sync = 0;
SELECT `n.x` FROM on_fly SETTINGS apply_mutations_on_fly = 1;
SELECT `n.a`, `n.c`, `n.x` FROM on_fly SETTINGS apply_mutations_on_fly = 1;
CREATE TABLE on_fly_renamed (id UInt64, n Nested(a UInt64, c UInt64)) ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO on_fly_renamed VALUES (1, [1, 2], [3, 4]);
ALTER TABLE on_fly_renamed ADD COLUMN `n.x` Array(UInt64) DEFAULT [];
SYSTEM STOP MERGES on_fly_renamed;
ALTER TABLE on_fly_renamed RENAME COLUMN `n.a` TO `n.aa`, RENAME COLUMN `n.c` TO `n.cc` SETTINGS alter_sync = 0;
ALTER TABLE on_fly_renamed UPDATE `n.x` = [5, 6] WHERE 1 SETTINGS mutations_sync = 0;
SELECT `n.x` FROM on_fly_renamed SETTINGS apply_mutations_on_fly = 1;
SELECT `n.aa`, `n.cc`, `n.x` FROM on_fly_renamed SETTINGS apply_mutations_on_fly = 1;
ALTER TABLE on_fly UPDATE `n.x` = [] WHERE 1 SETTINGS mutations_sync = 0;
SELECT `n.a`, `n.x` FROM on_fly SETTINGS apply_mutations_on_fly = 1; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }

SELECT 'the part stores the array as another type';
CREATE TABLE stored_as_string (id UInt64, `n.x` String, `n.a` Array(UInt64)) ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO stored_as_string VALUES (1, '[7]', [1, 2]), (2, '[8]', [3]);
SYSTEM STOP MERGES stored_as_string;
ALTER TABLE stored_as_string DROP COLUMN `n.a`, MODIFY COLUMN `n.x` Array(UInt64) SETTINGS alter_sync = 0;
KILL MUTATION WHERE database = currentDatabase() AND table = 'stored_as_string' SYNC FORMAT Null;
ALTER TABLE stored_as_string ADD COLUMN `n.a` Array(UInt64);
SYSTEM START MERGES stored_as_string;
ALTER TABLE stored_as_string MODIFY COLUMN `n.x` Array(UInt32); -- { serverError UNFINISHED }
KILL MUTATION WHERE database = currentDatabase() AND table = 'stored_as_string' SYNC FORMAT Null;
SELECT `n.a` FROM stored_as_string ORDER BY id;

SELECT 'a column TTL resets an array to a DEFAULT of other sizes';
CREATE TABLE ttl_merge (id UInt64, d DateTime, `n.a` Array(UInt64), `n.c` Array(UInt64) DEFAULT [7] TTL d) ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, merge_with_ttl_timeout = 86400;
SYSTEM STOP TTL MERGES ttl_merge;
INSERT INTO ttl_merge VALUES (1, '2000-01-01 00:00:00', [1, 2], [3, 4]), (2, '2100-01-01 00:00:00', [5, 6], [7, 8]);
SYSTEM START TTL MERGES ttl_merge;
OPTIMIZE TABLE ttl_merge FINAL; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT `n.a`, `n.c` FROM ttl_merge ORDER BY id;
CREATE TABLE ttl_mutation (id UInt64, d DateTime, `n.a` Array(UInt64), `n.c` Array(UInt64) DEFAULT [7]) ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, merge_with_ttl_timeout = 86400;
INSERT INTO ttl_mutation VALUES (1, '2000-01-01 00:00:00', [1, 2], [3, 4]), (2, '2100-01-01 00:00:00', [5, 6], [7, 8]);
ALTER TABLE ttl_mutation MODIFY COLUMN `n.c` Array(UInt64) DEFAULT [7] TTL d SETTINGS materialize_ttl_after_modify = 1; -- { serverError UNFINISHED }
KILL MUTATION WHERE database = currentDatabase() AND table = 'ttl_mutation' SYNC FORMAT Null;
SELECT `n.a`, `n.c` FROM ttl_mutation ORDER BY id;

SELECT 'a column TTL resets every array of the Nested';
CREATE TABLE ttl_all (id UInt64, d DateTime, `n.a` Array(UInt64) DEFAULT [7] TTL d, `n.c` Array(UInt64) DEFAULT [8] TTL d) ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, merge_with_ttl_timeout = 86400;
SYSTEM STOP TTL MERGES ttl_all;
INSERT INTO ttl_all VALUES (1, '2000-01-01 00:00:00', [1, 2], [3, 4]), (2, '2100-01-01 00:00:00', [5, 6], [7, 8]);
SYSTEM START TTL MERGES ttl_all;
OPTIMIZE TABLE ttl_all FINAL;
SELECT `n.a`, `n.c` FROM ttl_all ORDER BY id;
ALTER TABLE ttl_all UPDATE d = '2000-01-01 00:00:00' WHERE id = 2;
SELECT `n.a`, `n.c` FROM ttl_all ORDER BY id;

SELECT 'the only array of its Nested that the part stores';
CREATE TABLE ttl_lone (id UInt64, d DateTime, `n.c` Array(UInt64) DEFAULT [7] TTL d) ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, merge_with_ttl_timeout = 86400;
SYSTEM STOP TTL MERGES ttl_lone;
INSERT INTO ttl_lone VALUES (1, '2000-01-01 00:00:00', [3, 4]), (2, '2100-01-01 00:00:00', [7, 8]);
ALTER TABLE ttl_lone ADD COLUMN `n.x` Array(UInt64);
SYSTEM START TTL MERGES ttl_lone;
OPTIMIZE TABLE ttl_lone FINAL;
SELECT `n.c`, `n.x` FROM ttl_lone ORDER BY id;

SELECT 'an array that the mutation clears, Compact part';
CREATE TABLE ttl_cleared (id UInt64, d DateTime, v UInt64 TTL d, `n.a` Array(UInt64), `n.c` Array(UInt64) DEFAULT range(v) TTL d,
    e UInt64 TTL d + INTERVAL length(`n.c`) DAY) ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000000, min_bytes_for_full_part_storage = 0, merge_with_ttl_timeout = 86400;
SYSTEM STOP TTL MERGES ttl_cleared;
INSERT INTO ttl_cleared VALUES (1, '2000-01-01 00:00:00', 2, [1, 2], [3, 4], 1), (2, '2100-01-01 00:00:00', 1, [3], [5], 1);
ALTER TABLE ttl_cleared CLEAR COLUMN `n.c`;
SELECT `n.a`, `n.c` FROM ttl_cleared ORDER BY id;

SELECT 'an array that the part records as missing';
CREATE TABLE ttl_missing (id UInt64, d DateTime, `n.a` Array(UInt64) DEFAULT [7] TTL d, `n.b` Array(UInt64)) ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, merge_with_ttl_timeout = 86400,
    skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';
SYSTEM STOP TTL MERGES ttl_missing;
INSERT INTO ttl_missing VALUES (1, '2000-01-01 00:00:00', [], []);
SELECT column FROM system.parts_columns WHERE database = currentDatabase() AND table = 'ttl_missing' AND active AND column LIKE 'n.%';
SYSTEM START TTL MERGES ttl_missing;
OPTIMIZE TABLE ttl_missing FINAL; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
ALTER TABLE ttl_missing MATERIALIZE TTL; -- { serverError UNFINISHED }
KILL MUTATION WHERE database = currentDatabase() AND table = 'ttl_missing' SYNC FORMAT Null;
SELECT `n.a`, `n.b` FROM ttl_missing;
-- With this DEFAULT the TTL gives both arrays one element, so a background merge would succeed.
SYSTEM STOP TTL MERGES ttl_missing;
ALTER TABLE ttl_missing MODIFY COLUMN `n.b` DEFAULT [9];
ALTER TABLE ttl_missing MATERIALIZE COLUMN `n.b`; -- { serverError UNFINISHED }
KILL MUTATION WHERE database = currentDatabase() AND table = 'ttl_missing' SYNC FORMAT Null;
SELECT `n.a` FROM ttl_missing;
ALTER TABLE ttl_missing MODIFY COLUMN `n.b` REMOVE DEFAULT;
ALTER TABLE ttl_missing UPDATE `n.b` = [] WHERE 1;
SELECT `n.a`, `n.b` FROM ttl_missing;

SELECT 'an array with a TTL of its own that the mutation only reads';
CREATE TABLE ttl_not_written (id UInt64, k UInt64, d DateTime, z UInt64 TTL toDateTime(k) + INTERVAL 100 YEAR, `n.a` Array(UInt64) TTL d,
    `n.m` Array(UInt64) MATERIALIZED range(k)) ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, merge_with_ttl_timeout = 86400;
SYSTEM STOP TTL MERGES ttl_not_written;
INSERT INTO ttl_not_written VALUES (1, 2, '2000-01-01 00:00:00', 1, [1, 2]), (2, 1, '2100-01-01 00:00:00', 1, [3]);
ALTER TABLE ttl_not_written UPDATE k = k WHERE 1;
SELECT `n.a`, `n.m` FROM ttl_not_written ORDER BY id;
SYSTEM START TTL MERGES ttl_not_written;
OPTIMIZE TABLE ttl_not_written FINAL;
SELECT `n.a`, `n.m` FROM ttl_not_written ORDER BY id;

SELECT 'a key array that no part stores keeps its value';
-- Disable force_primary_key_reverse_order: `ALTER TABLE ... MODIFY ORDER BY` cannot express `DESC`, so it would change the direction of a forced descending key
SET force_primary_key_reverse_order = 0;
CREATE TABLE key_not_stored (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO key_not_stored VALUES (1, 3), (1, 2), (1, 1);
ALTER TABLE key_not_stored ADD COLUMN `n.b` Array(UInt64), MODIFY ORDER BY (id, `n.b`);
ALTER TABLE key_not_stored ADD COLUMN `n.c` Array(UInt64) DEFAULT range(v);
ALTER TABLE key_not_stored MATERIALIZE COLUMN `n.c`; -- { serverError UNFINISHED }
KILL MUTATION WHERE database = currentDatabase() AND table = 'key_not_stored' SYNC FORMAT Null;
SELECT v, `n.b` FROM key_not_stored ORDER BY v;
ALTER TABLE key_not_stored UPDATE `n.c` = [] WHERE 1;
ALTER TABLE key_not_stored MODIFY COLUMN `n.c` Array(UInt64) DEFAULT [7] TTL toDateTime(v) + INTERVAL 1 DAY SETTINGS materialize_ttl_after_modify = 0;
OPTIMIZE TABLE key_not_stored FINAL; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
ALTER TABLE key_not_stored UPDATE v = v WHERE 1; -- { serverError UNFINISHED }
KILL MUTATION WHERE database = currentDatabase() AND table = 'key_not_stored' SYNC FORMAT Null;
SELECT v, `n.b` FROM key_not_stored ORDER BY v;

SELECT 'DELETE writes the arrays that the part does not store';
CREATE TABLE delete_rows (id UInt64, `n.a` Array(UInt64)) ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO delete_rows VALUES (1, [1, 2]), (2, [3]), (3, [4]);
ALTER TABLE delete_rows ADD COLUMN `n.c` Array(UInt64) DEFAULT [];
ALTER TABLE delete_rows DELETE WHERE id = 3; -- { serverError UNFINISHED }
KILL MUTATION WHERE database = currentDatabase() AND table = 'delete_rows' SYNC FORMAT Null;
SELECT `n.a` FROM delete_rows ORDER BY id;
ALTER TABLE delete_rows MODIFY COLUMN `n.c` DEFAULT arrayMap(x -> x * 10, `n.a`);
ALTER TABLE delete_rows DELETE WHERE id = 3;
SELECT `n.a`, `n.c` FROM delete_rows ORDER BY id;

SELECT 'APPLY PATCHES';
CREATE TABLE patches (id UInt64, `n.a` Array(UInt64)) ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO patches VALUES (1, [1, 2]), (2, [3]);
ALTER TABLE patches ADD COLUMN `n.x` Array(UInt64) DEFAULT [];
SYSTEM STOP MERGES patches;
UPDATE patches SET `n.x` = [] WHERE 1 SETTINGS enable_lightweight_update = 1;
SYSTEM START MERGES patches;
ALTER TABLE patches APPLY PATCHES; -- { serverError UNFINISHED }
KILL MUTATION WHERE database = currentDatabase() AND table = 'patches' SYNC FORMAT Null;
SELECT `n.a` FROM patches ORDER BY id SETTINGS apply_patch_parts = 0;

DROP TABLE materialize_wide, materialize_compact, clear_source, clear_source_ttl, recalculate, last_stored, last_stored_dropped,
    last_stored_converted, clear_with_index, last_stored_key, update_new, on_fly, on_fly_renamed, stored_as_string, ttl_merge, ttl_mutation, ttl_all,
    ttl_lone, ttl_cleared, ttl_missing, ttl_not_written, key_not_stored, delete_rows, patches;
