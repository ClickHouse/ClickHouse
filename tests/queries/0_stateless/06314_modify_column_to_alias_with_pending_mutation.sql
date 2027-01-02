-- MODIFY COLUMN to ALIAS of another type is refused while any mutation is unfinished.
-- One of the same type is refused while an unfinished mutation reads the column, also through a subcolumn, another ALIAS,
-- a default the part does not store, a MATERIALIZED column or TTL it computes, or a subquery or dictionary, also inside such
-- an expression. A mutation that rewrites the part reads every default the part does not store. A stored column that uses the
-- column is read as stored. A table-qualified name reads the column, a lambda argument or a tuple element with its name does
-- not, also when the tuple is an ALIAS column. The same holds for a new expression of a column that is an ALIAS already.
-- Every `b_*` column below is read in one way by the pending mutations, and no pending mutation reads a `free*` column.

SET mutations_sync = 2;

DROP TABLE IF EXISTS t_pending, t_pending_nested, t_pending_dotted, t_pending_ttl, t_pending_lookup;
DROP VIEW IF EXISTS v_pending_lookup;
DROP DICTIONARY IF EXISTS d_pending_lookup;

CREATE TABLE t_pending
(
    a Int32,
    x Int32,
    y Int32,
    b Int32,
    b_alias Int32, c_alias Int32 ALIAS b_alias,
    b_tuple Tuple(x Int32),
    b_field Int32, c_field Tuple(x Int32) ALIAS CAST(tuple(b_field), 'Tuple(x Int32)'),
    b_lambda Int32,
    b_ttl Int32, d Date, c_ttl Int32 DEFAULT b_ttl TTL d + INTERVAL 1 DAY,
    b_unstored Int32,
    b_filled Int32,
    b_cleared Int32, c_cleared Int32 DEFAULT b_cleared,
    b_materialized Int32, c_materialized Int32 MATERIALIZED b_materialized * 2,
    b_recalculated Int32, c_recalculated Int32 MATERIALIZED x + b_recalculated,
    b_expanded Int32 ALIAS a, c_expanded Int32 MATERIALIZED x + b_expanded,
    b_assigned Int32, b_qualified Int32, t_pending Int32,
    free Int32,
    free_stored Int32, c_stored Int32 DEFAULT free_stored,
    free_kept Int32, c_kept Int32 DEFAULT free_kept,
    free_computed Int32, c_computed Int32 MATERIALIZED free_computed,
    free_lambda Int32, c_lambda Array(Int32) MATERIALIZED arrayMap(free_lambda -> free_lambda + 1, [1, 2]),
    free_field Int32, tup Tuple(free_field Int32), c_tup Tuple(free_field Int32) ALIAS CAST(tuple(a), 'Tuple(free_field Int32)'),
    free_index Int32, INDEX free_index y TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY a;
INSERT INTO t_pending (a, b, b_alias, b_tuple, b_field, b_lambda, b_ttl, d, b_unstored, b_filled, b_cleared, b_materialized, b_recalculated, b_assigned, b_qualified, free, free_stored, free_kept, free_computed, free_lambda, free_field, tup, free_index)
    SELECT number, v, v, tuple(v), v, v, v, '2100-01-01', v, v, v, v, v, v, v, v, v, v, v, v, v, tuple(v), v FROM (SELECT number, if(number = 1, 42, 101) AS v FROM numbers(1, 2));
ALTER TABLE t_pending ADD COLUMN c_unstored Int32 DEFAULT b_unstored, ADD COLUMN c_filled Int32 DEFAULT b_filled;

SYSTEM STOP MERGES t_pending;
ALTER TABLE t_pending CLEAR INDEX free_index SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_pending CLEAR COLUMN c_cleared IN PARTITION tuple() SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_pending MATERIALIZE COLUMN c_materialized, MATERIALIZE COLUMN c_kept, MATERIALIZE COLUMN c_lambda SETTINGS mutations_sync = 0;
ALTER TABLE t_pending UPDATE x = 1, y = t_pending.b_assigned WHERE 1 SETTINGS mutations_sync = 0, alter_update_mode = 'heavy';
ALTER TABLE t_pending DELETE WHERE b = 101 OR c_alias = 101 OR b_tuple.x = 101 OR c_field.x = 101 OR arrayExists(e -> e = b_lambda, [101]) OR t_pending.b_qualified = 101
    OR c_ttl = 101 OR c_unstored = 101 OR c_cleared = 101
    OR c_stored = 101 OR c_computed = 101 OR tup.free_field = 101 OR t_pending.tup.free_field = 101 OR c_tup.free_field = 101 OR arrayExists(free_lambda -> free_lambda = a, [2])
    SETTINGS mutations_sync = 0;

ALTER TABLE t_pending MODIFY COLUMN b Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_pending MODIFY COLUMN b Int32 ALIAS a + 100, MODIFY COLUMN b Int32 FIRST; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_pending MODIFY COLUMN b_alias Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_pending MODIFY COLUMN b_tuple Tuple(x Int32) ALIAS CAST(tuple(a + 100), 'Tuple(x Int32)'); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_pending MODIFY COLUMN b_field Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_pending MODIFY COLUMN b_lambda Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_pending MODIFY COLUMN b_qualified Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_pending MODIFY COLUMN b_assigned Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_pending MODIFY COLUMN b_ttl Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_pending MODIFY COLUMN b_unstored Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
-- The condition of the DELETE does not read `c_filled`, but the DELETE writes it.
ALTER TABLE t_pending MODIFY COLUMN b_filled Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_pending MODIFY COLUMN b_cleared Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_pending MODIFY COLUMN b_materialized Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_pending MODIFY COLUMN b_recalculated Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_pending MODIFY COLUMN b_expanded Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_pending MODIFY COLUMN free Int64 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_pending
    MODIFY COLUMN free Int32 ALIAS a + 100, MODIFY COLUMN free_stored Int32 ALIAS a + 100, MODIFY COLUMN free_kept Int32 ALIAS a + 100,
    MODIFY COLUMN free_computed Int32 ALIAS a + 100, MODIFY COLUMN free_lambda Int32 ALIAS a + 100, MODIFY COLUMN free_field Int32 ALIAS a + 100, MODIFY COLUMN free_index Int32 ALIAS a + 100;

SYSTEM START MERGES t_pending;
-- Waits for the pending mutations as well.
ALTER TABLE t_pending DELETE WHERE a = -1;
SELECT a, x, y, b, c_alias, b_tuple.x, c_field.x, c_ttl, c_unstored, c_filled, c_cleared, c_materialized, c_recalculated, c_expanded FROM t_pending;
SELECT a, free, free_stored, c_stored, free_kept, c_kept, free_computed, c_computed, free_lambda, c_lambda, free_field, tup.free_field, c_tup.free_field, free_index FROM t_pending;
ALTER TABLE t_pending MODIFY COLUMN b Int64 ALIAS a + 100;
SELECT a, b, toTypeName(b) FROM t_pending;

-- `n` has its own table: its mutation can fail when another column is cleared by an unfinished mutation as well.
CREATE TABLE t_pending_nested (a Int32, b Int32, `n.x` Array(Int32) DEFAULT [b], `n.y` Array(Int32) DEFAULT [0]) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_pending_nested (a, b) VALUES (1, 42), (2, 101);
SYSTEM STOP MERGES t_pending_nested;
ALTER TABLE t_pending_nested CLEAR COLUMN n IN PARTITION tuple() SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_pending_nested DELETE WHERE `n.x`[1] = 101 SETTINGS mutations_sync = 0;
ALTER TABLE t_pending_nested MODIFY COLUMN b Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_pending_nested;
ALTER TABLE t_pending_nested DELETE WHERE a = -1;
SELECT a, b, `n.x` FROM t_pending_nested;

-- `b.x` is a subcolumn of `b` only when no column has that name.
CREATE TABLE t_pending_dotted (a Int32, free Int32, `free.x` Int32, free2 Int32, `free2.x` Tuple(y Int32), `n.b` Int32)
ENGINE = MergeTree ORDER BY a SETTINGS share_nested_offsets = 0;
INSERT INTO t_pending_dotted VALUES (1, 42, 101, 42, tuple(42), 42), (2, 101, 42, 101, tuple(42), 42), (3, 42, 42, 42, tuple(101), 42), (4, 42, 42, 42, tuple(42), 101);
SYSTEM STOP MERGES t_pending_dotted;
ALTER TABLE t_pending_dotted DELETE WHERE `free.x` = 101 OR `free2.x`.y = 101 OR `n.b` = 101 SETTINGS mutations_sync = 0;
ALTER TABLE t_pending_dotted MODIFY COLUMN `n.b` Int32 ALIAS a + 100, ADD COLUMN n Int32; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_pending_dotted MODIFY COLUMN free Int32 ALIAS a + 100, MODIFY COLUMN free2 Int32 ALIAS a + 100;
SYSTEM START MERGES t_pending_dotted;
ALTER TABLE t_pending_dotted DELETE WHERE a = -1;
ALTER TABLE t_pending_dotted MODIFY COLUMN `n.b` Int64 ALIAS a + 100, ADD COLUMN n Int32;
SELECT a, free, `free.x`, free2, `free2.x`.y, `n.b`, toTypeName(`n.b`), n FROM t_pending_dotted;

-- Merges are stopped first, so that no merge applies the expired TTLs.
CREATE TABLE t_pending_ttl
(
    a Int32,
    d Date,
    x Int32,
    free Int32, c_free Int32 DEFAULT free TTL d + INTERVAL 1 DAY,
    b_table Date,
    b_column Int32, c_column Int32 DEFAULT b_column TTL d + INTERVAL 1 DAY,
    b_recalculated Int32, y Int32 DEFAULT 7 TTL d + INTERVAL 1 DAY, c_recalculated Int32 MATERIALIZED y + b_recalculated
)
ENGINE = MergeTree ORDER BY a;
SYSTEM STOP MERGES t_pending_ttl;
INSERT INTO t_pending_ttl (a, d, free, c_free, b_table, b_column, c_column, b_recalculated, y)
    VALUES (1, '2000-01-01', 42, 5, '2100-01-01', 42, 5, 42, 5), (2, '2000-01-01', 42, 5, '2000-01-01', 42, 5, 42, 5);
ALTER TABLE t_pending_ttl ADD COLUMN c_table Date DEFAULT b_table;
ALTER TABLE t_pending_ttl MODIFY TTL c_table + INTERVAL 1 DAY SETTINGS materialize_ttl_after_modify = 0;
-- An UPDATE executes the TTLs when a TTL uses the updated column.
ALTER TABLE t_pending_ttl UPDATE x = 1 WHERE 1 SETTINGS mutations_sync = 0, alter_update_mode = 'heavy';
ALTER TABLE t_pending_ttl MODIFY COLUMN free Int32 ALIAS a + 100;
ALTER TABLE t_pending_ttl UPDATE d = '2000-01-02' WHERE 1 SETTINGS mutations_sync = 0, alter_update_mode = 'heavy';
ALTER TABLE t_pending_ttl MODIFY COLUMN b_column Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
KILL MUTATION WHERE database = currentDatabase() AND table = 't_pending_ttl' AND command LIKE '%2000-01-02%' FORMAT Null;
ALTER TABLE t_pending_ttl MATERIALIZE TTL SETTINGS mutations_sync = 0;
ALTER TABLE t_pending_ttl MODIFY COLUMN b_table Date ALIAS toDate('2100-01-01'); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_pending_ttl MODIFY COLUMN b_column Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_pending_ttl MODIFY COLUMN b_recalculated Int32 ALIAS a + 100; -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_pending_ttl;
ALTER TABLE t_pending_ttl DELETE WHERE a = -1;
SELECT a, d, x, free, c_free, c_table, c_column, y, c_recalculated FROM t_pending_ttl;

-- A pending mutation with a subquery or a dictionary may read any column, so there is one at a time.
CREATE DICTIONARY d_pending_lookup (a UInt64, hit UInt8) PRIMARY KEY a
SOURCE(CLICKHOUSE(QUERY 'SELECT toUInt64(2) AS a, toUInt8(1) AS hit')) LAYOUT(FLAT()) LIFETIME(0);
CREATE TABLE t_pending_lookup (a UInt64, b Int32, x UInt8, y UInt8, z UInt8) ENGINE = MergeTree ORDER BY a;
ALTER TABLE t_pending_lookup
    ADD COLUMN c UInt8 ALIAS dictHas({CLICKHOUSE_DATABASE:String} || '.d_pending_lookup', a),
    ADD COLUMN c_direct UInt8 MATERIALIZED dictHas({CLICKHOUSE_DATABASE:String} || '.d_pending_lookup', a) + y * 0,
    ADD COLUMN c_alias UInt8 MATERIALIZED c + z;
CREATE VIEW v_pending_lookup AS SELECT a FROM t_pending_lookup WHERE b = 101;
INSERT INTO t_pending_lookup VALUES (1, 42, 0, 0, 0), (2, 101, 0, 0, 0);
SYSTEM STOP MERGES t_pending_lookup;

ALTER TABLE t_pending_lookup UPDATE x = 1 WHERE a IN v_pending_lookup SETTINGS mutations_sync = 0, alter_update_mode = 'heavy';
ALTER TABLE t_pending_lookup MODIFY COLUMN b Int32 ALIAS toInt32(a) + 100; -- { serverError BAD_ARGUMENTS }
KILL MUTATION WHERE database = currentDatabase() AND table = 't_pending_lookup' FORMAT Null;

ALTER TABLE t_pending_lookup DELETE WHERE a IN (SELECT a FROM v_pending_lookup) SETTINGS mutations_sync = 0;
ALTER TABLE t_pending_lookup MODIFY COLUMN b Int32 ALIAS toInt32(a) + 100; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_pending_lookup MODIFY COLUMN IF EXISTS missing Int32 ALIAS a + 100;
KILL MUTATION WHERE database = currentDatabase() AND table = 't_pending_lookup' FORMAT Null;

ALTER TABLE t_pending_lookup DELETE WHERE arrayExists(b -> a IN (SELECT a FROM t_pending_lookup WHERE b = 101), [0]) SETTINGS mutations_sync = 0;
ALTER TABLE t_pending_lookup MODIFY COLUMN b Int32 ALIAS toInt32(a) + 100; -- { serverError BAD_ARGUMENTS }
KILL MUTATION WHERE database = currentDatabase() AND table = 't_pending_lookup' FORMAT Null;

ALTER TABLE t_pending_lookup DELETE WHERE c = 1 SETTINGS mutations_sync = 0;
ALTER TABLE t_pending_lookup MODIFY COLUMN b Int32 ALIAS toInt32(a) + 100; -- { serverError BAD_ARGUMENTS }
KILL MUTATION WHERE database = currentDatabase() AND table = 't_pending_lookup' FORMAT Null;

ALTER TABLE t_pending_lookup MATERIALIZE COLUMN c_direct SETTINGS mutations_sync = 0;
ALTER TABLE t_pending_lookup MODIFY COLUMN b Int32 ALIAS toInt32(a) + 100; -- { serverError BAD_ARGUMENTS }
KILL MUTATION WHERE database = currentDatabase() AND table = 't_pending_lookup' FORMAT Null;

ALTER TABLE t_pending_lookup UPDATE y = 1 WHERE 1 SETTINGS mutations_sync = 0, alter_update_mode = 'heavy';
ALTER TABLE t_pending_lookup MODIFY COLUMN b Int32 ALIAS toInt32(a) + 100; -- { serverError BAD_ARGUMENTS }
KILL MUTATION WHERE database = currentDatabase() AND table = 't_pending_lookup' FORMAT Null;

ALTER TABLE t_pending_lookup UPDATE z = 1 WHERE 1 SETTINGS mutations_sync = 0, alter_update_mode = 'heavy';
ALTER TABLE t_pending_lookup MODIFY COLUMN b Int32 ALIAS toInt32(a) + 100; -- { serverError BAD_ARGUMENTS }
SYSTEM START MERGES t_pending_lookup;
ALTER TABLE t_pending_lookup DELETE WHERE a = 0;
SELECT a, b, x, y, z, c, c_direct, c_alias FROM t_pending_lookup ORDER BY a;
-- The lambda argument `c` is not the column `c`, which reads the dictionary.
SYSTEM STOP MERGES t_pending_lookup;
ALTER TABLE t_pending_lookup DELETE WHERE arrayExists(c -> c = 1, [0]) SETTINGS mutations_sync = 0;
ALTER TABLE t_pending_lookup MODIFY COLUMN b Int32 ALIAS toInt32(a) + 100;
SELECT a, b FROM t_pending_lookup ORDER BY a;

DROP VIEW v_pending_lookup;
DROP TABLE t_pending, t_pending_nested, t_pending_dotted, t_pending_ttl, t_pending_lookup;
DROP DICTIONARY d_pending_lookup;
