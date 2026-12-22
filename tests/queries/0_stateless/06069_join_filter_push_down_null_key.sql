-- A WHERE conjunct on a JOIN key is also pushed down to the other table with that table's key in its place, where it
-- also runs on rows that cannot match, such as a NULL key. Every result below is the one with query_plan_filter_push_down = 0.

DROP TABLE IF EXISTS t_lhs;
DROP TABLE IF EXISTS t_rhs;
DROP TABLE IF EXISTS t_lhs1;
DROP TABLE IF EXISTS t_rhs1;
DROP TABLE IF EXISTS t_lhs2;
DROP TABLE IF EXISTS t_rhs2;
DROP TABLE IF EXISTS t_lhs3;
DROP TABLE IF EXISTS t_rhs3;
DROP TABLE IF EXISTS t_lhs4;
DROP TABLE IF EXISTS t_rhs4;
DROP TABLE IF EXISTS t1_138816;
DROP TABLE IF EXISTS t2_138816;

CREATE TABLE t_lhs (k Nullable(UInt64)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_rhs (k Nullable(UInt64)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_lhs VALUES (1), (6), (7);
INSERT INTO t_rhs VALUES (1), (6), (NULL);

SELECT count() FROM t_lhs AS a INNER JOIN t_rhs AS b ON a.k = b.k WHERE CAST(a.k, 'UInt64') > 5;
SELECT count() FROM t_lhs AS a LEFT JOIN t_rhs AS b ON a.k = b.k WHERE CAST(a.k, 'UInt64') > 5;
SELECT count() FROM t_lhs AS a INNER JOIN t_rhs AS b ON a.k <=> b.k WHERE CAST(a.k, 'UInt64') > 5;
SELECT count() FROM t_lhs AS a INNER JOIN t_rhs AS b ON a.k = b.k WHERE accurateCast(toString(a.k), 'UInt64') > 5;

-- A function that cannot throw turns the NULL key into 0, and the division over it would throw.
CREATE TABLE t_lhs1 (k Nullable(UInt64)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_rhs1 (k Nullable(UInt64)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_lhs1 VALUES (1);
INSERT INTO t_rhs1 VALUES (1), (NULL);

SELECT count() FROM t_lhs1 AS a INNER JOIN t_rhs1 AS b ON a.k = b.k WHERE intDiv(1, a.k <=> toNullable(toUInt64(1))) > 0;
-- `if` has a Nullable result type but maps the NULL key to 0.
SELECT count() FROM t_lhs1 AS a INNER JOIN t_rhs1 AS b ON a.k = b.k WHERE intDiv(1, if(a.k > 0, toNullable(1), toNullable(0))) > 0;

-- A NULL inside a Tuple key reaches the CAST as well (with the subcolumn optimization, `a.k.1` is read as `k.1`, not a key).
CREATE TABLE t_lhs2 (k Tuple(Nullable(UInt64))) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_rhs2 (k Tuple(Nullable(UInt64))) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_lhs2 SELECT tuple(toNullable(toUInt64(6)));
INSERT INTO t_rhs2 SELECT tuple(x) FROM (SELECT arrayJoin([6, NULL]::Array(Nullable(UInt64))) AS x);
SELECT count() FROM t_lhs2 AS a INNER JOIN t_rhs2 AS b ON a.k = b.k WHERE CAST(a.k.1, 'UInt64') > 5
    SETTINGS optimize_functions_to_subcolumns = 0;
-- The NULL check of a `Nullable(Tuple)` key of `=` does not look inside the tuple.
CREATE TABLE t_lhs3 (k Nullable(Tuple(Nullable(UInt64)))) ENGINE = Memory;
CREATE TABLE t_rhs3 (k Nullable(Tuple(Nullable(UInt64)))) ENGINE = Memory;
INSERT INTO t_lhs3 VALUES (tuple(6));
INSERT INTO t_rhs3 VALUES (tuple(6)), (tuple(NULL));
SELECT count() FROM t_lhs3 AS a INNER JOIN t_rhs3 AS b ON a.k = b.k WHERE CAST(a.k.1, 'UInt64') > 5
    SETTINGS optimize_functions_to_subcolumns = 0;
SELECT count() FROM t_lhs3 AS a INNER JOIN t_rhs3 AS b ON a.k <=> b.k WHERE CAST(a.k, 'Nullable(Tuple(UInt64))') = tuple(6);
-- A function is executed on the value behind a NULL key too: `rightPad` makes it a lone backslash, an invalid `LIKE` pattern.
CREATE TABLE t_lhs4 (k Nullable(String)) ENGINE = Memory;
CREATE TABLE t_rhs4 (k Nullable(String)) ENGINE = Memory;
INSERT INTO t_lhs4 VALUES ('a');
INSERT INTO t_rhs4 VALUES ('a'), (NULL);
SELECT count() FROM t_lhs4 AS a INNER JOIN t_rhs4 AS b ON a.k <=> b.k WHERE like(a.k, rightPad(a.k, 1, char(92)))
    SETTINGS query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0, short_circuit_function_evaluation_for_nulls_threshold = 1;

-- Over a key of `=`, `IN` is still pushed down to both tables (the copy may be guarded by `k IS NOT NULL`).
SELECT countIf(explain ILIKE '%filter column: %k IN (1, 2, 3)%') FROM (EXPLAIN actions = 1
    SELECT count() FROM t_lhs1 AS a INNER JOIN t_rhs1 AS b ON a.k = b.k WHERE a.k IN (1, 2, 3)
    SETTINGS query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0);
-- A comparison cannot throw, so it is still pushed down to both tables.
SELECT countIf(explain ILIKE '%filter column: k > 5%') FROM (EXPLAIN actions = 1
    SELECT count() FROM t_lhs AS a INNER JOIN t_rhs AS b ON a.k = b.k WHERE a.k > 5
    SETTINGS query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0);
-- Over a key of `=`, the CAST is copied behind a NULL check of the key (06070_join_filter_copy_null_key).
SELECT countIf(explain ILIKE '%filter column: %CAST(k AS UInt64) > 5%') FROM (EXPLAIN actions = 1
    SELECT count() FROM t_lhs AS a INNER JOIN t_rhs AS b ON a.k = b.k WHERE CAST(a.k, 'UInt64') > 5
    SETTINGS query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0, optimize_move_to_prewhere = 0);
-- A NULL key of `<=>` matches the other NULL key, so there is no such check, and the CAST stays on its own table only.
SELECT countIf(explain ILIKE '%filter column: %CAST(k AS UInt64) > 5%') FROM (EXPLAIN actions = 1
    SELECT count() FROM t_lhs AS a INNER JOIN t_rhs AS b ON a.k <=> b.k WHERE CAST(a.k, 'UInt64') > 5
    SETTINGS query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0, optimize_move_to_prewhere = 0);
SELECT countIf(explain ILIKE '%filter column: k > 5%') FROM (EXPLAIN actions = 1
    SELECT count() FROM t_lhs AS a INNER JOIN t_rhs AS b ON a.k <=> b.k WHERE a.k > 5
    SETTINGS query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0);

-- The reproducer from #138816.
CREATE TABLE t1_138816 (c1 Nullable(UUID), c2 Nullable(Date32)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t2_138816 (c1 Nullable(UUID), c2 Nullable(UUID), c4 Nullable(Date32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t1_138816 SELECT toUUID(concat('00000000-0000-0000-0001-', leftPad(toString(number % 20), 12, '0'))), toDate32('2010-01-01') + number FROM numbers(100);
INSERT INTO t2_138816 SELECT toUUID(concat('00000000-0000-0000-0002-', leftPad(toString(number % 30), 12, '0'))), if(number % 3 = 0, NULL, toUUID(concat('00000000-0000-0000-0001-', leftPad(toString(number % 20), 12, '0')))), if(number % 2 = 0, NULL, toDate32('2010-01-01') + number) FROM numbers(100);

SELECT a1, count()
FROM
(
    SELECT CAST(t1.c1, 'UUID') AS a1, t2.c1 AS a2
    FROM t1_138816 AS t1
    LEFT JOIN t2_138816 AS t2 ON (t2.c2 = t1.c1) AND ((t2.c4 IS NULL) OR (t1.c2 <= t2.c4))
)
WHERE a2 IS NOT NULL AND a1 != toUUID('00000000-0000-0000-0000-000000000001')
GROUP BY a1
ORDER BY a1;

DROP TABLE t_lhs;
DROP TABLE t_rhs;
DROP TABLE t_lhs1;
DROP TABLE t_rhs1;
DROP TABLE t_lhs2;
DROP TABLE t_rhs2;
DROP TABLE t_lhs3;
DROP TABLE t_rhs3;
DROP TABLE t_lhs4;
DROP TABLE t_rhs4;
DROP TABLE t1_138816;
DROP TABLE t2_138816;
