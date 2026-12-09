-- A Buffer may have columns its destination lacks. A row must read the same while it is in the
-- Buffer and after it is flushed into the destination, where those columns are filled on read.

SET send_logs_level = 'error';

DROP TABLE IF EXISTS buf_s;
DROP TABLE IF EXISTS dst_s;
DROP TABLE IF EXISTS buf_m;
DROP TABLE IF EXISTS dst_m;
DROP TABLE IF EXISTS buf_w;
DROP TABLE IF EXISTS dst_w;
DROP TABLE IF EXISTS buf_l;
DROP TABLE IF EXISTS buf_o;
DROP TABLE IF EXISTS dst_l;
DROP TABLE IF EXISTS buf_n;
DROP TABLE IF EXISTS dst_n;
DROP TABLE IF EXISTS buf_t;
DROP TABLE IF EXISTS dst_t;
DROP TABLE IF EXISTS buf_a;
DROP TABLE IF EXISTS dst_a;
DROP TABLE IF EXISTS buf_c;
DROP TABLE IF EXISTS dst_c;
DROP TABLE IF EXISTS buf_p;
DROP TABLE IF EXISTS dst_p;
DROP TABLE IF EXISTS buf_q;
DROP TABLE IF EXISTS dst_q;
DROP TABLE IF EXISTS buf_r;
DROP TABLE IF EXISTS dst_r;
DROP TABLE IF EXISTS buf_e;
DROP TABLE IF EXISTS buf_f;
DROP TABLE IF EXISTS dst_e;

CREATE TABLE dst_s (k UInt32, arr Array(UInt8), `n.a` Array(UInt8)) ENGINE = MergeTree ORDER BY k;
CREATE TABLE buf_s
(
    k UInt32,
    arr Array(UInt8),
    `n.a` Array(UInt8),
    x UInt64 DEFAULT length(arr),
    y UInt64 DEFAULT x + 10,
    m UInt64 MATERIALIZED length(arr),
    z UInt64 DEFAULT arr.size0,
    c UInt8 DEFAULT 0,
    a2 Array(UInt8) DEFAULT [7, 8],
    t Tuple(p UInt8, q UInt8) DEFAULT (5, 6),
    nl Nullable(UInt8),
    `n.b` Array(UInt8),
    w UInt64 DEFAULT length(n.b),
    la UInt64 DEFAULT arraySum(arrayMap((a -> a + 1) AS arr, [1])) + length(arr)
)
ENGINE = Buffer(currentDatabase(), dst_s, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
INSERT INTO buf_s (k, arr, `n.a`) VALUES (1, [1, 2, 3], [4, 5]), (2, [2], [6]);

CREATE TABLE dst_m (k UInt32, arr String) ENGINE = MergeTree ORDER BY k;
CREATE TABLE buf_m (k UInt32, arr Array(UInt8), x UInt64 DEFAULT length(arr), z UInt64 DEFAULT arr.size0)
ENGINE = Buffer(currentDatabase(), dst_m, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
INSERT INTO buf_m (k, arr) VALUES (1, [1, 2, 3]);

CREATE TABLE dst_w (k UInt32, s LowCardinality(String), j JSON, `j.c` UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE buf_w (k UInt32, s String, j JSON, l UInt64 DEFAULT length(s), x UInt64 DEFAULT j.a.b::UInt64, y UInt64 DEFAULT j.c::UInt64, j2 JSON DEFAULT '{"c": 7}')
ENGINE = Buffer(currentDatabase(), dst_w, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
INSERT INTO buf_w (k, s, j) VALUES (1, 'abcd', '{"a": {"b": 42}, "c": 9}');

CREATE TABLE dst_n (k UInt32, `n.a` String, `p.a` Array(UInt8)) ENGINE = MergeTree ORDER BY k;
CREATE TABLE buf_n (k UInt32, `n.a` Array(UInt8), `n.b` Array(UInt8), `p.a` String, `p.b` Array(UInt8), g UInt64 DEFAULT length(n))
ENGINE = Buffer(currentDatabase(), dst_n, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
INSERT INTO buf_n (k, `n.a`, `p.a`) VALUES (1, [4, 5], '[4,5]');

CREATE TABLE dst_t (k UInt32, t Tuple(a UInt8, b UInt8)) ENGINE = StripeLog;
CREATE TABLE buf_t (k UInt32, t Tuple(a UInt8, b UInt8), x UInt8 DEFAULT t.a, y UInt8 DEFAULT tupleElement(tuple(t.a + 1) AS t, 1))
ENGINE = Buffer(currentDatabase(), dst_t, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
INSERT INTO buf_t (k, t) VALUES (1, (7, 8));

CREATE TABLE dst_a (k String, a UInt8) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE buf_a
(
    k String,
    a UInt8 ALIAS 9,
    x UInt8 DEFAULT a,
    `__buffer_row_count.m` Array(UInt8),
    g UInt64 DEFAULT length(__buffer_row_count),
    y UInt64 DEFAULT (7 AS __buffer_row_count_0) + __buffer_row_count_0
)
ENGINE = Buffer(currentDatabase(), dst_a, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
INSERT INTO buf_a (k) VALUES ('row');

CREATE TABLE dst_p (k String, `n.a` Array(UInt8)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE buf_p
(
    k String,
    b Array(UInt8),
    e UInt64 DEFAULT b.size0 + 5,
    t Tuple(p UInt8) EPHEMERAL tuple(7),
    f UInt8 DEFAULT t.p,
    `n.a` Array(UInt8),
    `n.b` Array(UInt8),
    u Tuple(p UInt64) DEFAULT tuple(length(`n.b`)),
    h UInt64 DEFAULT u.p,
    `q.a` Array(UInt8) DEFAULT `n.a`,
    r UInt64 DEFAULT length(q),
    v Tuple(p UInt64) DEFAULT tuple(length(q))
)
ENGINE = Buffer(currentDatabase(), dst_p, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
INSERT INTO buf_p (k, b, t, `n.a`, `q.a`) VALUES ('row', [], tuple(7), [4, 5], [4, 5]);

SELECT 'before flush';

-- { echoOn }
SELECT count() FROM buf_s;
SELECT k, x, y FROM buf_s ORDER BY k;
SELECT x FROM buf_s ORDER BY x;
SELECT k, m FROM buf_s ORDER BY k;
SELECT k, z FROM buf_s ORDER BY k;
SELECT k, c FROM buf_s ORDER BY k;
SELECT k, w FROM buf_s ORDER BY k;
SELECT k, la FROM buf_s ORDER BY k;
SELECT k, length(a2), t.p, nl.null FROM buf_s ORDER BY k SETTINGS optimize_functions_to_subcolumns = 1;
SELECT k, length(a2), t.p, nl.null FROM buf_s ORDER BY k SETTINGS optimize_functions_to_subcolumns = 0;
SELECT k, n.b FROM buf_s ORDER BY k;
SELECT k, x FROM buf_s PREWHERE has(arr, 2) ORDER BY k;
SELECT k, n.b FROM buf_s PREWHERE has(n.a, 4) ORDER BY k;
SELECT k FROM buf_s WHERE x = 3 ORDER BY k;
CREATE ROW POLICY p_05337 ON buf_s USING has(arr, 3) TO ALL;
SELECT k, x FROM buf_s ORDER BY k;
DROP ROW POLICY p_05337 ON buf_s;
SELECT k, arr, x, z FROM buf_m ORDER BY k;
SELECT k, x FROM buf_m ORDER BY k;
SELECT x FROM buf_m ORDER BY x;
SELECT count() FROM buf_m;
SELECT k, l, x, y, j2.c FROM buf_w ORDER BY k;
SELECT k, n.b, p.b FROM buf_n ORDER BY k;
SELECT k, n.a, n.b, p.a, p.b FROM buf_n ORDER BY k;
SELECT k, g FROM buf_n ORDER BY k;
SELECT g FROM buf_n;
SELECT x FROM buf_t;
SELECT k, t, x FROM buf_t ORDER BY k;
SELECT k, y FROM buf_t ORDER BY k;
SELECT x FROM buf_a;
SELECT k, x FROM buf_a;
SELECT g FROM buf_a;
SELECT y FROM buf_a SETTINGS prefer_column_name_to_alias = 1;
SELECT e FROM buf_p;
SELECT f FROM buf_p;
SELECT k, e, f FROM buf_p;
SELECT h FROM buf_p;
SELECT k, h, u.p FROM buf_p;
SELECT r FROM buf_p;
SELECT v.p FROM buf_p;
SELECT k, r, v.p FROM buf_p;
-- { echoOff }

OPTIMIZE TABLE buf_s;
OPTIMIZE TABLE buf_m;
OPTIMIZE TABLE buf_w;
OPTIMIZE TABLE buf_n;
OPTIMIZE TABLE buf_t;
OPTIMIZE TABLE buf_a;
OPTIMIZE TABLE buf_p;
SELECT 'after flush', (SELECT count() FROM dst_s), (SELECT count() FROM dst_m), (SELECT count() FROM dst_w),
    (SELECT count() FROM dst_n), (SELECT count() FROM dst_t), (SELECT count() FROM dst_a), (SELECT count() FROM dst_p);

-- { echoOn }
SELECT count() FROM buf_s;
SELECT k, x, y FROM buf_s ORDER BY k;
SELECT x FROM buf_s ORDER BY x;
SELECT k, m FROM buf_s ORDER BY k;
SELECT k, z FROM buf_s ORDER BY k;
SELECT k, c FROM buf_s ORDER BY k;
SELECT k, w FROM buf_s ORDER BY k;
SELECT k, la FROM buf_s ORDER BY k;
SELECT k, length(a2), t.p, nl.null FROM buf_s ORDER BY k SETTINGS optimize_functions_to_subcolumns = 1;
SELECT k, length(a2), t.p, nl.null FROM buf_s ORDER BY k SETTINGS optimize_functions_to_subcolumns = 0;
SELECT k, n.b FROM buf_s ORDER BY k;
SELECT k, x FROM buf_s PREWHERE has(arr, 2) ORDER BY k;
SELECT k, n.b FROM buf_s PREWHERE has(n.a, 4) ORDER BY k;
SELECT k FROM buf_s WHERE x = 3 ORDER BY k;
CREATE ROW POLICY p_05337 ON buf_s USING has(arr, 3) TO ALL;
SELECT k, x FROM buf_s ORDER BY k;
DROP ROW POLICY p_05337 ON buf_s;
SELECT k, arr, x, z FROM buf_m ORDER BY k;
SELECT k, x FROM buf_m ORDER BY k;
SELECT x FROM buf_m ORDER BY x;
SELECT count() FROM buf_m;
SELECT k, l, x, y, j2.c FROM buf_w ORDER BY k;
SELECT k, n.b, p.b FROM buf_n ORDER BY k;
SELECT k, n.a, n.b, p.a, p.b FROM buf_n ORDER BY k;
SELECT k, g FROM buf_n ORDER BY k;
SELECT g FROM buf_n;
SELECT x FROM buf_t;
SELECT k, t, x FROM buf_t ORDER BY k;
SELECT k, y FROM buf_t ORDER BY k;
SELECT x FROM buf_a;
SELECT k, x FROM buf_a;
SELECT g FROM buf_a;
SELECT y FROM buf_a SETTINGS prefer_column_name_to_alias = 1;
SELECT e FROM buf_p;
SELECT f FROM buf_p;
SELECT k, e, f FROM buf_p;
SELECT h FROM buf_p;
SELECT k, h, u.p FROM buf_p;
SELECT r FROM buf_p;
SELECT v.p FROM buf_p;
SELECT k, r, v.p FROM buf_p;
-- { echoOff }

-- The lambda parameters `arr` and `t`, the aliases `arr` and `t`, and the field `t.a` of either `t` are not columns the
-- defaults read. Without the plan optimizations, which would prune them, reading and converting the columns `arr` and `t.a` fails.
CREATE TABLE dst_l (k UInt32, arr String, t Tuple(a String)) ENGINE = MergeTree ORDER BY k;
INSERT INTO dst_l VALUES (1, 'not an array', tuple('not an array'));
CREATE TABLE buf_l
(
    k UInt32,
    arr Array(UInt8),
    l UInt64 DEFAULT arraySum(arrayMap(arr -> arr + 1, [1, 2])),
    t Tuple(a Array(UInt8)),
    f UInt64 DEFAULT arraySum(arrayMap(t -> t.a + 1, CAST([tuple(1), tuple(2)], 'Array(Tuple(a UInt8))'))),
    e UInt64 DEFAULT length(t.a) + length((CAST(tuple([1, 2]), 'Tuple(a Array(UInt8))') AS t).a),
    g UInt64 DEFAULT length(arr) + length([1, 2, 3] AS arr),
    h UInt64 DEFAULT arraySum(arrayMap(v -> length(arr) + length([1, 2] AS arr), [1]))
)
ENGINE = Buffer(currentDatabase(), dst_l, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
SELECT k, l FROM buf_l SETTINGS query_plan_enable_optimizations = 0;
SELECT k, f FROM buf_l SETTINGS query_plan_enable_optimizations = 0;
SELECT k, e, g FROM buf_l SETTINGS query_plan_enable_optimizations = 0;
-- With `prefer_column_name_to_alias = 1` the alias `arr` in the lambda body still comes before the column `arr`.
SELECT k, h FROM buf_l SETTINGS prefer_column_name_to_alias = 1, query_plan_enable_optimizations = 0;
-- The alias `arr` of the lambda's result is in another scope than the alias `arr` in its body.
CREATE TABLE buf_o (k UInt32, arr Array(UInt8), i UInt64 DEFAULT arraySum(arrayMap(v -> length(arr) + length([1, 2] AS arr), [1]) AS arr))
ENGINE = Buffer(currentDatabase(), dst_l, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
SELECT k, i FROM buf_o SETTINGS query_plan_enable_optimizations = 0;

-- With `analyzer_compatibility_allow_compound_identifiers_in_unflatten_nested = 0` the `Nested` group `n` has no member
-- `deep.a`, so the default does not read the column `n.deep.a`, which fails to convert.
CREATE TABLE dst_c (k UInt32, `n.a` Array(UInt8), `n.deep.a` String) ENGINE = MergeTree ORDER BY k;
INSERT INTO dst_c VALUES (1, [1, 2], 'not an array');
CREATE TABLE buf_c (k UInt32, `n.a` Array(UInt8), `n.deep.a` Array(UInt8), x UInt64 DEFAULT length(n))
ENGINE = Buffer(currentDatabase(), dst_c, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
SELECT k, x FROM buf_c
SETTINGS analyzer_compatibility_allow_compound_identifiers_in_unflatten_nested = 0, query_plan_enable_optimizations = 0;

-- With `prefer_column_name_to_alias = 1` the default reads the column `a`, not the alias `a`.
CREATE TABLE dst_q (k UInt32, a UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO dst_q VALUES (1, 5);
CREATE TABLE buf_q (k UInt32, a UInt64, x UInt64 DEFAULT a + (1 AS a))
ENGINE = Buffer(currentDatabase(), dst_q, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
SELECT k, a + (1 AS a) FROM dst_q SETTINGS prefer_column_name_to_alias = 1;
SELECT k, x FROM buf_q SETTINGS prefer_column_name_to_alias = 1;
SELECT k, x FROM buf_q;

-- The aliases `n` and `t` are tuples without a field `a`, so `n.a` and `t.a` are the columns the defaults read.
CREATE TABLE dst_r (k UInt32, `n.a` String, `t.a` String) ENGINE = MergeTree ORDER BY k;
INSERT INTO dst_r VALUES (1, '[4, 5, 6]', 'abc');
CREATE TABLE buf_r
(
    k UInt32,
    `n.a` Array(UInt8),
    `t.a` String,
    x UInt64 DEFAULT length(n.a) + tupleElement(tuple(1) AS n, 1),
    y UInt64 DEFAULT length(t.a) + tupleElement(tuple(1) AS t, 1)
)
ENGINE = Buffer(currentDatabase(), dst_r, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
INSERT INTO buf_r (k, `n.a`, `t.a`) VALUES (2, [4, 5], 'de');
SELECT k, x, y FROM buf_r ORDER BY k;

-- A default may use an alias that another default declares: like an insert, the fill computes them together.
CREATE TABLE dst_e (k UInt32, s String) ENGINE = MergeTree ORDER BY k;
INSERT INTO dst_e VALUES (1, '3');
CREATE TABLE buf_e (k UInt32, s UInt8, x UInt64 DEFAULT k + (s * 2 AS a), y UInt64 DEFAULT a + 1)
ENGINE = Buffer(currentDatabase(), dst_e, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
INSERT INTO buf_e (k, s) VALUES (2, 4);
SELECT k, x, y FROM buf_e ORDER BY k;
SELECT k, y FROM buf_e ORDER BY k;

-- A column named like the alias does not hide it, unless `prefer_column_name_to_alias = 1`.
CREATE TABLE buf_f (k UInt32, s UInt8, a UInt64, x UInt64 DEFAULT k + (s * 2 AS a), y UInt64 DEFAULT a + 1)
ENGINE = Buffer(currentDatabase(), dst_e, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
SELECT k, y FROM buf_f;
SELECT k, y FROM buf_f SETTINGS prefer_column_name_to_alias = 1;

DROP TABLE buf_s;
DROP TABLE dst_s;
DROP TABLE buf_m;
DROP TABLE dst_m;
DROP TABLE buf_w;
DROP TABLE dst_w;
DROP TABLE buf_l;
DROP TABLE buf_o;
DROP TABLE dst_l;
DROP TABLE buf_n;
DROP TABLE dst_n;
DROP TABLE buf_t;
DROP TABLE dst_t;
DROP TABLE buf_a;
DROP TABLE dst_a;
DROP TABLE buf_c;
DROP TABLE dst_c;
DROP TABLE buf_p;
DROP TABLE dst_p;
DROP TABLE buf_q;
DROP TABLE dst_q;
DROP TABLE buf_r;
DROP TABLE dst_r;
DROP TABLE buf_e;
DROP TABLE buf_f;
DROP TABLE dst_e;
