-- A `DEFAULT` expression that reads a subcolumn of an omitted column takes it from the value that the column gets.
-- The column is referred to by its name, which a parameter of a lambda around the reference may have as well:
-- the quoted `p.size0` is the subcolumn of the table, not a subcolumn of the parameter `p`, and it stays so.
-- The results with the column omitted and supplied are the same.

DROP TABLE IF EXISTS t_shadow_lambda_capture;
CREATE TABLE t_shadow_lambda_capture
(
    id UInt8,
    p Array(UInt64) DEFAULT [7],
    d UInt64 DEFAULT arraySum(arrayMap(p -> `p.size0`, [[1, 2, 3]])),
    e UInt64 DEFAULT arraySum(arrayMap(p -> `p.size0` + length(p), [[1, 2, 3]])),
    f UInt64 DEFAULT arraySum(arrayMap(p -> arraySum(arrayMap(q -> q + `p.size0` + length(p), [10])), [[1, 2, 3]])),
    g UInt64 DEFAULT arraySum(arrayMap(p -> arraySum(arrayMap(p -> p + `p.size0`, [10])), [[1, 2, 3]])),
    h UInt64 DEFAULT arraySum(arrayMap((p, q) -> `p.size0` + p.1 + q, [(100, 'a')], [1000]))
)
ENGINE = MergeTree ORDER BY id;

SELECT '-- the column `p` is omitted';
INSERT INTO t_shadow_lambda_capture (id) VALUES (1);
SELECT '-- the column `p` is supplied';
INSERT INTO t_shadow_lambda_capture (id, p) VALUES (2, [7]);

SELECT id, p, d, e, f, g, h FROM t_shadow_lambda_capture ORDER BY id;

DROP TABLE t_shadow_lambda_capture;

-- The column is `p.x`, and a lambda has a parameter with this name. A lambda nested in it has the parameter `p`:
-- the unquoted `p.x` in its body is an element of that tuple, and renaming the outer parameter leaves it so.
-- The quoted `p.x` in `k` is one name, so it is the outer parameter.

DROP TABLE IF EXISTS t_shadow_lambda_capture_nested;
CREATE TABLE t_shadow_lambda_capture_nested
(
    id UInt8,
    `p.x` Array(UInt64) DEFAULT [7],
    d UInt64 DEFAULT arraySum(arrayMap(`p.x` ->
        arraySum(arrayMap(p -> p.x + `p.x.size0`,
            [CAST(tuple(toUInt64(10)), 'Tuple(x UInt64)')])),
        [toUInt64(99)])),
    k UInt64 DEFAULT arraySum(arrayMap(`p.x` ->
        arraySum(arrayMap(p -> p.x + `p.x` + `p.x.size0`,
            [CAST(tuple(toUInt64(10)), 'Tuple(x UInt64)')])),
        [toUInt64(99)]))
)
ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;

INSERT INTO t_shadow_lambda_capture_nested (id) VALUES (1);
INSERT INTO t_shadow_lambda_capture_nested (id, `p.x`) VALUES (2, [7]);

SELECT id, `p.x`, d, k FROM t_shadow_lambda_capture_nested ORDER BY id;

DROP TABLE t_shadow_lambda_capture_nested;

-- The parameter `p` of the nested lambda is the one that is renamed, and the lambda around it has the parameter `p.x`.
-- The unquoted `p.x` in the body is an element of the nested parameter, which binds it before the outer lambda does,
-- so it is renamed along with it. The quoted `p.x` in `k` is the outer parameter.

DROP TABLE IF EXISTS t_shadow_lambda_capture_inner;
CREATE TABLE t_shadow_lambda_capture_inner
(
    id UInt8,
    p Array(UInt64) DEFAULT [7],
    d UInt64 DEFAULT arraySum(arrayMap(`p.x` ->
        arraySum(arrayMap(p -> p.x + `p.size0`,
            [CAST(tuple(toUInt64(10)), 'Tuple(x UInt64)')])),
        [toUInt64(99)])),
    k UInt64 DEFAULT arraySum(arrayMap(`p.x` ->
        arraySum(arrayMap(p -> p.x + `p.x` + `p.size0`,
            [CAST(tuple(toUInt64(10)), 'Tuple(x UInt64)')])),
        [toUInt64(99)])),
    m UInt64 DEFAULT arraySum(arrayMap((p, `p.x`) -> p.1 + `p.x` + `p.size0`, [(toUInt64(10), 'a')], [toUInt64(99)]))
)
ENGINE = MergeTree ORDER BY id;

INSERT INTO t_shadow_lambda_capture_inner (id) VALUES (1);
INSERT INTO t_shadow_lambda_capture_inner (id, p) VALUES (2, [7]);

SELECT id, p, d, k, m FROM t_shadow_lambda_capture_inner ORDER BY id;

DROP TABLE t_shadow_lambda_capture_inner;
