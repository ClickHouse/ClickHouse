DROP TABLE IF EXISTS warden_a;
CREATE TABLE warden_a
(
    `salary` Nullable(String)
)
ENGINE = MergeTree
ORDER BY tuple();

INSERT INTO warden_a
VALUES
    ('1,  2 , 3'),
    ('wrong'),
    (NULL);

ALTER TABLE warden_a
ADD COLUMN IF NOT EXISTS `parsed_salary` Array(Int64);
ALTER TABLE
    warden_a
UPDATE
    `parsed_salary` = multiIf(
        salary IS NULL, CAST('[]', 'Array(Int64)'),
        CAST(
            coalesce(
                arrayCompact(
                    arrayMap(
                        x -> toInt64OrNull(trimBoth(x)),
                        splitByString(',', ifNull(salary, ''))
                    )
                ),
                []
            ),
            'Array(Int64)'
        )
    )
WHERE
    1
SETTINGS mutations_sync = 2; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }

-- `assumeNotNull` converts the value explicitly, so the mutation is accepted.
ALTER TABLE warden_a
UPDATE
    `parsed_salary` = multiIf(
        salary IS NULL, CAST('[]', 'Array(Int64)'),
        CAST(
            assumeNotNull(arrayCompact(
                arrayMap(
                    x -> assumeNotNull(toInt64OrNull(trimBoth(x))),
                    splitByString(',', ifNull(salary, ''))
                )
            )),
            'Array(Int64)'
        )
    )
WHERE
    1
SETTINGS mutations_sync = 2;

SELECT salary, parsed_salary FROM warden_a ORDER BY salary;

DROP TABLE warden_a;

-- A non-`Nullable` column is assigned an expression of a `Nullable` column.
CREATE TABLE t_nullable_cast (id UInt64, v UInt64, n Nullable(UInt64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_nullable_cast VALUES (1, 0, 10), (2, 0, NULL);

ALTER TABLE t_nullable_cast UPDATE v = n + 1 WHERE 1 SETTINGS mutations_sync = 2; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }
ALTER TABLE t_nullable_cast UPDATE v = (n + 1) + (SELECT 1) WHERE 1 SETTINGS mutations_sync = 2; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }
ALTER TABLE t_nullable_cast UPDATE v = ifNull(n, 7) + 1 WHERE 1 SETTINGS mutations_sync = 2;
SELECT id, v FROM t_nullable_cast ORDER BY id;

-- A `Nullable` scalar subquery is a constant: it is not rejected by its type.
ALTER TABLE t_nullable_cast UPDATE v = (SELECT max(n) FROM t_nullable_cast) WHERE 1 SETTINGS mutations_sync = 2;
SELECT id, v FROM t_nullable_cast ORDER BY id;

-- A constant NULL is still rejected while the mutation is validated.
ALTER TABLE t_nullable_cast UPDATE v = NULL WHERE 1 SETTINGS mutations_sync = 2; -- { serverError CANNOT_CONVERT_TYPE }

-- No mutation was left behind by the rejected queries.
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND NOT is_done;

DROP TABLE t_nullable_cast;

-- The conversions of the members of `Variant` and `Dynamic` are prepared only when the data arrives, during execution:
-- execution converts by value, so a mutation without NULL values completes.
CREATE TABLE t_variant_cast (src Variant(Array(Nullable(UInt64)), String), dyn Dynamic, dst Array(UInt64), dst2 Array(UInt64)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_variant_cast (src, dyn) SELECT CAST([1, 2], 'Array(Nullable(UInt64))'), CAST([3, 4], 'Array(Nullable(UInt64))');
ALTER TABLE t_variant_cast UPDATE dst = CAST(src, 'Array(UInt64)'), dst2 = CAST(dyn, 'Array(UInt64)') WHERE 1 SETTINGS mutations_sync = 2;
SELECT dst, dst2 FROM t_variant_cast;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_variant_cast' AND NOT is_done;
DROP TABLE t_variant_cast;

-- A scalar subquery in the predicate of a mutation being validated reads another table applying its pending mutation
-- on the fly: that pending mutation is executed, not validated, so it converts by value and the mutation is accepted.
CREATE TABLE t_cast_source (src Variant(Array(Nullable(UInt64)), String), dst Array(UInt64)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_cast_source (src) SELECT CAST([1, 2], 'Array(Nullable(UInt64))');
SYSTEM STOP MERGES t_cast_source;
ALTER TABLE t_cast_source UPDATE dst = CAST(src, 'Array(UInt64)') WHERE 1 SETTINGS mutations_sync = 0;
CREATE TABLE t_cast_target (x UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_cast_target VALUES (0);
ALTER TABLE t_cast_target UPDATE x = 1 WHERE (SELECT sum(length(dst)) FROM t_cast_source) = 2 SETTINGS apply_mutations_on_fly = 1, mutations_sync = 2;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_cast_target' AND is_done;
SYSTEM START MERGES t_cast_source;
DROP TABLE t_cast_target;
DROP TABLE t_cast_source;
