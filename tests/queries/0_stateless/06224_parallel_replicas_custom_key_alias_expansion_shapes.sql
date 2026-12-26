-- `parallel_replicas_custom_key` is "an arbitrary integer expression" over the columns of the table
-- (`src/Core/Settings.cpp`, `DECLARE(String, parallel_replicas_custom_key, ...)`), so the `ALIAS` columns it
-- references are replaced with their expressions before the key is used. These are the shapes that stop or
-- redirect that walk: a chain of `ALIAS` columns that cannot terminate, an `ALIAS` column on the left-hand
-- side of `IN` whose right-hand side names a table, `in` and `lambda` written with a number of arguments
-- that makes them neither the `IN` operator nor a lambda, and a nested lambda whose argument has the name
-- of the argument of the enclosing one. A key that does not resolve to an integer expression of the table
-- is rejected; one that does splits the rows between the replicas.

DROP TABLE IF EXISTS custom_key_expansion_shapes;

CREATE TABLE custom_key_expansion_shapes
(
    x UInt64,
    arrs Array(Array(UInt64)),
    al UInt64 ALIAS x * 3,
    a Tuple(v UInt64) ALIAS tuple(b),
    b UInt64 ALIAS a.v
)
ENGINE = MergeTree ORDER BY x;
INSERT INTO custom_key_expansion_shapes SELECT number, [[number], [1, 2]] FROM numbers(4);

-- The custom key filter is applied locally through `parallel_replicas_count` and `parallel_replica_offset`,
-- so the randomized reading from parallel replicas of the test runner must not interfere.
SET automatic_parallel_replicas_mode = 0;
SET cluster_for_parallel_replicas = '';
SET parallel_replicas_for_non_replicated_merge_tree = 0;
SET allow_experimental_parallel_reading_from_replicas = 1;
SET max_parallel_replicas = 2;
SET parallel_replicas_count = 2;
SET parallel_replica_offset = 0;

-- `a` and `b` are `ALIAS` columns that reference each other, so expanding either one cannot terminate.
SELECT count() FROM custom_key_expansion_shapes
SETTINGS parallel_replicas_custom_key = 'b', parallel_replicas_mode = 'custom_key_sampling'; -- { serverError BAD_ARGUMENTS }

-- A table on the right-hand side of `IN` is rejected, and the `ALIAS` column on the left-hand side is
-- expanded before that: the key is read as `(x * 3) IN system.one`, not as a comparison with a column.
SELECT count() FROM custom_key_expansion_shapes
SETTINGS parallel_replicas_custom_key = 'al IN system.one', parallel_replicas_mode = 'custom_key_sampling'; -- { serverError BAD_ARGUMENTS }

-- `in` with three arguments is not the `IN` operator, so nothing is kept unexpanded for it, and the key is
-- rejected by the analyzer instead.
SELECT count() FROM custom_key_expansion_shapes
SETTINGS parallel_replicas_custom_key = 'in(x, 1, 2)', parallel_replicas_mode = 'custom_key_sampling'; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

-- `lambda` with three arguments is not a lambda either, so `x` in it is an ordinary column reference.
SELECT count() FROM custom_key_expansion_shapes
SETTINGS parallel_replicas_custom_key = 'lambda(tuple(x), x, 1)', parallel_replicas_mode = 'custom_key_sampling'; -- { serverError UNKNOWN_FUNCTION }

-- A nested lambda whose argument has the name of the argument of the enclosing one, spelled with the name
-- of the `ALIAS` column `b` whose chain cannot terminate. `b` is a lambda argument in both lambdas, so it
-- is never taken for the `ALIAS` column: leaving the inner lambda must not end the binding of the enclosing
-- one, because the array argument of the inner `arrayMap` is the `b` of the outer lambda and is read after
-- it. If that binding were lost, that `b` would be expanded as the `ALIAS` column, and the two queries
-- below would be rejected with the `BAD_ARGUMENTS` of the first query instead of returning rows. The key
-- here is `arrs[1][1] + 1 + 2`, that is `x + 3`, and each of the two replicas reads the rows whose key has
-- its own remainder modulo 2.
SELECT arraySort(groupArray(x)) FROM custom_key_expansion_shapes
SETTINGS parallel_replicas_custom_key = 'arraySum(arrayMap(b -> arraySum(arrayMap(b -> b, b)), arrs))', parallel_replicas_mode = 'custom_key_sampling';

SELECT arraySort(groupArray(x)) FROM custom_key_expansion_shapes
SETTINGS parallel_replicas_custom_key = 'arraySum(arrayMap(b -> arraySum(arrayMap(b -> b, b)), arrs))', parallel_replicas_mode = 'custom_key_sampling', parallel_replica_offset = 1;

-- The same spelling with no enclosing lambda to bind it: `b` is the `ALIAS` column and is expanded. This is
-- the rejection the two queries above would produce if the inner lambda ended the binding of the enclosing
-- one.
SELECT count() FROM custom_key_expansion_shapes
SETTINGS parallel_replicas_custom_key = 'arraySum(arrayMap(w -> w, b))', parallel_replicas_mode = 'custom_key_sampling'; -- { serverError BAD_ARGUMENTS }

DROP TABLE custom_key_expansion_shapes;
