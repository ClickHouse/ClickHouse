-- Tags: shard

-- The expression of an `ALIAS` column is stored in the table, so the names in it must not depend on the names used by the query that reads the column.

DROP TABLE IF EXISTS v;
DROP TABLE IF EXISTS d;
DROP TABLE IF EXISTS g;
DROP TABLE IF EXISTS t;

CREATE TABLE t
(
    id UInt64,
    price Int64,
    items Nested(sku String, qty UInt32),
    item_count UInt64 ALIAS length(items),
    total_qty UInt64 ALIAS arraySum(i -> i.qty, items),
    double_price Int64 ALIAS price * 2,
    negated Array(Int64) ALIAS arrayMap(negate, [price]),
    sum_ab Int64 ALIAS (price AS b) + b,
    own Int64 ALIAS arrayMap((x -> x + 1) AS inc, [price])[1] + inc(10)
)
ENGINE = MergeTree ORDER BY id;

INSERT INTO t (id, price, `items.sku`, `items.qty`) VALUES (1, 10, ['a', 'b'], [1, 2]), (2, 20, ['c'], [5]);

CREATE TABLE g (id UInt64, items String) ENGINE = MergeTree ORDER BY id;
INSERT INTO g VALUES (1, 'book'), (2, 'pen');

CREATE TABLE d AS t ENGINE = Distributed(test_shard_localhost, currentDatabase(), t);
CREATE VIEW v AS SELECT id, double_price FROM t;

-- { echoOn }
SELECT id, item_count, total_qty, double_price, negated, sum_ab, own FROM t ORDER BY id;

-- The prefix of a `Nested` column.
SELECT x.item_count, y.item_count, y.total_qty FROM t AS x JOIN t AS y ON x.id = y.id ORDER BY x.id;
SELECT g.id, item_count, total_qty FROM g JOIN t ON g.id = t.id ORDER BY g.id;
SELECT id, item_count, 'x' AS items FROM t ORDER BY id;
SELECT id, item_count, items.sku FROM t ARRAY JOIN items ORDER BY ALL;

-- An alias of the query with the name of a function.
SELECT id, negated, id AS negate FROM t ORDER BY id;

-- A lambda of the query with the name of a function.
WITH (x -> x + 1) AS multiply SELECT id, double_price, multiply(id) FROM t ORDER BY id;
SELECT id, double_price, arrayMap((x -> x + 1) AS multiply, [id]) FROM t ORDER BY id;
WITH (x -> x + 1) AS multiply SELECT count() FROM t WHERE double_price = 20 AND multiply(id) = 2;
WITH (x -> x + 1) AS multiply SELECT *, multiply(id) FROM t ORDER BY id SETTINGS asterisk_include_alias_columns = 1;
WITH (x -> x + 1) AS multiply SELECT double_price, sum(multiply(id)) FROM t GROUP BY double_price WITH ROLLUP ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT id, arrayMap(i -> (double_price, arrayMap((x -> x + 1) AS multiply, [i])), [1]) FROM t ORDER BY id;
SELECT id, arrayMap(i -> (arrayMap((x -> x + 1) AS multiply, [i]), arrayMap(j -> double_price, [1])), [1]) FROM t ORDER BY id;
SELECT id, arrayMap((x -> x + 1) AS multiply, [id]) FROM (SELECT id, double_price AS p FROM t) WHERE p > 0 ORDER BY id;

-- The names of the query still work for the query itself.
SELECT id, item_count FROM t ORDER BY id SETTINGS prefer_column_name_to_alias = 1;
SELECT g.id, y.item_count FROM (SELECT number AS id FROM numbers(3)) AS g LEFT JOIN t AS y ON g.id = y.id ORDER BY ALL SETTINGS join_use_nulls = 1;
WITH (() -> 'x') AS current_user SELECT current_user(), arrayMap((x -> x + 1) AS inc, [id]), inc(id) FROM t ORDER BY id;

-- The same through the text of the query that is sent to a shard.
SET prefer_localhost_replica = 0;
SELECT x.item_count, y.item_count, y.total_qty FROM d AS x JOIN t AS y ON x.id = y.id ORDER BY x.id;
SELECT id, item_count, 'x' AS items FROM d ORDER BY id;
SELECT id, negated, id AS negate FROM d ORDER BY id;
WITH (x -> x + 1) AS multiply SELECT id, double_price, multiply(id) FROM d ORDER BY id;
SELECT id, arrayMap(i -> (double_price, arrayMap((x -> x + 1) AS multiply, [i])), [1]) FROM d ORDER BY id;
SELECT id, arrayMap(i -> (arrayMap((x -> x + 1) AS multiply, [i]), arrayMap(j -> double_price, [1])), [1]) FROM d ORDER BY id;
SELECT id, arrayMap((x -> x + 1) AS multiply, [id]) FROM (SELECT id, double_price AS p FROM d) WHERE p > 0 ORDER BY id;

-- The name of a lambda stays in the text, and in the names made from it, when no function called in its scope has the same name.
-- A shard makes these names from the query text, but not from a serialized query plan.
SELECT id, formatRow('JSONEachRow', arrayMap((x -> x + 1) AS inc, items.qty)) FROM d ORDER BY id SETTINGS serialize_query_plan = 0;
SELECT id, double_price, formatRow('JSONEachRow', arrayMap(i -> arrayMap((x -> x + 1) AS multiply, [i]), items.qty)) FROM d ORDER BY id SETTINGS serialize_query_plan = 0;
SELECT id, formatRow('JSONEachRow', arrayMap((x -> x + 1) AS tuple, items.qty)) FROM d ORDER BY id SETTINGS serialize_query_plan = 0;
-- A subquery with `enable_global_with_statement` turned off does not see the lambda, so the function called there does not matter.
SELECT id, m, formatRow('JSONEachRow', arrayMap((x -> x + 1) AS multiply, items.qty)) FROM t CROSS JOIN (SELECT multiply(number, 2) AS m FROM numbers(3, 1)) AS q ORDER BY id SETTINGS serialize_query_plan = 0, enable_global_with_statement = 0;
SELECT id, m, formatRow('JSONEachRow', arrayMap((x -> x + 1) AS multiply, items.qty)) FROM d CROSS JOIN (SELECT multiply(number, 2) AS m FROM numbers(3, 1)) AS q ORDER BY id SETTINGS serialize_query_plan = 0, enable_global_with_statement = 0;
SELECT id, m, formatRow('JSONEachRow', arrayMap((x -> x + 1) AS multiply, items.qty)) FROM d CROSS JOIN (SELECT multiply(number, 2) AS m FROM numbers(3, 1) UNION ALL SELECT multiply(number, 3) FROM numbers(3, 1) SETTINGS enable_global_with_statement = 0) AS q ORDER BY id, m SETTINGS serialize_query_plan = 0;
SELECT id, m, arrayMap((x -> x + 1) AS multiply, [id]) FROM d CROSS JOIN (SELECT double_price AS m FROM t WHERE id = 2 SETTINGS enable_global_with_statement = 1) AS q ORDER BY id SETTINGS enable_global_with_statement = 0;
SELECT r FROM remote('127.0.0.1', view(WITH (x -> x + 1) AS inc SELECT inc(number) AS r FROM numbers(2))) ORDER BY r;

-- An inlined view and parallel replicas.
SELECT id, double_price, arrayMap((x -> x + 1) AS multiply, [id]) FROM v ORDER BY id
SETTINGS analyzer_inline_views = 1, enable_parallel_replicas = 2, max_parallel_replicas = 3, parallel_replicas_for_non_replicated_merge_tree = 1,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', parallel_replicas_local_plan = 0, parallel_replicas_plan_based = 0, automatic_parallel_replicas_mode = 0;

-- { echoOff }

DROP TABLE v;
DROP TABLE d;
DROP TABLE g;
DROP TABLE t;
