#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A chain of `UNION ALL` / `UNION DISTINCT` of queries that select only literals is replaced by a query
# from the `values` table function. The replacement must not change the result: the names and the types
# of the columns and the values are the same. Only the order of rows can differ.
#
# The queries below are run with the replacement and without it, and the results are compared.
# In the first of them, every column is a case of the common type of the values.

queries=$(cat <<'EOF'
SELECT 1, 'a', NULL, 1 AS u64, 1 AS i16, -1 AS i64, 1 AS f, 18446744073709551616 AS big, 1 AS n, NULL AS ns, true AS b, true AS nb, true AS bw, [] AS a, [] AS an, [NULL] AS ann, [NULL] AS annn, [[1], []] AS aa, ['a', 'b'] AS as, [1, 2.5] AS af, (1, 'a') AS t, (1, (2, 'a')) AS tt, (true, 1000) AS tb UNION ALL SELECT 2, '', NULL, 256, -1, 4294967295, 1.5, 1, NULL, 'a', false, NULL, 1000, [1], [], [], [NULL, NULL], [[]], [], [-1], (2, 'b'), (-1, (NULL, 'b')), (2, 1) UNION ALL SELECT 3, 'it''s', NULL, 65536, 255, 0, -0., 340282366920938463463374607431768211456, 300, '', true, false, 2, [1, 300], [], [1], [], [[NULL, -1]], [''], [NULL], (300, NULL), (1.5, (2, NULL)), (0, 0) UNION ALL SELECT 1, 'back\\slash', NULL, 4294967296, 1, -9223372036854775808, 1e100, 18446744073709551616, 1, NULL, false, true, true, [], [], [NULL], [NULL], [[1], []], ['a', 'b'], [1, 2.5], (1, 'a'), (1, (2, 'a')), (true, 1000) UNION ALL SELECT 2, 'tab\there', NULL, 18446744073709551615, -1, 9223372036854775807, inf, 1, NULL, 'a', true, NULL, 1000, [1], [], [], [NULL, NULL], [[]], [], [-1], (2, 'b'), (-1, (NULL, 'b')), (2, 1) UNION ALL SELECT 3, 'new\nline', NULL, 1, 255, -1, -inf, 340282366920938463463374607431768211456, 300, '', false, false, 2, [1, 300], [], [1], [], [[NULL, -1]], [''], [NULL], (300, NULL), (1.5, (2, NULL)), (0, 0) UNION ALL SELECT 1, 'zero\0byte', NULL, 256, 1, 4294967295, nan, 18446744073709551616, 1, NULL, true, true, true, [], [], [NULL], [NULL], [[1], []], ['a', 'b'], [1, 2.5], (1, 'a'), (1, (2, 'a')), (true, 1000) UNION ALL SELECT 2, 'юникод `backtick` "quote" \'apostrophe\'', NULL, 65536, -1, 0, 1e-320, 1, NULL, 'a', false, NULL, 1000, [1], [], [], [NULL, NULL], [[]], [], [-1], (2, 'b'), (-1, (NULL, 'b')), (2, 1)
SELECT 1 AS a UNION ALL SELECT 2 AS b UNION ALL SELECT 3 AS c
SELECT 1 AS `a b`, 2 AS c1, 3 AS _c1, 4 AS `__c3`, 5 AS `c 1` UNION ALL SELECT 6, 7, 8, 9, 10 UNION ALL SELECT 11, 12, 13, 14, 15
SELECT (1, 'a') AS t UNION ALL SELECT (2, 'b') UNION ALL SELECT (300, NULL)
SELECT 1 AS a, 'x' AS b UNION DISTINCT SELECT 1, 'x' UNION DISTINCT SELECT 2, 'y' UNION DISTINCT SELECT 1, 'x'
SELECT 1 AS a UNION DISTINCT SELECT 1.0 UNION DISTINCT SELECT 257 UNION DISTINCT SELECT 1
SELECT nan AS a UNION DISTINCT SELECT nan UNION DISTINCT SELECT NULL UNION DISTINCT SELECT NULL UNION DISTINCT SELECT 1
SELECT 1 AS a UNION ALL SELECT 1 UNION DISTINCT SELECT 1 UNION ALL SELECT 1 UNION ALL SELECT 1 UNION ALL SELECT 2
(SELECT 1 AS a UNION ALL SELECT 2 UNION ALL SELECT 3) UNION ALL (SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6)
SELECT 1 AS a UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT number FROM numbers(3)
SELECT 1 AS a UNION ALL SELECT 2 UNION ALL SELECT 3 EXCEPT SELECT 2
SELECT 1 AS a UNION ALL SELECT 2 UNION ALL SELECT 3 SETTINGS max_threads = 1
SELECT NULL AS a UNION ALL SELECT 1 UNION ALL SELECT 'a'
SELECT true AS a UNION ALL SELECT 1 UNION ALL SELECT 2
SELECT (true, 1) AS a UNION ALL SELECT (2, 1000) UNION ALL SELECT (0, 0)
SELECT [(1, 'a')] AS a, (1, [2]) AS b UNION ALL SELECT [(2, NULL), (3, 'c')], (-1, []) UNION ALL SELECT [], (1.5, [NULL])
SELECT a FROM (SELECT 1 AS a, 2 AS b UNION ALL SELECT 3, 4 UNION ALL SELECT 5, 600) WHERE b > 2
SELECT * FROM (SELECT 1 AS a, 'x' AS b UNION ALL SELECT 2, 'y' UNION ALL SELECT 3, 'z') AS t (p, q)
SELECT * EXCEPT (a), COLUMNS('^a') FROM (SELECT 1 AS a, 'x' AS b UNION ALL SELECT 2, 'y' UNION ALL SELECT 3, 'z')
SELECT (SELECT max(a) FROM (SELECT 1 AS a UNION ALL SELECT 2 UNION ALL SELECT 3)) AS m
WITH t AS (SELECT 1 AS a, 'x' AS b UNION ALL SELECT 2, 'y' UNION ALL SELECT 3, 'z') SELECT t1.a, t2.b FROM t AS t1 INNER JOIN t AS t2 ON t1.a + 1 = t2.a
WITH 5 AS c1 SELECT c1, a FROM (SELECT 1 AS a UNION ALL SELECT 2 UNION ALL SELECT 3)
WITH RECURSIVE t AS (SELECT 1 AS a UNION ALL SELECT 2 UNION ALL SELECT 3) SELECT a FROM t
SELECT n.number, t.b FROM numbers(4) AS n LEFT JOIN (SELECT 1 AS a, 'x' AS b UNION ALL SELECT 2, 'y' UNION ALL SELECT 2, 'z') AS t ON n.number = t.a
SELECT a, c FROM (SELECT 1 AS a UNION ALL SELECT 2 UNION ALL SELECT 3) AS l, (SELECT 'x' AS c UNION DISTINCT SELECT 'y' UNION DISTINCT SELECT 'x') AS r WHERE a IN (SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4)
EOF
)

# All the queries as subqueries of one query: a row of the result is the number of the query, the types of its columns,
# and a row of its result with the names of the columns.
function run_in_subqueries()
{
    {
        echo "SELECT * FROM ("
        number=0
        while IFS= read -r query
        do
            [ "$number" -gt 0 ] && echo "UNION ALL"
            number=$((number + 1))
            echo "SELECT $number AS query, toTypeName(tuple(*)) AS types, formatRowNoNewline('JSONEachRow', *) AS row FROM ($query)"
        done <<< "$queries"
        echo ") ORDER BY ALL"
    } | $CLICKHOUSE_CLIENT --output_format_json_quote_denormals 1 --optimize_min_union_of_constants_chain_length "$1"
}

# The first queries at the top level. Their rows are in arbitrary order, so the whole output is sorted.
function run_at_top_level()
{
    head -n 3 <<< "$queries" | sed 's/$/ FORMAT TSVWithNamesAndTypes;/' \
        | $CLICKHOUSE_CLIENT --optimize_min_union_of_constants_chain_length "$1" | LC_ALL=C sort
}

echo "The first query is replaced"
head -n 1 <<< "$queries" | sed 's/^/EXPLAIN SYNTAX run_query_tree_passes = 1 /' \
    | $CLICKHOUSE_CLIENT --optimize_min_union_of_constants_chain_length 3 | grep -c -F 'FROM `values`('

echo "In subqueries"
with_replacement=$(run_in_subqueries 3)
diff <(run_in_subqueries 0) <(echo "$with_replacement") && echo "The results are the same"
echo "$with_replacement"

echo "At the top level"
with_replacement=$(run_at_top_level 3)
diff <(run_at_top_level 0) <(echo "$with_replacement") && echo "The results are the same"
echo "$with_replacement"

# The replacement needs no grants.
echo "A user with no grants"
user="u_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT --query "DROP USER IF EXISTS $user"
$CLICKHOUSE_CLIENT --query "CREATE USER $user"
$CLICKHOUSE_CLIENT --user "$user" --optimize_min_union_of_constants_chain_length 3 --readonly 1 \
    --query "SELECT sum(a), max(b) FROM (SELECT 1 AS a, 'x' AS b UNION ALL SELECT 2, 'y' UNION ALL SELECT 3, 'z')"
$CLICKHOUSE_CLIENT --query "DROP USER $user"

# Long chains: this is what the replacement is for. They are run only with the replacement:
# without it they take a lot of time, and a chain of several thousands of queries fails
# with the `TOO_MANY_QUERY_PLAN_OPTIMIZATIONS` exception.
echo "Long chains"
rows=5500

{
    echo "SELECT count(), sum(id), min(name), max(name), sum(value), sum(length(arr)), countIf(n IS NULL), any(toTypeName((id, name, value, arr, n))) FROM ("
    echo "SELECT 0 AS id, 'name0' AS name, 0.5 AS value, [0, NULL] AS arr, NULL AS n"
    for i in $(seq 1 $((rows - 1)))
    do
        echo "UNION ALL SELECT $i, 'name$i', $i, [$i], $((i % 3))"
    done
    echo ")"
} | $CLICKHOUSE_CLIENT --max_query_size 1000000

{
    echo "SELECT count(), sum(a), arraySort(groupUniqArray(b)) FROM ("
    echo "SELECT 0 AS a, 'name0' AS b"
    for i in $(seq 1 $((rows - 1)))
    do
        echo "UNION DISTINCT SELECT $((i % 100)), 'name$((i % 7))'"
    done
    echo ")"
} | $CLICKHOUSE_CLIENT --max_query_size 1000000
