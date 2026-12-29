#!/usr/bin/env bash

# Exports the plan of each query as a plan document and runs this document with `RUN PLAN`. The document must return the rows
# of the query. The document of the plan that the server makes for it must have the same operators in the same order, which
# shows a lost or replaced operator that does not change the rows.
# To cover another form of a query, add the query to the list. Each query must have one correct result with one order of rows.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e -o pipefail

mapfile -t QUERIES <<'EOF'
SELECT id, price FROM orders WHERE customer = 3 AND price > 400 ORDER BY id
SELECT count(), sum(price) FROM orders PREWHERE customer < 5 WHERE price % 2 = 0
SELECT customer, count() AS c, sum(price) FROM orders GROUP BY customer HAVING c > 27 ORDER BY customer
SELECT uniqExact(customer), avgIf(price, id > 100), quantileExact(0.5)(price) FROM orders
SELECT count(), sum(version) FROM customers FINAL
SELECT count(), sum(id) FROM orders SAMPLE 1 / 100000000000000000
SELECT name, sum(price) AS total FROM orders JOIN customers ON customer = c_id GROUP BY name ORDER BY total DESC, name LIMIT 3
SELECT id, name FROM orders LEFT JOIN customers ON customer = c_id AND c_id < 3 WHERE id < 6 ORDER BY id, name SETTINGS join_use_nulls = 1
SELECT c_id, count(), sum(id) FROM orders RIGHT JOIN customers ON customer = c_id GROUP BY c_id ORDER BY c_id
SELECT count(), sum(id), sum(c_id) FROM orders FULL JOIN customers ON id = c_id
SELECT count(), sum(id) FROM orders LEFT SEMI JOIN customers ON customer = c_id
SELECT count(), sum(id) FROM orders LEFT ANTI JOIN customers ON customer = c_id
SELECT id, since FROM orders ASOF JOIN prices ON customer = p_customer AND id >= since WHERE id < 16 ORDER BY id
SELECT count(), sum(id * c_id) FROM orders CROSS JOIN customers
SELECT sum(l.id), sum(r.price) FROM orders AS l JOIN orders AS r USING (id) JOIN customers ON l.customer = c_id WHERE r.price > 100
SELECT customer, id % 2 AS parity, count() FROM orders WHERE customer < 3 GROUP BY ROLLUP(customer, parity) ORDER BY ALL
SELECT customer, id % 2 AS parity, count() FROM orders WHERE customer < 3 GROUP BY CUBE(customer, parity) ORDER BY ALL
SELECT customer, id % 2 AS parity, count() FROM orders WHERE customer < 3 GROUP BY GROUPING SETS ((customer), (parity)) ORDER BY ALL
SELECT DISTINCT customer % 4 AS d FROM orders ORDER BY d
SELECT count() FROM (SELECT DISTINCT customer, price % 3 FROM orders)
SELECT x FROM (SELECT c_id AS x FROM customers UNION ALL SELECT customer FROM orders WHERE id < 4) ORDER BY x
SELECT DISTINCT x FROM ((SELECT c_id AS x FROM customers ORDER BY x LIMIT 5) UNION ALL (SELECT id FROM orders ORDER BY id LIMIT 4)) ORDER BY x
SELECT x FROM (SELECT c_id AS x FROM customers INTERSECT SELECT customer FROM orders WHERE id < 4) ORDER BY x
SELECT x FROM (SELECT customer AS x FROM orders WHERE id < 12 EXCEPT SELECT c_id FROM customers) ORDER BY x
SELECT id, row_number() OVER (PARTITION BY customer ORDER BY id) AS n, sum(price) OVER (PARTITION BY customer ORDER BY id) AS s FROM orders WHERE id < 25 ORDER BY id
SELECT id, lag(price) OVER (ORDER BY id) AS p, count() OVER () AS c FROM orders WHERE id < 5 ORDER BY id
SELECT customer, id FROM orders ORDER BY customer, id LIMIT 2 BY customer LIMIT 6
SELECT id FROM orders ORDER BY id LIMIT 5 OFFSET 10
SELECT id FROM orders ORDER BY id OFFSET 298
SELECT customer FROM orders WHERE id < 30 ORDER BY customer LIMIT 2 WITH TIES
SELECT id FROM orders WHERE id IN (1, 4) ORDER BY id WITH FILL FROM 0 TO 6
SELECT id, t FROM orders ARRAY JOIN tags AS t WHERE id < 5 ORDER BY id, t
SELECT id, t FROM orders LEFT ARRAY JOIN tags AS t WHERE id < 5 ORDER BY id, t
SELECT count(), sum(price) FROM orders WHERE customer IN (SELECT c_id FROM customers WHERE name != 'name 1')
SELECT count() FROM orders WHERE customer NOT IN (SELECT c_id FROM customers) OR id IN (SELECT since FROM prices)
SELECT count() FROM orders WHERE price > (SELECT avg(price) FROM orders)
SELECT id, price - (SELECT min(price) FROM orders) AS above FROM orders ORDER BY id LIMIT 3
SELECT count(), sum(price) FROM orders WHERE EXISTS (SELECT 1 FROM customers WHERE c_id = customer)
SELECT id, arrayMap(x -> x + id, tags) AS shifted, arrayFilter(x -> x > 1, tags) AS big FROM orders WHERE id < 4 ORDER BY id
SELECT id, note, concat(note, '\'quoted\' \\ ', toString(id)) AS text FROM orders WHERE note = 'it\'s' ORDER BY id LIMIT 2
SELECT toTypeName(d), d, toDate(d) AS day, if(id = 1, NULL, id) AS n FROM orders WHERE id < 3 ORDER BY id
WITH totals AS (SELECT customer, sum(price) AS total FROM orders GROUP BY customer) SELECT count() FROM totals AS a JOIN totals AS b ON a.total < b.total AND a.customer = b.customer + 1
SELECT customer, total FROM order_totals WHERE total > 6000 ORDER BY customer
SELECT v + 1, plus_1 FROM names ORDER BY v
SELECT v + 1, v * 2 AS plus_1 FROM names ORDER BY v
SELECT v + 1 FROM names WHERE v = 1 UNION ALL SELECT v FROM names PREWHERE plus_1 > 10
SELECT __plan_set_2, __plan_set_2 IN (SELECT x FROM ids) AS found FROM ids ORDER BY x
SELECT x FROM ids WHERE x IN (SELECT x FROM one_id) ORDER BY x
SELECT x IN (SELECT x FROM one_id) AS __plan_set_2 FROM one_id
SELECT arrayMap(__plan_set_2 -> __plan_set_2 + 1, [x]) AS a, x IN (SELECT x FROM one_id) AS found FROM one_id
SELECT x IN (SELECT x FROM one_id) AS found, arrayMap(__plan_set_2 -> __plan_set_2 + 1, [x]) AS a FROM one_id
EOF

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE orders (id UInt64, customer UInt64, price Int64, tags Array(UInt64), note LowCardinality(String), d DateTime('UTC'))
    ENGINE = MergeTree ORDER BY id SAMPLE BY id;
    INSERT INTO orders SELECT number, number % 11, (number * 37) % 500, range(number % 4), if(number % 7 = 0, 'it\'s', 'note'),
        toDateTime('2024-01-01 00:00:00', 'UTC') + number * 3600 FROM numbers(300);
    CREATE TABLE customers (c_id UInt64, name String, version UInt64) ENGINE = ReplacingMergeTree(version) ORDER BY c_id;
    SYSTEM STOP MERGES customers;
    INSERT INTO customers SELECT number, 'old name', 0 FROM numbers(3);
    INSERT INTO customers SELECT number, 'name ' || number, 1 FROM numbers(8);
    CREATE TABLE prices (p_customer UInt64, since UInt64) ENGINE = MergeTree ORDER BY (p_customer, since);
    INSERT INTO prices SELECT number % 11, number * 3 FROM numbers(20);
    -- Columns with names that the export would give to an expression or to the node of a set.
    CREATE TABLE names (v UInt64, plus_1 UInt64) ENGINE = MergeTree ORDER BY tuple();
    INSERT INTO names VALUES (1, 10), (2, 20);
    CREATE TABLE ids (x UInt64, __plan_set_2 UInt64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO ids VALUES (1, 1), (2, 1);
    CREATE TABLE one_id (x UInt64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO one_id VALUES (1);
    CREATE VIEW order_totals AS SELECT customer, sum(price) AS total FROM orders GROUP BY customer;
"

SETTINGS="--allow_experimental_query_plan_document=1 --allow_experimental_correlated_subqueries=1
    --enable_parallel_replicas=0 --automatic_parallel_replicas_mode=0
    --max_rows_to_group_by=0 --max_rows_in_distinct=0 --max_bytes_in_distinct=0"
TEST_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "$TEST_DIR"

# Runs the statements of the standard input, one in each line. The statement that fails is in the message of the client.
# Four clients share the statements, because in a slow build they take minutes one after another.
function run()
{
    local dir
    local part
    dir=$(mktemp -d -p "$TEST_DIR")
    cat > "$dir/statements"
    split -n l/4 "$dir/statements" "$dir/part_"
    for part in "$dir"/part_*; do
        # shellcheck disable=SC2086
        $CLICKHOUSE_CLIENT $SETTINGS "$@" < "$part" > "$part.result" &
    done
    wait
    cat "$dir"/part_*.result
}

# The operators of each document with the properties that select how they work. A `project` node only names and computes
# columns, and the server is free to join two of them.
function operators()
{
    grep -o '"op": "[a-z_]*"\|"\(kind\|phase\|strictness\|algorithm\)": "[a-z_,]*"\|^=.*' "$1" | grep -v '"project"'
}

function round_trip()
{
    local mode=$1
    local WORK_DIR="$TEST_DIR/$mode"
    shift
    local query
    local document
    mkdir -p "$WORK_DIR"

    for query in "${QUERIES[@]}"; do
        echo "SELECT '= ' || \$query\$$query\$query\$ FORMAT TSVRaw; $query;"
    done | run "$@" > "$WORK_DIR/rows"

    for query in "${QUERIES[@]}"; do
        echo "SELECT arrayStringConcat(groupArray(explain), '\n') FROM (EXPLAIN plan_document = 1 $query) FORMAT TSV;"
    done | run "$@" > "$WORK_DIR/documents"

    paste -d '\n' <(printf '%s\n' "${QUERIES[@]}") "$WORK_DIR/documents" | while IFS= read -r query && IFS= read -r document; do
        echo "SELECT '= ' || \$query\$$query\$query\$ FORMAT TSVRaw; RUN PLAN '$document';"
    done | run > "$WORK_DIR/document_rows"

    paste -d '\n' <(printf '%s\n' "${QUERIES[@]}") "$WORK_DIR/documents" | while IFS= read -r query && IFS= read -r document; do
        echo "SELECT '= ' || \$query\$$query\$query\$ FORMAT TSVRaw; EXPLAIN plan_document = 1 RUN PLAN '$document' FORMAT TSVRaw;"
    done | run > "$WORK_DIR/documents_of_documents"

    paste -d '\n' <(printf '= %s\n' "${QUERIES[@]}") <(sed 's/\\n/\n  /g' "$WORK_DIR/documents" | sed ':a;N;$!ba;s/\n  /\x01/g') \
        | tr '\001' '\n' > "$WORK_DIR/readable_documents"

    if [[ "$mode" == "one node" ]]; then
        cat "$WORK_DIR/rows"
    else
        # The number depends on the settings: without statistics the optimizer keeps more of the plans on one node. The check
        # makes sure that the test does not only see plans for one node again.
        local with_exchange
        with_exchange=$(awk '/^= / { found = 0 } /"exchange"/ && !found { found = 1; ++count } END { print count + 0 }' "$WORK_DIR/readable_documents")
        echo "-- $mode: more than a third of the documents have an exchange: $((with_exchange * 3 > ${#QUERIES[@]}))"
    fi
    echo "-- $mode: the rows that differ"
    diff "$WORK_DIR/rows" "$WORK_DIR/document_rows" || true
    echo "-- $mode: the operators that differ"
    diff <(operators "$WORK_DIR/readable_documents") <(operators "$WORK_DIR/documents_of_documents") || true
}

round_trip "one node" --make_distributed_plan=0 > "$TEST_DIR/one_node" &
ONE_NODE_PID=$!
# The tables are small. Without these costs and row counts the optimizer would keep most of the plans on one node.
round_trip "four nodes" --make_distributed_plan=1 --enable_cascades_optimizer=1 --distributed_plan_execute_locally=1 \
    --param__internal_cascades_cluster_node_count=4 \
    --param__internal_cascades_cost_config='{"exchange_fixed_overhead":0,"row_cost":1,"task_start_overhead":0,"network_weight":0.001,"filter_column_read_weight":0}' \
    --param__internal_join_table_stat_hints='{"orders":{"cardinality":100000000},"customers":{"cardinality":10000000},"prices":{"cardinality":10000000}}' > "$TEST_DIR/four_nodes"
wait "$ONE_NODE_PID"
cat "$TEST_DIR/one_node" "$TEST_DIR/four_nodes"

rm -r "$TEST_DIR"
$CLICKHOUSE_CLIENT -q "
    DROP VIEW order_totals; DROP TABLE orders; DROP TABLE customers; DROP TABLE prices; DROP TABLE names; DROP TABLE ids; DROP TABLE one_id;
"
