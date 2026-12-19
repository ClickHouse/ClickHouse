#!/usr/bin/env bash
# Tags: shard

# A `Merge` table whose order-breaking child the querying user cannot read. `StorageMerge::getQueryProcessingStage`
# sees every child, so with `merge_table_cast_columns_in_children` the children process the query, while the read
# skips the child the user cannot read. The visible `Distributed` child converts `DateTime` to the declared
# `DateTime64(3)` preserving the order, and must still evaluate the query in the declared type: every answer is the
# same as without the setting. A row policy on the `Merge` table is applied only after a `FetchColumns` read, so with
# one the setting changes nothing.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

user="user06135_$CLICKHOUSE_DATABASE"
policy="policy06135_$CLICKHOUSE_DATABASE"
db=${CLICKHOUSE_DATABASE}

$CLICKHOUSE_CLIENT -m -q "
DROP ROW POLICY IF EXISTS $policy ON $db.m;
DROP USER IF EXISTS $user;
DROP TABLE IF EXISTS m;
DROP TABLE IF EXISTS dist;
DROP TABLE IF EXISTS leaf;
DROP TABLE IF EXISTS old;

CREATE TABLE old (ts DateTime64(9, 'UTC')) ENGINE = MergeTree ORDER BY ts;
INSERT INTO old VALUES ('2026-01-01 00:00:00.000250000');
CREATE TABLE leaf (ts DateTime('UTC')) ENGINE = MergeTree ORDER BY ts;
INSERT INTO leaf VALUES ('2026-01-01 00:00:00');
CREATE TABLE dist AS leaf ENGINE = Distributed(test_shard_localhost, currentDatabase(), leaf);
CREATE TABLE m (ts DateTime64(3, 'UTC')) ENGINE = Merge(currentDatabase(), '^(old|dist)$');

CREATE USER $user;
GRANT SELECT ON $db.m TO $user;
GRANT SELECT ON $db.dist TO $user;
GRANT SELECT ON $db.leaf TO $user;
"

for value in 0 1; do
    echo "-- merge_table_cast_columns_in_children = $value, a user who cannot read the order-breaking child"
    $CLICKHOUSE_CLIENT --user "$user" -m -q "
    SET merge_table_cast_columns_in_children = $value;
    SELECT count() FROM m WHERE toString(ts) = '2026-01-01 00:00:00.000';
    SELECT toString(ts) FROM m;
    SELECT toString(ts) AS v, count() FROM m GROUP BY v ORDER BY v;
    "
    echo "-- merge_table_cast_columns_in_children = $value, a user who can read every child"
    $CLICKHOUSE_CLIENT -m -q "
    SET merge_table_cast_columns_in_children = $value;
    SELECT count() FROM m WHERE toString(ts) = '2026-01-01 00:00:00.000';
    "
done

$CLICKHOUSE_CLIENT -q "CREATE ROW POLICY $policy ON $db.m USING toString(ts) = '2026-01-01 00:00:00.000' TO $user"
for value in 0 1; do
    echo "-- merge_table_cast_columns_in_children = $value, a row policy on the Merge table"
    $CLICKHOUSE_CLIENT --user "$user" -q "SELECT count() FROM m SETTINGS merge_table_cast_columns_in_children = $value"
done

$CLICKHOUSE_CLIENT -m -q "
DROP ROW POLICY $policy ON $db.m;
DROP USER $user;
DROP TABLE m;
DROP TABLE dist;
DROP TABLE leaf;
DROP TABLE old;
"
