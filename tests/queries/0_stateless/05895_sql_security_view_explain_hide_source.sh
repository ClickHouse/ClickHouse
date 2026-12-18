#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `SQL SECURITY DEFINER` or `NONE` view that only projects stored columns of a `MergeTree` table is transparent:
# its plan is a part of the plan of the query that reads it. `EXPLAIN` would show that plan, with the names of the
# table, its columns, indexes and projections, to a user who has only `SELECT` on the view. So under `EXPLAIN` such
# a view is sealed for a user who may not see its plan, like a view that hides rows: the user sees `ReadFromSealedView`
# alone. The definer, and a user who could have created the same view, see the real plan.

db=${CLICKHOUSE_DATABASE}
definer="definer_${db}_$RANDOM"
reader="reader_${db}_$RANDOM"

${CLICKHOUSE_CLIENT} <<EOSQL
DROP USER IF EXISTS $definer, $reader;
CREATE USER $definer;
CREATE USER $reader;

CREATE TABLE $db.private_src
(
    x UInt8,
    s String,
    private_col UInt8,
    INDEX idx_private s TYPE bloom_filter GRANULARITY 1,
    INDEX idx_private_text s TYPE text(tokenizer = 'splitByNonAlpha'),
    PROJECTION proj_private (SELECT s, count() GROUP BY s)
)
ENGINE = MergeTree ORDER BY x;
INSERT INTO $db.private_src VALUES (1, 'a', 2);
GRANT SELECT ON $db.private_src TO $definer;

CREATE TABLE $db.public_t (x UInt8, y String) ENGINE = MergeTree ORDER BY x;
INSERT INTO $db.public_t VALUES (1, 'b');
GRANT SELECT ON $db.public_t TO $reader;

CREATE VIEW $db.definer_view DEFINER = $definer SQL SECURITY DEFINER AS SELECT x, s, private_col AS c FROM $db.private_src;
CREATE VIEW $db.none_view SQL SECURITY NONE AS SELECT x, s, private_col AS c FROM $db.private_src;
CREATE VIEW $db.sealed_view DEFINER = $definer SQL SECURITY DEFINER AS SELECT x, s FROM $db.private_src WHERE x > 0;

GRANT SELECT ON $db.definer_view TO $definer, $reader;
GRANT SELECT ON $db.none_view TO $definer, $reader;
GRANT SELECT ON $db.sealed_view TO $reader;
EOSQL

private_names='private_src\|private_col\|idx_private\|proj_private'

# Whether the output of the query has a line matching the pattern.
has() {
    local user=$1 pattern=$2 query=$3
    if ${CLICKHOUSE_CLIENT} --user "$user" --query "$query" 2>&1 | grep -q "$pattern"; then echo 1; else echo 0; fi
}

# Whether the output of the query has a private name. A query that fails is reported: it has shown nothing.
leaks() {
    local user=$1 query=$2
    local out
    if ! out=$(${CLICKHOUSE_CLIENT} --user "$user" --query "$query" 2>&1); then
        echo "query failed"
        return
    fi
    if grep -q "$private_names" <<< "$out"; then echo 1; else echo 0; fi
}

for view in definer_view none_view; do
    echo "-- $view: the reader sees no private name"
    for query in \
        "EXPLAIN SELECT * FROM $db.$view" \
        "EXPLAIN actions = 1, indexes = 1, projections = 1 SELECT * FROM $db.$view WHERE x = 1 AND s = 'a'" \
        "EXPLAIN json = 1, indexes = 1, projections = 1 SELECT * FROM $db.$view WHERE x = 1 AND s = 'a'" \
        "EXPLAIN actions = 1 SELECT * FROM $db.$view WHERE c = 2" \
        "EXPLAIN indexes = 1, projections = 1 SELECT s, count() FROM $db.$view GROUP BY s" \
        "EXPLAIN indexes = 1, projections = 1 SELECT count() FROM $db.$view" \
        "EXPLAIN PLAN pretty = 1 SELECT * FROM $db.$view WHERE x = 1" \
        "EXPLAIN PIPELINE graph = 1 SELECT * FROM $db.$view" \
        "EXPLAIN ESTIMATE SELECT * FROM $db.$view" \
        "EXPLAIN actions = 1 SELECT * FROM $db.$view WHERE hasToken(s, 'a')" \
        "EXPLAIN actions = 1 SELECT * FROM $db.$view WHERE hasToken(s, 'a') SETTINGS optimize_move_to_prewhere = 0" \
        "EXPLAIN SELECT count() FROM $db.$view WHERE hasToken(s, 'a')" \
        "EXPLAIN SELECT * FROM $db.public_t WHERE EXISTS (SELECT 1 FROM $db.$view WHERE $view.x = public_t.x)" \
        "EXPLAIN SELECT * FROM (SELECT * FROM $db.$view) JOIN $db.public_t USING (x) SETTINGS joined_subquery_requires_alias = 0" \
        "EXPLAIN SELECT * FROM $db.$view PREWHERE x = 1" \
        "EXPLAIN PIPELINE SELECT * FROM $db.$view PREWHERE x = 1"; do
        leaks "$reader" "$query"
    done

    echo "-- $view: EXPLAIN WHATIF finds no table to estimate"
    out=$(${CLICKHOUSE_CLIENT} --user "$reader" --query "EXPLAIN WHATIF SELECT * FROM $db.$view WHERE x = 1" 2>&1)
    grep -o 'NOT_IMPLEMENTED' <<< "$out" | head -1
    grep -c "$private_names" <<< "$out"

    echo "-- $view: a forced projection that is not used fails without naming the projections"
    out=$(${CLICKHOUSE_CLIENT} --user "$reader" --query "EXPLAIN SELECT c, count() FROM $db.$view GROUP BY c SETTINGS optimize_use_projections = 1, force_optimize_projection = 1" 2>&1)
    grep -o 'PROJECTION_NOT_USED' <<< "$out" | head -1
    grep -c "$private_names" <<< "$out"

    echo "-- $view: the reader sees the view sealed, and still queries it"
    has "$reader" "ReadFromSealedView ($db.$view" "EXPLAIN SELECT * FROM $db.$view"
    ${CLICKHOUSE_CLIENT} --user "$reader" --query "SELECT * FROM $db.$view WHERE x = 1"
    ${CLICKHOUSE_CLIENT} --user "$reader" --query "SELECT * FROM $db.$view PREWHERE x = 1"
    ${CLICKHOUSE_CLIENT} --user "$reader" --query "SELECT s, count() FROM $db.$view GROUP BY s"
done
${CLICKHOUSE_CLIENT} --user "$reader" --query "SELECT * FROM $db.private_src" 2>&1 | grep -o 'ACCESS_DENIED' | head -1

echo "-- a view that can hide rows is sealed for a query too, so it still rejects PREWHERE, with and without EXPLAIN"
${CLICKHOUSE_CLIENT} --user "$reader" --query "SELECT * FROM $db.sealed_view PREWHERE x = 1" 2>&1 | grep -o 'ILLEGAL_PREWHERE' | head -1
${CLICKHOUSE_CLIENT} --user "$reader" --query "EXPLAIN SELECT * FROM $db.sealed_view PREWHERE x = 1" 2>&1 | grep -o 'ILLEGAL_PREWHERE' | head -1

echo "-- the definer sees the table, and the outer filter reaches its primary key"
has "$definer" "ReadFromMergeTree ($db.private_src)" "EXPLAIN SELECT * FROM $db.definer_view"
has "$definer" "ReadFromSealedView" "EXPLAIN SELECT * FROM $db.definer_view"
has "$definer" "PrimaryKey" "EXPLAIN indexes = 1 SELECT * FROM $db.definer_view WHERE x = 1"

${CLICKHOUSE_CLIENT} --query "DROP VIEW $db.definer_view; DROP VIEW $db.none_view; DROP VIEW $db.sealed_view; DROP TABLE $db.private_src; DROP TABLE $db.public_t; DROP USER $definer, $reader"
