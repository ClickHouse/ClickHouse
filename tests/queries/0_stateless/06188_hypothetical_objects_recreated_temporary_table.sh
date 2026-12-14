#!/usr/bin/env bash
# A hypothetical definition on a temporary table is kept under the session's name of the table: a dropped `tmp`
# leaves a definition that is reclaimed by that name, as for an ordinary table, and never applies to the new `tmp`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# the store lives as long as the session, and a failed statement does not end an HTTP session
function run()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&session_id=${CLICKHOUSE_DATABASE}_$1&session_timeout=60" --data-binary "$2" \
        | sed -E -e 's/^Code: [0-9]+\. DB::Exception: (.*)\. \(([A-Z_]+)\)( .*)?$/\2: \1/' -e "s/${CLICKHOUSE_DATABASE}\./db./g"
}

create_tmp="CREATE TEMPORARY TABLE tmp (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k"

for kind in INDEX PROJECTION; do
    if [ "$kind" = INDEX ]; then
        object=idx; definition="(v) TYPE minmax"; system_table=system.hypothetical_indexes
    else
        object=p; definition="(SELECT * ORDER BY v)"; system_table=system.hypothetical_projections
    fi
    create_object="CREATE HYPOTHETICAL $kind $object ON tmp $definition"
    drop_object="DROP HYPOTHETICAL $kind $object ON tmp"

    echo "--- $kind: a live definition shows the name of the temporary table"
    run "live_$kind" "$create_tmp"
    run "live_$kind" "$create_object"
    run "live_$kind" "SELECT empty(database), table, name FROM $system_table"
    run "live_$kind" "$create_object"

    echo "--- $kind: drop/recreate: the old definition does not apply to the new table"
    run "live_$kind" "DROP TABLE tmp"
    run "live_$kind" "$create_tmp"
    run "live_$kind" "INSERT INTO tmp SELECT number, number FROM numbers(10)"
    run "live_$kind" "SELECT count() FROM $system_table"
    run "live_$kind" "EXPLAIN WHATIF SELECT * FROM tmp WHERE v = 1" | grep -E '^With |^\(none\):'

    echo "--- $kind: drop/recreate/remove: DROP removes the old definition, once"
    run "live_$kind" "$drop_object"
    run "live_$kind" "$drop_object"

    echo "--- $kind: drop/recreate/create cycles: each CREATE reclaims the definition of the dropped table"
    run "cycles_$kind" "$create_tmp"
    run "cycles_$kind" "$create_object"
    for _ in 1 2 3; do
        run "cycles_$kind" "DROP TABLE tmp"
        run "cycles_$kind" "$create_tmp"
        run "cycles_$kind" "$create_object"
    done
    run "cycles_$kind" "DROP TABLE tmp"
    run "cycles_$kind" "$create_tmp"
    # DROP reaches every definition left under the name, so a second success would be one that CREATE did not reclaim
    run "cycles_$kind" "$drop_object"
    run "cycles_$kind" "$drop_object"

    echo "--- $kind: an ordinary table of the same name is a different table"
    $CLICKHOUSE_CLIENT -q "CREATE TABLE tmp (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k"
    run "ordinary_$kind" "$create_object"
    run "ordinary_$kind" "$create_tmp"
    run "ordinary_$kind" "$create_object"
    run "ordinary_$kind" "DROP TABLE tmp"
    run "ordinary_$kind" "$drop_object"
    run "ordinary_$kind" "$drop_object"
    run "ordinary_$kind" "$create_tmp"
    run "ordinary_$kind" "$drop_object"
    $CLICKHOUSE_CLIENT -q "DROP TABLE tmp"
done
