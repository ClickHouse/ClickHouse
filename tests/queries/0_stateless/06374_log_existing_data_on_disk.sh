#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

workdir=$(mktemp -d "${CLICKHOUSE_TMP}/log_existing_data.XXXXXX")
trap 'rm -rf -- "$workdir"' EXIT
mkdir "$workdir/other"

run_local()
{
    ${CLICKHOUSE_LOCAL} --path "$workdir/$1" --query "$2" -- --storage_configuration.disks.other.path="$workdir/other/"
}

# The two instances have separate metadata but the same disk. Only the first knows about the table.
create_db="SET allow_deprecated_database_ordinary = 1; CREATE DATABASE db ENGINE = Ordinary;"
for engine in TinyLog Log StripeLog; do
    table="db.t_$engine"
    create_table="CREATE TABLE $table (x UInt64) ENGINE = $engine SETTINGS disk = 'other';"
    run_local "$engine" "$create_db $create_table INSERT INTO $table VALUES (42);"

    if result=$(run_local "new_$engine" "$create_db $create_table" 2>&1); then
        echo "Unexpectedly created $table over existing data"
        exit 1
    fi
    if [[ "$result" != *"TABLE_ALREADY_EXISTS"* ]]; then
        echo "$result"
        exit 1
    fi

    # Loading the original metadata and explicitly reattaching must still work.
    run_local "$engine" "DETACH TABLE $table; ATTACH TABLE $table; SELECT x FROM $table;"
done
