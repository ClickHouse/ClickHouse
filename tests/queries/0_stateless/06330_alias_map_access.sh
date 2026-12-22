#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

reader="alias_reader_${CLICKHOUSE_DATABASE}"
table="${CLICKHOUSE_DATABASE}.alias_access"
cleanup()
{
    ${CLICKHOUSE_CLIENT} --multiquery -q "DROP TABLE IF EXISTS $table; DROP USER IF EXISTS $reader;"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} --multiquery -q "
    CREATE USER $reader;
    CREATE TABLE $table
    (
        service String,
        raw Map(String, String),
        attrs ALIAS mapFilter((k, v) -> k != 'secret' OR currentUser() != '$reader',
            mapUpdate(raw, map('service', service)))
    ) ENGINE = MergeTree ORDER BY service;
    INSERT INTO $table VALUES ('api', map('secret', 'private', 'service', 'old'));
    GRANT SELECT(attrs) ON $table TO $reader;
"

for enabled in 0 1; do
    ${CLICKHOUSE_CLIENT} --user "$reader" --optimize_map_alias_pushdown="$enabled" -q "
        SELECT attrs['service'], has(attrs, 'secret') FROM $table PREWHERE attrs['service'] = 'api'"
done

for expression in service "raw['secret']"; do
    if output=$(${CLICKHOUSE_CLIENT} --user "$reader" --optimize_map_alias_pushdown=1 -q "
        SELECT attrs['service'], $expression FROM $table" 2>&1); then
        echo "Unexpected access to $expression"
        exit 1
    fi
    grep -o 'ACCESS_DENIED' <<< "$output" | sort -u
done
