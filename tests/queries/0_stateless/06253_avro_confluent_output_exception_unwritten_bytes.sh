#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the Avro format is not built in the fast test.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# This branch has no AvroConfluent output, so only the Avro cases of the test are here.

BODY=$(mktemp "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.XXXXXX.body")
ERR=$(mktemp "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.XXXXXX.err")
trap 'rm -f "$BODY" "$ERR"' EXIT

# A good stream across buffer boundaries is not changed: one block of about 3 MB, decoded by the server.
DATA="SELECT number AS n, concat(toString(number), repeat('x', 200)) AS s FROM numbers(15000)"
CHECK="count() = 15000, sum(cityHash64(n, s)) = (SELECT sum(cityHash64(n, s)) FROM (${DATA}))"

${CLICKHOUSE_CLIENT} -q "CREATE TABLE avro_back (n UInt64, s String) ENGINE = Memory"

${CLICKHOUSE_CURL} -sS -o "$BODY" "${CLICKHOUSE_URL}" --data-binary "${DATA} SETTINGS output_format_avro_codec = 'null', max_block_size = 65536 FORMAT Avro"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&query=INSERT%20INTO%20avro_back%20FORMAT%20Avro" --data-binary @"$BODY"
${CLICKHOUSE_CLIENT} -q "SELECT 'Avro', ${CHECK} FROM avro_back"

${CLICKHOUSE_CLIENT} -q "DROP TABLE avro_back"

# An output error while a block is written must not hang the writer's destructor.
# shellcheck disable=SC2086
timeout -s KILL --kill-after=1 60 ${CLICKHOUSE_LOCAL} --query "
    SELECT if(number = 0, repeat('x', 100000), repeat('xx', 1000000)) AS s FROM numbers(3)
    SETTINGS output_format_avro_codec = 'null', output_format_avro_sync_interval = 16384
    FORMAT Avro" > /dev/full 2> "$ERR"
rc=$?
echo "disk full: $( [[ $rc -eq 137 ]] && echo killed || echo exited ) $(grep -q 'No space left on device' "$ERR" && echo 1 || echo 0)"
