#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs Protobuf

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e
name="protobuf_registry_${CLICKHOUSE_DATABASE}"
registry="http://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}/$name"
query_id="${name}_kill"
out="${CLICKHOUSE_TMP}/$query_id.out"

cleanup() {
    $CLICKHOUSE_CLIENT -q "DROP HANDLER IF EXISTS \`$name\`"
    rm -f "$out"
}
trap cleanup EXIT
cleanup

# Serialized descriptor for `message Event { uint64 id = 1; }`. The first byte takes longer than the default timeout.
schema='{"schemaType":"PROTOBUF","schema":"CgtldmVudC5wcm90byIXCgVFdmVudBIOCgJpZBgBIAEoBFICaWRiBnByb3RvMw=="}'
$CLICKHOUSE_CLIENT -q "CREATE HANDLER \`$name\` URL PREFIX '/$name/' METHODS (GET) AS
    SELECT '$schema' WHERE NOT sleep(1.5) FORMAT TSVRaw"
query="SELECT id FROM format(ProtobufSingle, 'id UInt64', unhex('0807'))
    SETTINGS format_schema_source = 'schema_registry', format_schema_message_name = 'Event',
    format_protobuf_schema_registry_url = '$registry', format_protobuf_schema_registry_receive_timeout = 15"
$CLICKHOUSE_CLIENT -q "$query, format_schema = '1'"
cleanup

# Send whitespace more frequently than the socket timeout. Neither query should wait for the stream to finish.
$CLICKHOUSE_CLIENT -q "CREATE HANDLER \`$name\` URL PREFIX '/$name/' METHODS (GET) AS
    SELECT '' AS \`$name\` FROM numbers(40) WHERE NOT sleepEachRow(0.5) SETTINGS max_block_size = 1 FORMAT TSVRaw"
timeout 12 $CLICKHOUSE_CLIENT --query_id "$query_id" -q "$query, format_schema = '3'" >"$out" 2>&1 &
pid=$!
streaming=0
for _ in {1..100}; do
    if [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE position(query, '$name') > 0 AND position(query, 'sleepEachRow') > 0 AND query_id != currentQueryID() AND read_rows > 0") -gt 0 ]]; then
        streaming=1
        break
    fi
    sleep 0.1
done
$CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '$query_id' ASYNC FORMAT Null"
wait "$pid" || :
[[ $streaming == 1 ]] || { echo "registry handler did not start"; exit 1; }
grep -om1 QUERY_WAS_CANCELLED "$out"

timeout 12 $CLICKHOUSE_CLIENT -q "$query, format_schema = '2', max_execution_time = 1, timeout_overflow_mode = 'throw'" >"$out" 2>&1 || :
grep -om1 TIMEOUT_EXCEEDED "$out"
