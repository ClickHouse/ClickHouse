#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The tools below have no auth option, so the nodes must be created without identity (world ACL);
# keeper-client would otherwise take it from CLICKHOUSE_KEEPER_IDENTITY.
unset CLICKHOUSE_KEEPER_IDENTITY
keeper_client="$CLICKHOUSE_BINARY keeper-client --host localhost --port $CLICKHOUSE_PORT_KEEPER --connection-timeout 60 --session-timeout 60 --operation-timeout 60"

prefix="/test_standalone_zk_tools_${CLICKHOUSE_DATABASE}"
for node in efc dump rm; do
    $keeper_client -q "rm '${prefix}_${node}'" >& /dev/null
done
$keeper_client -q "create '${prefix}_efc' 'value_from_keeper'"
$keeper_client -q "create '${prefix}_dump' 'x'"
$keeper_client -q "create '${prefix}_rm' 'x'"

# The preferred node (the first one for first_or_random) refuses connections, so the client connects to the second one.
config="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.xml"
cat > "$config" <<EOF
<clickhouse>
    <zookeeper>
        <zookeeper_load_balancing>first_or_random</zookeeper_load_balancing>
        <node><host>127.0.0.1</host><port>1</port></node>
        <node><host>localhost</host><port>${CLICKHOUSE_PORT_KEEPER}</port></node>
    </zookeeper>
    <value_from_zk from_zk="${prefix}_efc"/>
</clickhouse>
EOF

echo "extract-from-config"
$CLICKHOUSE_BINARY extract-from-config --process-zk-includes --config-file "$config" --key value_from_zk
echo "exit code: $?"

echo "zookeeper-dump-tree"
$CLICKHOUSE_BINARY zookeeper-dump-tree --address "localhost:${CLICKHOUSE_PORT_KEEPER}" --path "${prefix}_dump" | sed "s|${prefix}|PREFIX|"
echo "exit code: ${PIPESTATUS[0]}"

echo "zookeeper-remove-by-list"
# The tool prints its progress to stderr.
echo "${prefix}_rm" | $CLICKHOUSE_BINARY zookeeper-remove-by-list --address "localhost:${CLICKHOUSE_PORT_KEEPER}" 2>/dev/null
echo "exit code: $?"
$keeper_client -q "exists '${prefix}_rm'"

$keeper_client -q "rm '${prefix}_efc'"
$keeper_client -q "rm '${prefix}_dump'"
rm -f "$config"
