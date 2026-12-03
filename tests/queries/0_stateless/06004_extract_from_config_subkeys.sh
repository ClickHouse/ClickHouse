#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# NOTE: Cannot use CLICKHOUSE_EXTRACT_CONFIG, since it uses default config.

config=$CUR_DIR/"06004_extract_from_config_subkeys.xml"

echo "the elements under a key, a repeated one with its index:"
$CLICKHOUSE_BINARY extract-from-config --config-file "$config" --key protocols --subkeys
echo "the elements under a repeated element:"
$CLICKHOUSE_BINARY extract-from-config --config-file "$config" --key 'protocols.bootstrap[1]' --subkeys
echo "the value of an element found this way:"
$CLICKHOUSE_BINARY extract-from-config --config-file "$config" --key 'protocols.bootstrap[1].host'
echo "the elements of the top level:"
$CLICKHOUSE_BINARY extract-from-config --config-file "$config" --key '' --subkeys
echo "nothing for a key without elements under it, an empty one or a missing one:"
$CLICKHOUSE_BINARY extract-from-config --config-file "$config" --key tcp_port --subkeys
$CLICKHOUSE_BINARY extract-from-config --config-file "$config" --key empty_element --subkeys
$CLICKHOUSE_BINARY extract-from-config --config-file "$config" --key missing --subkeys
echo "exit code: $?"
