#!/usr/bin/env bash
set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

config="$CLICKHOUSE_TMP/06494_client_config_setting_aliases_${CLICKHOUSE_DATABASE}.xml"
trap 'rm -f "$config"' EXIT

# The client accepts only one `--config-file`. When the runner passes its own client config
# (it may carry the user, the password and `secure`), merge the test settings into a copy of it
# and drop the runner's option from the client command line.
client="$CLICKHOUSE_CLIENT"
if [ -n "${CLICKHOUSE_CONFIG_CLIENT:-}" ]
then
    client="${client//--config-file=${CLICKHOUSE_CONFIG_CLIENT}/}"
fi

# Writes the client config with the given settings (one line of XML elements).
write_config()
{
    if [ -n "${CLICKHOUSE_CONFIG_CLIENT:-}" ] && [ -r "$CLICKHOUSE_CONFIG_CLIENT" ]
    then
        sed -E "s#</(clickhouse|config|yandex)>[[:space:]]*\$#$1</\1>#" "$CLICKHOUSE_CONFIG_CLIENT" > "$config"
    else
        echo "<clickhouse>$1</clickhouse>" > "$config"
    fi
}

write_config '<allow_experimental_nlp_functions>1</allow_experimental_nlp_functions><allow_experimental_hash_functions>1</allow_experimental_hash_functions><allow_experimental_iceberg_compaction>1</allow_experimental_iceberg_compaction>'

query="SELECT getSetting('allow_nlp_functions'), getSetting('allow_hash_functions'), getSetting('allow_iceberg_compaction')"
$client --config-file="$config" --query "$query"
$client --config-file="$config" --allow_nlp_functions=0 --allow_experimental_iceberg_compaction=0 --query "$query"

# Prefer the canonical key when both spellings occur in the config.
write_config '<allow_experimental_nlp_functions>1</allow_experimental_nlp_functions><allow_nlp_functions>0</allow_nlp_functions>'
$client --config-file="$config" --query "SELECT getSetting('allow_nlp_functions')"
