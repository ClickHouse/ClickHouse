#!/usr/bin/env bash
set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

config_dir="$CLICKHOUSE_TMP/06494_client_config_setting_aliases_${CLICKHOUSE_DATABASE}"
rm -rf "$config_dir"
mkdir -p "$config_dir/client.d"
trap 'rm -rf "$config_dir"' EXIT

# The client accepts only one `--config-file`. When the runner passes its own client config
# (it may carry the user, the password and `secure`, in XML or YAML), copy it unchanged and add
# the test settings as an override file in its `client.d` directory, which the client merges
# whatever the format of the main file. Drop the runner's option from the client command line.
client="$CLICKHOUSE_CLIENT"
root="clickhouse"
if [ -n "${CLICKHOUSE_CONFIG_CLIENT:-}" ] && [ -r "$CLICKHOUSE_CONFIG_CLIENT" ]
then
    client="${client//--config-file=${CLICKHOUSE_CONFIG_CLIENT}/}"
    # Keep the suffix of the runner's file (if any): it selects the parser. Both `client.<suffix>`
    # and an extensionless `client` use the `client.d` override directory.
    config_name=$(basename "$CLICKHOUSE_CONFIG_CLIENT")
    extension=""
    config="$config_dir/client"
    if [[ "$config_name" == *.* ]]
    then
        extension="${config_name##*.}"
        config="$config.$extension"
    fi
    cp "$CLICKHOUSE_CONFIG_CLIENT" "$config"
    # An override is merged only when its root element matches the main file. A YAML config
    # always has the `clickhouse` root; an XML one may use `config`.
    case "$extension" in
        yaml|yml) ;;
        *) root=$(python3 -c 'import sys, xml.etree.ElementTree as ET; print(ET.parse(sys.argv[1]).getroot().tag)' "$config") ;;
    esac
else
    config="$config_dir/client.xml"
    echo "<clickhouse></clickhouse>" > "$config"
fi

# Writes the override with the given settings (one line of XML elements).
write_settings()
{
    echo "<$root>$1</$root>" > "$config_dir/client.d/settings.xml"
}

write_settings '<allow_experimental_nlp_functions>1</allow_experimental_nlp_functions><allow_experimental_funnel_functions>1</allow_experimental_funnel_functions><allow_experimental_iceberg_compaction>1</allow_experimental_iceberg_compaction>'

query="SELECT getSetting('allow_nlp_functions'), getSetting('enable_funnel_functions'), getSetting('allow_iceberg_compaction')"
$client --config-file="$config" --query "$query"
$client --config-file="$config" --allow_nlp_functions=0 --allow_experimental_iceberg_compaction=0 --query "$query"

# Prefer the canonical key when both spellings occur in the config.
write_settings '<allow_experimental_nlp_functions>1</allow_experimental_nlp_functions><allow_nlp_functions>0</allow_nlp_functions>'
$client --config-file="$config" --query "SELECT getSetting('allow_nlp_functions')"
