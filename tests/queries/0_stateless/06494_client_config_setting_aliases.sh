#!/usr/bin/env bash
set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

config="$CLICKHOUSE_TMP/06494_client_config_setting_aliases.xml"
trap 'rm -f "$config"' EXIT
cat > "$config" <<'XML'
<clickhouse>
    <allow_experimental_nlp_functions>1</allow_experimental_nlp_functions>
    <allow_experimental_hash_functions>1</allow_experimental_hash_functions>
    <allow_experimental_iceberg_compaction>1</allow_experimental_iceberg_compaction>
</clickhouse>
XML

query="SELECT getSetting('allow_nlp_functions'), getSetting('allow_hash_functions'), getSetting('allow_iceberg_compaction')"
$CLICKHOUSE_CLIENT --config-file="$config" --query "$query"
$CLICKHOUSE_CLIENT --config-file="$config" --allow_nlp_functions=0 --allow_experimental_iceberg_compaction=0 --query "$query"

# Prefer the canonical key when both spellings occur in the config.
cat > "$config" <<'XML'
<clickhouse>
    <allow_experimental_nlp_functions>1</allow_experimental_nlp_functions>
    <allow_nlp_functions>0</allow_nlp_functions>
</clickhouse>
XML
$CLICKHOUSE_CLIENT --config-file="$config" --query "SELECT getSetting('allow_nlp_functions')"
