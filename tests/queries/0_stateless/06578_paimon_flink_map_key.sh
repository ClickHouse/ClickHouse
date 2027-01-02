#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: `paimonLocal` needs avro, which fasttest does not build.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e
table_dir="${CLICKHOUSE_USER_FILES_UNIQUE}/paimon_flink_map_key"
mkdir -p "$table_dir"
trap 'rm -rf "$table_dir"' EXIT
cp -R "$CUR_DIR/data_minio/paimon_nullable_composites/." "$table_dir/"

# use the map key declaration written by flink for `MAP<STRING, INT>`.
schema="$table_dir/schema/schema-0"
sed -i '/"key"/s/STRING NOT NULL/STRING/' "$schema"
grep -q '"key" *: *"STRING"' "$schema"

${CLICKHOUSE_CLIENT} -q "SELECT id, toTypeName(m), m FROM paimonLocal('$table_dir') ORDER BY id"
