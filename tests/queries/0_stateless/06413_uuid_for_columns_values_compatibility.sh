#!/usr/bin/env bash

# A `values` data argument that looks like a column declaration must stay row data when a
# compatibility setting changes after creation. Rendering must not reclassify it, and the
# rendered definition must recreate the same rows.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

db="${CLICKHOUSE_DATABASE}_values_compatibility"
payload="c1 String AUTO_INCREMENT COLUMN_UUID '11111111-1111-4111-8111-111111111111'"
payload_sql="${payload//\'/\'\'}"

${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${db}"
${CLICKHOUSE_CLIENT} --query "CREATE DATABASE ${db} ENGINE = Atomic"

# With the setting disabled, AUTO_INCREMENT is forbidden, so the first argument is row data.
${CLICKHOUSE_CLIENT} --compatibility_ignore_auto_increment_in_create_table=0 --query "
CREATE TABLE ${db}.t AS values('${payload_sql}', 'second')"

${CLICKHOUSE_CLIENT} --query "
SELECT count(), countIf(position(c1, 'COLUMN_UUID') > 0),
    countIf(c1 = '${payload_sql}'), countIf(c1 = 'second')
FROM ${db}.t"

# Enabling the compatibility setting must not turn the stored data argument into a schema.
${CLICKHOUSE_CLIENT} --compatibility_ignore_auto_increment_in_create_table=1 --query "
SELECT position(create_table_query, 'AUTO_INCREMENT COLUMN_UUID') > 0,
    position(create_table_query, '11111111-1111-4111-8111-111111111111') > 0
FROM system.tables
WHERE database = '${db}' AND name = 't'"

show_sql=$(${CLICKHOUSE_CLIENT} --compatibility_ignore_auto_increment_in_create_table=1 --query "SHOW CREATE TABLE ${db}.t FORMAT TSVRaw")
grep -cF "AUTO_INCREMENT COLUMN_UUID" <<< "${show_sql}"
grep -cF "11111111-1111-4111-8111-111111111111" <<< "${show_sql}"

copy_sql="${show_sql//${db}.t/${db}.copy}"
${CLICKHOUSE_CLIENT} --compatibility_ignore_auto_increment_in_create_table=0 --multiquery --query "${copy_sql}"

${CLICKHOUSE_CLIENT} --query "
SELECT count(), countIf(position(c1, 'COLUMN_UUID') > 0),
    countIf(c1 = '${payload_sql}'), countIf(c1 = 'second')
FROM ${db}.copy"

# Reloading the stored definition under the other compatibility setting must keep the rows as data.
${CLICKHOUSE_CLIENT} --compatibility_ignore_auto_increment_in_create_table=1 --query "DETACH TABLE ${db}.t SYNC"
${CLICKHOUSE_CLIENT} --compatibility_ignore_auto_increment_in_create_table=1 --query "ATTACH TABLE ${db}.t"
${CLICKHOUSE_CLIENT} --query "
SELECT count(), countIf(position(c1, 'COLUMN_UUID') > 0),
    countIf(c1 = '${payload_sql}'), countIf(c1 = 'second')
FROM ${db}.t"

# A schema argument is normalized so a reload under the other compatibility setting keeps it a schema.
${CLICKHOUSE_CLIENT} --compatibility_ignore_auto_increment_in_create_table=1 --query "
CREATE TABLE ${db}.schema AS values('x UInt8 AUTO_INCREMENT', 1, 2)"
${CLICKHOUSE_CLIENT} --compatibility_ignore_auto_increment_in_create_table=0 --query "DETACH TABLE ${db}.schema SYNC"
${CLICKHOUSE_CLIENT} --compatibility_ignore_auto_increment_in_create_table=0 --query "ATTACH TABLE ${db}.schema"
${CLICKHOUSE_CLIENT} --query "SELECT groupArray(x) FROM ${db}.schema"

${CLICKHOUSE_CLIENT} --query "DROP DATABASE ${db}"
