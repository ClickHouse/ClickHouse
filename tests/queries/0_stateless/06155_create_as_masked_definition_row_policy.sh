#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the fast test does not build the encryption functions

# CREATE TABLE x AS y copies the credentials in the definition of y, which SHOW CREATE TABLE masks.
# The copy reads through them without the row policies of y, so a user to whom a row policy applies on y,
# or on a table that a read of y goes through, cannot copy them.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_${CLICKHOUSE_DATABASE}"
db="${CLICKHOUSE_DATABASE}"
function client() { ${CLICKHOUSE_CLIENT} --allow_experimental_time_series_table 1 "$@"; }

# the URLs are never contacted. only the definitions are copied
client -q "
    DROP USER IF EXISTS ${user};
    CREATE USER ${user};
    GRANT CREATE TABLE, SHOW COLUMNS, SELECT ON ${db}.* TO ${user};
    GRANT URL ON *.* TO ${user};
    GRANT TABLE ENGINE ON URL, TABLE ENGINE ON MergeTree, TABLE ENGINE ON TimeSeries,
          TABLE ENGINE ON AggregatingMergeTree, TABLE ENGINE ON ReplacingMergeTree TO ${user};

    CREATE TABLE ${db}.local_src (id UInt64) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE ${db}.url_src (id UInt64) ENGINE = URL('http://user:password@127.0.0.1:1/', 'CSV');
    CREATE TABLE ${db}.url_src_no_password (id UInt64) ENGINE = URL('http://127.0.0.1:1/', 'CSV');
    CREATE TABLE ${db}.url_src_open (id UInt64) ENGINE = URL('http://user:password@127.0.0.1:1/', 'CSV');
    CREATE TABLE ${db}.function_src (id UInt64) AS url('http://user:password@127.0.0.1:1/', 'CSV');
    CREATE MATERIALIZED VIEW ${db}.mv_src ENGINE = URL('http://user:password@127.0.0.1:1/', 'CSV') AS SELECT id FROM ${db}.local_src;
    CREATE TABLE ${db}.ts_src ENGINE = TimeSeries
        METRIC FAMILIES ENGINE = URL('http://user:password@127.0.0.1:1/', 'CSV');
    CREATE TABLE ${db}.ts_target_src ENGINE = TimeSeries
        METRIC FAMILIES ENGINE = URL('http://user:password@127.0.0.1:1/', 'CSV');
    CREATE TABLE ${db}.ts_tags_src ENGINE = TimeSeries
        SETTINGS tags_partition_by = 'sipHash64(encrypt(\'aes-128-ecb\', toString(toUnixTimestamp(bucket)), \'0123456789abcdef\'))';
    CREATE TABLE ${db}.key_src (s String, e String DEFAULT encrypt('aes-128-ecb', s, '0123456789abcdef')) ENGINE = MergeTree ORDER BY s;
    CREATE TABLE ${db}.alias_target (s String, e String DEFAULT encrypt('aes-128-ecb', s, '0123456789abcdef')) ENGINE = MergeTree ORDER BY s;
    CREATE TABLE ${db}.alias_src ENGINE = Alias('alias_target');
"

# the inner table of ts_target_src that holds the masked engine
ts_uuid=$(${CLICKHOUSE_CLIENT} -q "SELECT uuid FROM system.tables WHERE database = '${db}' AND name = 'ts_target_src'")
ts_inner=$(${CLICKHOUSE_CLIENT} -q "
    SELECT name FROM system.tables
    WHERE database = '${db}' AND name IN ('.inner_id.metricfamilies.${ts_uuid}', '.inner.metricfamilies.ts_target_src')")

policies="${db}.url_src, ${db}.function_src, ${db}.mv_src, ${db}.ts_src, ${db}.ts_tags_src, ${db}.\`${ts_inner}\`, ${db}.key_src,
          ${db}.alias_target, ${db}.local_src, ${db}.url_src_no_password"
${CLICKHOUSE_CLIENT} -q "
    CREATE ROW POLICY p ON ${db}.url_src, ${db}.function_src, ${db}.mv_src, ${db}.local_src, ${db}.url_src_no_password
        FOR SELECT USING id = 1 TO ${user};
    CREATE ROW POLICY p ON ${db}.ts_src, ${db}.ts_tags_src FOR SELECT USING metric_name = 'visible' TO ${user};
    CREATE ROW POLICY p ON ${db}.\`${ts_inner}\` FOR SELECT USING metric_family = 'visible' TO ${user};
    CREATE ROW POLICY p ON ${db}.key_src, ${db}.alias_target FOR SELECT USING s = 'a' TO ${user};
    CREATE ROW POLICY p ON ${db}.url_src_open FOR SELECT USING 1 TO ${user};
"

# prints why the copy is refused, or the engine of the copy. the third argument goes to the query
function try_copy()
{
    echo "-- ${1}:"
    client --user "${user}" -q "CREATE TABLE ${db}.${1} AS ${db}.${2} ${3:-}" 2>&1 \
        | grep -oE "a row policy applies to it|necessary to have the grant [A-Z ]+ ON ${db}\.[a-z_]+" | head -n 1 | sed "s/${db}/db/"
    ${CLICKHOUSE_CLIENT} -q "SELECT engine FROM system.tables WHERE database = '${db}' AND name = '${1}'"
}

function try_refused_copies()
{
    try_copy "copy_url${1}" url_src
    try_copy "copy_function${1}" function_src
    try_copy "copy_mv${1}" mv_src
    try_copy "copy_ts${1}" ts_src
    # the policy is on an inner table of the source, which a read of the source goes through
    try_copy "copy_ts_target${1}" ts_target_src
    # the masked part is the tags_partition_by setting
    try_copy "copy_ts_tags${1}" ts_tags_src
    try_copy "copy_key${1}" key_src
    # the policy is on the target of the alias, which a read of the alias goes through
    try_copy "copy_alias${1}" alias_src "ENGINE = MergeTree ORDER BY s"
}

echo "with row policies:"
try_refused_copies
# these copy nothing masked, or the policy hides no rows
try_copy copy_local local_src
try_copy copy_no_password url_src_no_password
try_copy copy_explicit url_src "ENGINE = MergeTree ORDER BY id"
try_copy copy_open url_src_open

echo "without row policies:"
${CLICKHOUSE_CLIENT} -q "DROP ROW POLICY p ON ${policies}"
try_refused_copies _after_drop

${CLICKHOUSE_CLIENT} -q "DROP ROW POLICY p ON ${db}.url_src_open"
${CLICKHOUSE_CLIENT} -q "DROP USER ${user}"
