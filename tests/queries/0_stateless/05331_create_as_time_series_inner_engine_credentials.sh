#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the fast test does not build the encryption functions

# a TimeSeries source holds its credentials in the inner engines and inner columns, which the outer
# engine does not show. the copy inherits them, so it needs INHERIT TABLE SECRETS on the source.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_${CLICKHOUSE_DATABASE}"
db="${CLICKHOUSE_DATABASE}"
client=(${CLICKHOUSE_CLIENT} --allow_experimental_time_series_table 1)

# the URL is never contacted. only the definition is copied
"${client[@]}" -q "
    DROP USER IF EXISTS ${user};
    CREATE USER ${user};
    GRANT CREATE TABLE ON ${db}.* TO ${user};
    GRANT URL ON *.* TO ${user};
    GRANT TABLE ENGINE ON TimeSeries, TABLE ENGINE ON MergeTree, TABLE ENGINE ON AggregatingMergeTree,
          TABLE ENGINE ON ReplacingMergeTree, TABLE ENGINE ON URL TO ${user};

    CREATE TABLE ${db}.ts_src ENGINE = TimeSeries
        METRIC FAMILIES ENGINE = URL('http://user:password@127.0.0.1:1/', 'CSV');
    CREATE TABLE ${db}.ts_columns_src ENGINE = TimeSeries
        TAGS INNER COLUMNS (id UInt64 DEFAULT sipHash64(encrypt('aes-128-ecb', metric_name, '0123456789abcdef')));
    CREATE TABLE ${db}.ts_settings_src ENGINE = TimeSeries
        SETTINGS samples_partition_by = 'sipHash64(encrypt(\'aes-128-ecb\', toString(toUnixTimestamp(bucket)), \'0123456789abcdef\'))';
    CREATE TABLE ${db}.ts_partition_src ENGINE = TimeSeries
        SAMPLES ENGINE = AggregatingMergeTree PARTITION BY sipHash64(encrypt('aes-128-ecb', toString(toUnixTimestamp(bucket)), '0123456789abcdef'));
    CREATE TABLE ${db}.ts_tags_settings_src ENGINE = TimeSeries
        SETTINGS tags_partition_by = 'sipHash64(encrypt(\'aes-128-ecb\', toString(toUnixTimestamp(bucket)), \'0123456789abcdef\'))';

    GRANT SHOW COLUMNS ON ${db}.ts_src TO ${user};
    GRANT SHOW COLUMNS ON ${db}.ts_columns_src TO ${user};
    GRANT SHOW COLUMNS ON ${db}.ts_settings_src TO ${user};
    GRANT SHOW COLUMNS ON ${db}.ts_partition_src TO ${user};
    GRANT SHOW COLUMNS ON ${db}.ts_tags_settings_src TO ${user};
"

# prints the missing privilege, or the engine of the copy. the third argument goes to the query
function try_copy()
{
    echo "-- ${1}:"
    "${client[@]}" --user "${user}" -q "CREATE TABLE ${db}.${1} AS ${db}.${2} ${3:-}" 2>&1 \
        | grep -oE "necessary to have the grant [A-Z ]+ ON ${db}\.[a-z_]+" | head -n 1 | sed "s/${db}/db/"
    ${CLICKHOUSE_CLIENT} -q "SELECT engine FROM system.tables WHERE database = '${db}' AND name = '${1}'"
}

echo "with SHOW COLUMNS only:"
try_copy copy_of_ts_src ts_src
try_copy explicit_copy_of_ts_src ts_src "ENGINE = TimeSeries"
try_copy copy_of_ts_columns_src ts_columns_src
try_copy explicit_copy_of_ts_columns_src ts_columns_src "ENGINE = TimeSeries"
try_copy copy_of_ts_settings_src ts_settings_src
try_copy copy_of_ts_tags_settings_src ts_tags_settings_src
try_copy copy_of_ts_partition_src ts_partition_src
# the masked partition key of the source stays in the source, because the setting of this query replaces it
try_copy own_partition_copy_of_ts_partition_src ts_partition_src "ENGINE = TimeSeries SETTINGS samples_partition_by = 'toYYYYMM(bucket)'"

echo "after GRANT INHERIT TABLE SECRETS:"
${CLICKHOUSE_CLIENT} -q "GRANT INHERIT TABLE SECRETS ON ${db}.ts_src, INHERIT TABLE SECRETS ON ${db}.ts_columns_src,
                               INHERIT TABLE SECRETS ON ${db}.ts_settings_src TO ${user}"
${CLICKHOUSE_CLIENT} -q "GRANT INHERIT TABLE SECRETS ON ${db}.ts_tags_settings_src TO ${user}"
try_copy copy_of_ts_src ts_src
try_copy explicit_copy_of_ts_src ts_src "ENGINE = TimeSeries"
try_copy copy_of_ts_columns_src ts_columns_src
try_copy explicit_copy_of_ts_columns_src ts_columns_src "ENGINE = TimeSeries"
try_copy copy_of_ts_settings_src ts_settings_src
try_copy copy_of_ts_tags_settings_src ts_tags_settings_src

${CLICKHOUSE_CLIENT} -q "DROP USER ${user}"
