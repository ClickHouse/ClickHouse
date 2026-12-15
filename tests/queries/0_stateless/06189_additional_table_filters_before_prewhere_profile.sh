#!/usr/bin/env bash
# `additional_table_filters` pinned by a settings profile with `CONST` run before the conditions of the query,
# so a condition never sees a row that the filter excludes, and the user cannot change the filter.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

user="user_06189_${CLICKHOUSE_DATABASE}"
profile="profile_06189_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} -m -q "
DROP USER IF EXISTS ${user};
DROP SETTINGS PROFILE IF EXISTS ${profile};
DROP TABLE IF EXISTS records;
CREATE TABLE records (id UInt32, tenant_value String) ENGINE = MergeTree ORDER BY id;
INSERT INTO records VALUES (0, '0'), (424242, 'TENANT2_API_KEY_SK_LIVE_2026');
CREATE USER ${user} IDENTIFIED WITH plaintext_password BY 'test-password';
GRANT SELECT(id, tenant_value) ON ${CLICKHOUSE_DATABASE}.records TO ${user};
CREATE SETTINGS PROFILE ${profile} SETTINGS additional_table_filters = '{''${CLICKHOUSE_DATABASE}.records'':''id = 0''}' CONST TO ${user};
"

# Prints the result, or the error code without the message, so a value from the message never reaches the output.
function run()
{
    local output
    output=$(${CLICKHOUSE_CLIENT} --user "${user}" --password test-password -q "$1" 2>&1)
    if [[ "$output" == *TENANT2* ]]; then
        echo "the excluded row is visible"
    elif [[ "$output" =~ Code:\ ([0-9]+) ]]; then
        echo "Code: ${BASH_REMATCH[1]}"
    else
        echo "$output"
    fi
}

run "SELECT groupArray(tuple(id, tenant_value)) FROM records"
run "SELECT count() FROM records WHERE id = 424242"
run "SELECT count() FROM records SETTINGS additional_table_filters = {'records': '1'}"
run "SELECT count() FROM records PREWHERE toUInt64(tenant_value) >= 0"
run "SELECT count() FROM records WHERE toUInt64(tenant_value) >= 0"
run "SELECT count() FROM records PREWHERE throwIf(bitTest(id, 1)) = 0"
run "SELECT count() FROM records PREWHERE throwIf(id = 424242) = 0"
run "SELECT count() FROM records PREWHERE throwIf(id = 777777) = 0"

${CLICKHOUSE_CLIENT} -m -q "
DROP USER ${user};
DROP SETTINGS PROFILE ${profile};
DROP TABLE records;
"
