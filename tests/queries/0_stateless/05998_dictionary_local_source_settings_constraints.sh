#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The `SETTINGS` of a dictionary with a local `ClickHouse` source are clamped to the settings constraints of the source user.

USER="user_05998_${CLICKHOUSE_DATABASE}"
READONLY_USER="readonly_user_05998_${CLICKHOUSE_DATABASE}"
CONST_USER="const_user_05998_${CLICKHOUSE_DATABASE}"
PROFILE="profile_05998_${CLICKHOUSE_DATABASE}"
READONLY_PROFILE="readonly_profile_05998_${CLICKHOUSE_DATABASE}"
QUERY="SELECT 1 AS k, toString(getSetting(''max_memory_usage'')) AS mem, toString(getSetting(''max_execution_time'')) AS met"
FILTERS="'{\\'${CLICKHOUSE_DATABASE}.filtered\\': \\'k = 1\\'}'"

${CLICKHOUSE_CLIENT} -m -q "
DROP USER IF EXISTS ${USER}, ${READONLY_USER}, ${CONST_USER};
DROP SETTINGS PROFILE IF EXISTS ${PROFILE}, ${READONLY_PROFILE};
CREATE SETTINGS PROFILE ${PROFILE} SETTINGS max_memory_usage = 1000000000 MAX 1000000000, max_execution_time = 10 MAX 10;
CREATE SETTINGS PROFILE ${READONLY_PROFILE} SETTINGS readonly = 1;
CREATE USER ${USER} IDENTIFIED WITH plaintext_password BY 'pw' SETTINGS PROFILE ${PROFILE};
CREATE USER ${READONLY_USER} IDENTIFIED WITH plaintext_password BY 'pw' SETTINGS readonly = 1, max_execution_time = 10;
CREATE USER ${CONST_USER} IDENTIFIED WITH plaintext_password BY 'pw' SETTINGS additional_table_filters CONST;
CREATE TABLE filtered (k UInt64, v String) ENGINE = MergeTree ORDER BY k;
INSERT INTO filtered VALUES (1, 'a'), (2, 'b');
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.filtered TO ${USER}, ${READONLY_USER}, ${CONST_USER};

CREATE DICTIONARY above_max (k UInt64, mem String, met String) PRIMARY KEY k
SOURCE(CLICKHOUSE(QUERY '${QUERY}' USER '${USER}' PASSWORD 'pw'))
LAYOUT(FLAT()) LIFETIME(0)
SETTINGS(max_memory_usage = 50000000000, max_execution_time = 3600);
SELECT 'above max', dictGet('above_max', 'mem', 1), dictGet('above_max', 'met', 1);

CREATE DICTIONARY within (k UInt64, mem String, met String) PRIMARY KEY k
SOURCE(CLICKHOUSE(QUERY '${QUERY}' USER '${USER}' PASSWORD 'pw'))
LAYOUT(FLAT()) LIFETIME(0)
SETTINGS(max_execution_time = 5);
SELECT 'within', dictGet('within', 'mem', 1), dictGet('within', 'met', 1);

CREATE DICTIONARY for_readonly (k UInt64, mem String, met String) PRIMARY KEY k
SOURCE(CLICKHOUSE(QUERY '${QUERY}' USER '${READONLY_USER}' PASSWORD 'pw'))
LAYOUT(FLAT()) LIFETIME(0)
SETTINGS(max_execution_time = 5);
SELECT 'readonly', dictGet('for_readonly', 'met', 1);

CREATE DICTIONARY readonly_change (k UInt64, ro String) PRIMARY KEY k
SOURCE(CLICKHOUSE(QUERY 'SELECT 1 AS k, toString(getSetting(''readonly'')) AS ro' USER '${READONLY_USER}' PASSWORD 'pw'))
LAYOUT(FLAT()) LIFETIME(0)
SETTINGS(readonly = 0);
SELECT 'readonly change', dictGet('readonly_change', 'ro', 1);

CREATE DICTIONARY filters (k UInt64, v String) PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'filtered' DB '${CLICKHOUSE_DATABASE}' USER '${USER}' PASSWORD 'pw'))
LAYOUT(FLAT()) LIFETIME(0)
SETTINGS(additional_table_filters = ${FILTERS});
SELECT 'filters', dictHas('filters', 1), dictHas('filters', 2);

CREATE DICTIONARY own_readonly (k UInt64, v String) PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'filtered' DB '${CLICKHOUSE_DATABASE}' USER '${USER}' PASSWORD 'pw'))
LAYOUT(FLAT()) LIFETIME(0)
SETTINGS(readonly = 1, additional_table_filters = ${FILTERS});
SELECT 'own readonly', dictHas('own_readonly', 1), dictHas('own_readonly', 2);

CREATE DICTIONARY profile_change (k UInt64, mem String, met String) PRIMARY KEY k
SOURCE(CLICKHOUSE(QUERY '${QUERY}'))
LAYOUT(FLAT()) LIFETIME(0)
SETTINGS(profile = '${PROFILE}', max_execution_time = 3600);
SELECT 'profile change', dictGet('profile_change', 'met', 1);

CREATE TABLE partitioned (k UInt64, v String) ENGINE = MergeTree PARTITION BY k ORDER BY k SETTINGS max_partitions_to_read = 1;
INSERT INTO partitioned VALUES (1, 'a'), (2, 'b');
CREATE DICTIONARY unchanged_value (k UInt64, v String) PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'partitioned' DB '${CLICKHOUSE_DATABASE}'))
LAYOUT(FLAT()) LIFETIME(0)
SETTINGS(max_partitions_to_read = -1);
SELECT 'unchanged value', dictGet('unchanged_value', 'v', 2);

CREATE DICTIONARY invalid_value (k UInt64, mem String, met String) PRIMARY KEY k
SOURCE(CLICKHOUSE(QUERY '${QUERY}' USER '${USER}' PASSWORD 'pw'))
LAYOUT(FLAT()) LIFETIME(0)
SETTINGS(max_execution_time = 'abc');
"

${CLICKHOUSE_CLIENT} -m -q "
SET throw_on_unknown_storage_setting = 0, send_logs_level = 'error';
CREATE DICTIONARY unknown_name (k UInt64, mem String, met String) PRIMARY KEY k
SOURCE(CLICKHOUSE(QUERY '${QUERY}' USER '${USER}' PASSWORD 'pw'))
LAYOUT(FLAT()) LIFETIME(0)
SETTINGS(unknown_setting_05998 = 1, max_execution_time = 5);
SELECT 'unknown name', dictGet('unknown_name', 'met', 1);
DROP DICTIONARY unknown_name;
"

${CLICKHOUSE_CLIENT} -m -q "
CREATE DICTIONARY readonly_filters (k UInt64, v String) PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'filtered' DB '${CLICKHOUSE_DATABASE}' USER '${READONLY_USER}' PASSWORD 'pw'))
LAYOUT(FLAT()) LIFETIME(0)
SETTINGS(additional_table_filters = ${FILTERS});
SELECT dictHas('readonly_filters', 2);
" 2>&1 | grep -o -m1 'READONLY'

${CLICKHOUSE_CLIENT} -m -q "
CREATE DICTIONARY const_filters (k UInt64, v String) PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'filtered' DB '${CLICKHOUSE_DATABASE}' USER '${CONST_USER}' PASSWORD 'pw'))
LAYOUT(FLAT()) LIFETIME(0)
SETTINGS(additional_table_filters = ${FILTERS});
SELECT dictHas('const_filters', 2);
" 2>&1 | grep -o -m1 'should not be changed'

${CLICKHOUSE_CLIENT} -m -q "
CREATE DICTIONARY profile_filters (k UInt64, v String) PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'filtered' DB '${CLICKHOUSE_DATABASE}'))
LAYOUT(FLAT()) LIFETIME(0)
SETTINGS(profile = '${READONLY_PROFILE}', additional_table_filters = ${FILTERS});
SELECT dictHas('profile_filters', 2);
" 2>&1 | grep -o -m1 'do not allow its source user to change them'

${CLICKHOUSE_CLIENT} -q "SELECT dictGet('invalid_value', 'met', 1)" 2>&1 | grep -o -m1 'CANNOT_PARSE_NUMBER'

${CLICKHOUSE_CLIENT} -m -q "
DROP DICTIONARY above_max;
DROP DICTIONARY within;
DROP DICTIONARY for_readonly;
DROP DICTIONARY readonly_change;
DROP DICTIONARY filters;
DROP DICTIONARY own_readonly;
DROP DICTIONARY IF EXISTS readonly_filters;
DROP DICTIONARY IF EXISTS const_filters;
DROP DICTIONARY IF EXISTS profile_filters;
DROP DICTIONARY profile_change;
DROP DICTIONARY invalid_value;
DROP DICTIONARY unchanged_value;
DROP TABLE filtered;
DROP TABLE partitioned;
DROP USER ${USER}, ${READONLY_USER}, ${CONST_USER};
DROP SETTINGS PROFILE ${PROFILE}, ${READONLY_PROFILE};
"
