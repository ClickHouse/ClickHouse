#!/usr/bin/env bash
# After `SET profile`, `clickhouse-client` must not replay settings changed before it,
# or it silently overrides writable profiles and fails against READONLY/CONST ones.
# https://github.com/ClickHouse/ClickHouse/issues/140026

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WRITABLE="profile_writable_$CLICKHOUSE_DATABASE"
CONST_P="profile_const_$CLICKHOUSE_DATABASE"
CUSTOM_P="profile_custom_$CLICKHOUSE_DATABASE"

$CLICKHOUSE_CLIENT -m -q "
DROP SETTINGS PROFILE IF EXISTS $WRITABLE, $CONST_P, $CUSTOM_P;
CREATE SETTINGS PROFILE $WRITABLE SETTINGS max_threads = 2;
CREATE SETTINGS PROFILE $CONST_P SETTINGS max_threads = 2 READONLY;
CREATE SETTINGS PROFILE $CUSTOM_P SETTINGS SQL_profile_test = 10 CONST;
"

# Writable profile after explicit SET
$CLICKHOUSE_CLIENT -m -q "
SET max_threads = 1;
SET profile = '$WRITABLE';
SELECT 'writable', value FROM system.settings WHERE name = 'max_threads';
"

# READONLY profile after explicit SET
$CLICKHOUSE_CLIENT -m -q "
SET max_threads = 1;
SET profile = '$CONST_P';
SELECT 'readonly', value FROM system.settings WHERE name = 'max_threads';
"

# Same SET statement: setting before profile is cleared, setting after profile stays
$CLICKHOUSE_CLIENT -m -q "
SET max_threads = 1, profile = '$WRITABLE';
SELECT 'before_in_same_set', value FROM system.settings WHERE name = 'max_threads';
SET profile = '$WRITABLE', max_threads = 3;
SELECT 'after_in_same_set', value FROM system.settings WHERE name = 'max_threads';
"

# Custom setting before a CONST profile is not replayed
$CLICKHOUSE_CLIENT -m -q "
SET SQL_profile_test = 1;
SET profile = '$CUSTOM_P';
SELECT 'custom_const', getSetting('SQL_profile_test');
"

# Setting changed after SET profile still applies
$CLICKHOUSE_CLIENT -m -q "
SET max_threads = 1;
SET profile = '$WRITABLE';
SET max_threads = 4;
SELECT 'after_profile', value FROM system.settings WHERE name = 'max_threads';
"

$CLICKHOUSE_CLIENT -q "DROP SETTINGS PROFILE $WRITABLE, $CONST_P, $CUSTOM_P"
