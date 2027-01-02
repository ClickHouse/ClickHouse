#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

# Each local process has its own settings profiles and tables.
$CLICKHOUSE_LOCAL --multiquery --query "
    CREATE SETTINGS PROFILE trino_profile SETTINGS enable_trino_dialect = 1, dialect = 'trino';
    CREATE SETTINGS PROFILE normal_profile SETTINGS dialect = 'clickhouse';
    CREATE TABLE results (id UInt8, quotient Float64) ENGINE = Memory;
    SET async_insert = 0, send_table_structure_on_insert_with_inline_data = 1;

    SET profile = 'trino_profile';
    SELECT 5 / 2;
    INSERT INTO results VALUES (1, 5 / 2);
    SET profile = 'normal_profile';
    INSERT INTO results VALUES (2, 5 / 2);

    SELECT id, quotient FROM results ORDER BY id;
"

$CLICKHOUSE_LOCAL --multiquery --query "
    CREATE TABLE results (id UInt8, quotient Float64) ENGINE = Memory;
    SET async_insert = 0, send_table_structure_on_insert_with_inline_data = 1;
    SET enable_trino_dialect = 1;
    SET dialect = 'trino';
    INSERT INTO results VALUES (3, 5 / 2);
    SET dialect = 'clickhouse';
    INSERT INTO results VALUES (4, 5 / 2);
    SELECT id, quotient FROM results ORDER BY id;
"
