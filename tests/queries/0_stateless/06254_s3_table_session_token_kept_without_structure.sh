#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: S3

# An `S3` table with six arguments takes the fourth one as the session token. Creating the table and copying it with
# `CREATE TABLE ... AS` must keep it when it is `auto`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_LOCAL -m -q "
    CREATE TABLE source_auto (x UInt8) ENGINE = S3('http://127.0.0.1:1/bucket/data.csv', 'key_id', 'secret', 'auto', 'auto', 'auto');
    CREATE TABLE copied_auto AS source_auto;
    SET format_display_secrets_in_show_and_select = 1;
    SHOW CREATE TABLE source_auto FORMAT TSVRaw;
    SHOW CREATE TABLE copied_auto FORMAT TSVRaw;
" -- --display_secrets_in_show_and_select=1 | grep -oE "^ENGINE = .*"
