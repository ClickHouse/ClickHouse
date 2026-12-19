#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh


# A table whose stored definition has an EPHEMERAL column named like a virtual column (refused by CREATE since a later
# version) still loads on startup and on `ATTACH DATABASE`. The stored definition is emulated by renaming the column in the metadata file.

dir="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "${dir:?}"
mkdir -p "${dir}"
trap 'rm -rf "${dir:?}"' EXIT

$CLICKHOUSE_LOCAL --path "${dir}" -q "
    CREATE DATABASE d ENGINE = Atomic;
    CREATE TABLE d.t (x UInt64, y UInt64 EPHEMERAL 0) ENGINE = MergeTree ORDER BY x;
    INSERT INTO d.t (x) VALUES (7)"
sed -i 's/`y` UInt64 EPHEMERAL 0/`_part_offset` UInt64 EPHEMERAL 0/' "${dir}/metadata/d/t.sql"
grep -c '_part_offset' "${dir}/metadata/d/t.sql"

$CLICKHOUSE_LOCAL --path "${dir}" -q "
    SELECT x FROM d.t;
    DETACH DATABASE d;
    ATTACH DATABASE d;
    SELECT x FROM d.t"
