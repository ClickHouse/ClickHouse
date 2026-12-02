#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh


# A table whose stored definition has an EPHEMERAL column named like a virtual column (refused by CREATE since a later
# version) still loads on startup. The stored definition is emulated by renaming the column in the metadata file.

dir="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "${dir:?}"
mkdir -p "${dir}"
trap 'rm -rf "${dir:?}"' EXIT

$CLICKHOUSE_LOCAL --path "${dir}" -q "
    CREATE TABLE t (x UInt64, y UInt64 EPHEMERAL 0) ENGINE = MergeTree ORDER BY x;
    INSERT INTO t (x) VALUES (7)"
sed -i 's/`y` UInt64 EPHEMERAL 0/`_part_offset` UInt64 EPHEMERAL 0/' "${dir}/metadata/default/t.sql"
grep -c '_part_offset' "${dir}/metadata/default/t.sql"

$CLICKHOUSE_LOCAL --path "${dir}" -q "SELECT x FROM t"
