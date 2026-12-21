#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Lightweight updates are not supported for a table with a column named like a virtual column that patch parts use,
# but the patch parts that already exist are still applied. Here such a column comes from a full-definition `ATTACH`.
# The server does not support an `ATTACH` with a structure, so it runs in clickhouse-local.
$CLICKHOUSE_LOCAL --queries-file /dev/stdin <<'EOF'
SET enable_lightweight_update = 1;
SET apply_patch_parts = 1;
SET allow_reserved_column_names = 1;
SET allow_deprecated_database_ordinary = 1;

-- A full ATTACH with a structure needs a UUID in an Atomic database, so use an Ordinary one.
CREATE DATABASE d ENGINE = Ordinary;

CREATE TABLE d.t (k UInt32, x UInt32) ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v1';
INSERT INTO d.t VALUES (1, 100), (2, 200);
UPDATE d.t SET x = 999 WHERE k = 2;
DETACH TABLE d.t;
ATTACH TABLE d.t (k UInt32, x UInt32, _part String) ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v1';
SELECT k, x FROM d.t ORDER BY k;
EOF
