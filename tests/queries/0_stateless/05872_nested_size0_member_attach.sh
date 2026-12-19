#!/usr/bin/env bash
# With shared offsets a Nested member named `size0` takes the name of the group's array sizes, so it is
# rejected on every fresh definition. `CREATE` and `ALTER` are covered in 04936; this checks that an
# explicit `ATTACH` with a structure is rejected too. A table loaded from existing metadata at server
# start is not a fresh definition and still attaches (with an error logged), so the server comes up after
# an upgrade; that path is not reproducible in a stateless test.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The server does not support an `ATTACH` with a structure, so it runs in clickhouse-local.
$CLICKHOUSE_LOCAL --queries-file /dev/stdin <<'EOF'
SET allow_deprecated_database_ordinary = 1;

-- A full ATTACH with a structure needs a UUID in an Atomic database, so use an Ordinary one.
CREATE DATABASE d ENGINE = Ordinary;

ATTACH TABLE d.t_wide (`n.size0` Array(UInt64), `n.x` Array(String))
ENGINE = MergeTree ORDER BY tuple() SETTINGS min_bytes_for_wide_part = 0; -- { serverError BAD_ARGUMENTS }
ATTACH TABLE d.t_compact (`n.size0` Array(UInt64), `n.x` Array(String))
ENGINE = MergeTree ORDER BY tuple() SETTINGS min_bytes_for_wide_part = '10G'; -- { serverError BAD_ARGUMENTS }
EOF
