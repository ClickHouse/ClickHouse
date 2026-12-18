#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: `ATTACH TABLE ... FROM` is not supported there.

# The blocks in the files of the `Set` and `Join` tables carry their own types, and the tables used to load them as
# they were. A set and a join choose how to read the keys by the types of the table, so a block with a key of
# another type was read as if it had the type of the table. Now such a file is rejected.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE}"

function cleanup()
{
    rm -rf "$DIR"
}

trap cleanup EXIT

# The files of a table are blocks in the Native format, compressed, and the table loads them only if there is a `tmp` directory.
mkdir -p "$DIR/set_other_type/tmp" "$DIR/join_other_type/tmp" "$DIR/set_same_type/tmp" "$DIR/join_same_type/tmp"

$CLICKHOUSE_LOCAL -q "SELECT toUInt64(4000000) AS k FROM numbers(3) FORMAT Native" | $CLICKHOUSE_COMPRESSOR > "$DIR/set_other_type/1.bin"
$CLICKHOUSE_LOCAL -q "SELECT toUInt64(4000000) AS k, toUInt64(1) AS v FROM numbers(3) FORMAT Native" | $CLICKHOUSE_COMPRESSOR > "$DIR/join_other_type/1.bin"
$CLICKHOUSE_LOCAL -q "SELECT 'abc' AS k FORMAT Native" | $CLICKHOUSE_COMPRESSOR > "$DIR/set_same_type/1.bin"
$CLICKHOUSE_LOCAL -q "SELECT 'abc' AS k, toUInt64(1) AS v FORMAT Native" | $CLICKHOUSE_COMPRESSOR > "$DIR/join_same_type/1.bin"

# clickhouse-local attaches the files. Its data path is in the same directory, so that the files move within one
# file system.
$CLICKHOUSE_LOCAL --path "$DIR/local" -m <<EOF
CREATE DATABASE d ENGINE = Memory;
USE d;
SELECT 'Another type of the key';
ATTACH TABLE set_other_type FROM '$DIR/set_other_type' (k String) ENGINE = Set; -- { serverError TYPE_MISMATCH }
ATTACH TABLE join_other_type FROM '$DIR/join_other_type' (k String, v UInt64) ENGINE = Join(ANY, LEFT, k); -- { serverError TYPE_MISMATCH }

SELECT 'The type of the table';
ATTACH TABLE set_same_type FROM '$DIR/set_same_type' (k String) ENGINE = Set;
SELECT 'abc' IN set_same_type, 'x' IN set_same_type;
ATTACH TABLE join_same_type FROM '$DIR/join_same_type' (k String, v UInt64) ENGINE = Join(ANY, LEFT, k);
SELECT k, v FROM join_same_type;
SELECT joinGet(join_same_type, 'v', 'abc');
EOF
