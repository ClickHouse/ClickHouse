#!/usr/bin/env bash
# A streaming read of a `Memory` table with an empty cursor carries no position: it starts from the first block, as without a cursor.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./streaming.lib
. "$CUR_DIR"/streaming.lib

$STREAMING_CLIENT -q "
    CREATE TABLE src_explicit (v UInt64) ENGINE = Memory;
    INSERT INTO src_explicit VALUES (1);
    INSERT INTO src_explicit VALUES (2);
    SELECT v FROM src_explicit STREAM BOUNDED CURSOR {} ORDER BY v;
    DROP TABLE src_explicit;
"
