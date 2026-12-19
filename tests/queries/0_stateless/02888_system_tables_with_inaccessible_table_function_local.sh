#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table created `AS merge(...)` by an older server is a proxy over the table function. The server does not support
# the full-definition `ATTACH` that makes such a table, so the block runs in clickhouse-local.
$CLICKHOUSE_LOCAL --queries-file /dev/stdin <<'EOF'
CREATE DATABASE d ENGINE = Atomic;
USE d;
CREATE DATABASE old ENGINE = Memory;

-- Once the table function is resolved, the nested storage answers again.
CREATE TABLE mem (x UInt64) ENGINE = Memory;
INSERT INTO mem SELECT number FROM numbers(5);
ATTACH TABLE old.tablefunc08 (x UInt64) AS merge(currentDatabase(), '^mem$');
SELECT total_rows,
       total_bytes = (SELECT total_bytes FROM system.tables WHERE database = 'd' AND name = 'mem')
    FROM system.tables WHERE database = 'old' AND name = 'tablefunc08';
SELECT count() FROM old.tablefunc08;
SELECT total_rows,
       total_bytes = (SELECT total_bytes FROM system.tables WHERE database = 'd' AND name = 'mem')
    FROM system.tables WHERE database = 'old' AND name = 'tablefunc08';

-- A never resolved proxy reports an unknown row count, so the emptiness interlock no longer
-- refuses it. Only the proxy's own name goes away; the rows it would have read are untouched.
ATTACH TABLE old.tablefunc10 (x UInt64) AS merge(currentDatabase(), '^mem$');
-- ignore_drop_queries_probability = 0: the stress runner sets it, and because this table stores no
-- data on disk a rewritten DROP becomes a TRUNCATE that resolves the table function.
DROP TABLE IF EMPTY old.tablefunc10 SETTINGS ignore_drop_queries_probability = 0;
SELECT count() FROM system.tables WHERE database = 'old' AND name = 'tablefunc10';
SELECT count() FROM mem;

-- The column sizes of a resolved proxy come from the nested storage. Only a wide part tracks them
-- per column, so a compact one would report zero either way.
CREATE TABLE sizes_src (x String) ENGINE = MergeTree ORDER BY x
    SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO sizes_src SELECT toString(number) FROM numbers(10000);
SELECT data_compressed_bytes > 0 FROM system.columns WHERE database = 'd' AND table = 'sizes_src';
ATTACH TABLE old.tablefunc11 (x String) AS merge(currentDatabase(), '^sizes_src$');
SELECT data_compressed_bytes > 0 FROM system.columns WHERE database = 'old' AND table = 'tablefunc11';
SELECT count() FROM old.tablefunc11;
SELECT (data_compressed_bytes, data_uncompressed_bytes, marks_bytes)
     = (SELECT (data_compressed_bytes, data_uncompressed_bytes, marks_bytes) FROM system.columns
        WHERE database = 'd' AND table = 'sizes_src' AND name = 'x')
    FROM system.columns WHERE database = 'old' AND table = 'tablefunc11';
EOF
