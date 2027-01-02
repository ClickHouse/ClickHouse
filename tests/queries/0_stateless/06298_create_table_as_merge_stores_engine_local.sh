#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table created `AS merge(...)` by an older server keeps the table function. The server does not support the
# full-definition `ATTACH` that makes such a table, so the block runs in clickhouse-local.
$CLICKHOUSE_LOCAL --queries-file /dev/stdin <<'EOF'
CREATE DATABASE d ENGINE = Atomic;
USE d;
CREATE TABLE src_1 (x UInt8) ENGINE = Memory;
CREATE TABLE src_2 (x UInt8) ENGINE = Memory;
INSERT INTO src_1 VALUES (1);
INSERT INTO src_2 VALUES (2);
CREATE TABLE ttl_src (d Date, x UInt8 TTL d + INTERVAL 1 DAY) ENGINE = MergeTree ORDER BY d;
SET enable_subcolumn_codecs = 1;
CREATE TABLE codec_src (p Tuple(a UInt8), CODEC p.a (ZSTD)) ENGINE = MergeTree ORDER BY tuple();

-- A full `ATTACH` is not a new definition, so the table keeps the table function. It needs no `UUID` in a `Memory` database.
CREATE DATABASE old ENGINE = Memory;
ATTACH TABLE old.t_old (x UInt8) AS merge(currentDatabase(), '^src_');
ATTACH TABLE old.t_old_ttl (d Date, x UInt8 TTL d + INTERVAL 1 DAY) AS merge(currentDatabase(), '^ttl_src$');
ATTACH TABLE old.t_old_codec (p Tuple(a UInt8), CODEC p.a (ZSTD)) AS merge(currentDatabase(), '^codec_src$');

-- A table created `AS` an old `AS merge(...)` table inherits the table function, and is stored as a `Merge` table.
-- The copy drops the column `TTL` and subcolumn codecs it copies.
USE old;
CREATE TABLE d.t_copy AS t_old;
CREATE TABLE d.t_copy_ttl AS t_old_ttl;
CREATE TABLE d.t_copy_codec AS t_old_codec;
USE d;

SELECT database, name, engine, create_table_query
FROM system.tables WHERE database = 'old' OR (database = 'd' AND name LIKE 't\_%') ORDER BY database, name;

SELECT 't_old', count() FROM old.t_old;
SELECT 't_copy', count() FROM t_copy;
DETACH TABLE t_copy;
ATTACH TABLE t_copy;
SELECT 't_copy', count() FROM t_copy;
EOF
