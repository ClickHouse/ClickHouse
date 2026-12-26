#!/usr/bin/env bash

# `ATTACH DATABASE ... SETTINGS disk = ...` of a database whose tables another server created on a writable disk:
# the table UUIDs are known only from the metadata files on that disk.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

work_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${work_dir}"
mkdir -p "${work_dir}"

DB_UUID='ebb90338-2610-4000-8000-000000000203'
# The database disk holds the metadata files only, so the table parts go to a second shared disk.
DB_DISK="disk(name = 'db_disk', type = 'local', path = '${work_dir}/db_disk/')"
DATA_DISK="disk(name = 'data_disk', type = 'local', path = '${work_dir}/data_disk/')"

# The first server creates the database, two tables, and detaches one of them permanently.
${CLICKHOUSE_LOCAL} --path "${work_dir}/a" --multiquery "
CREATE DATABASE db UUID '${DB_UUID}' ENGINE = Atomic SETTINGS disk = ${DB_DISK};
CREATE TABLE db.t (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS disk = ${DATA_DISK};
INSERT INTO db.t VALUES (1), (2), (3);
CREATE TABLE db.t2 (y UInt64) ENGINE = MergeTree ORDER BY y SETTINGS disk = ${DATA_DISK};
INSERT INTO db.t2 VALUES (10);
DETACH TABLE db.t2 PERMANENTLY;
" -- --custom_local_disks_base_directory="${work_dir}/" < /dev/null

# A CREATE with the UUID of the database stored on the disk is refused, like on the server's database disk.
${CLICKHOUSE_LOCAL} --path "${work_dir}/c" --query "
CREATE DATABASE db UUID '${DB_UUID}' ENGINE = Atomic SETTINGS disk = ${DB_DISK}
" -- --custom_local_disks_base_directory="${work_dir}/" < /dev/null 2>&1 | grep -o -m1 'DATABASE_ALREADY_EXISTS'

# The second server attaches the database from the disk.
${CLICKHOUSE_LOCAL} --path "${work_dir}/b" --multiquery "
ATTACH DATABASE db UUID '${DB_UUID}' ENGINE = Atomic SETTINGS disk = ${DB_DISK};
SELECT name FROM system.tables WHERE database = 'db' ORDER BY name;
SELECT sum(x) FROM db.t;
ATTACH TABLE db.t2;
SELECT sum(y) FROM db.t2;
INSERT INTO db.t VALUES (4);
SELECT sum(x) FROM db.t;
DETACH DATABASE db;
ATTACH DATABASE db UUID '${DB_UUID}' ENGINE = Atomic SETTINGS disk = ${DB_DISK};
SELECT sum(x) FROM db.t;
" -- --custom_local_disks_base_directory="${work_dir}/" < /dev/null

rm -rf "${work_dir}"
