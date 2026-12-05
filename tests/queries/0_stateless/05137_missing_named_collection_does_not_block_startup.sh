#!/usr/bin/env bash
# `clickhouse local` replays the metadata of its `--path` through the same loader as the server,
# so re-entering it on one directory is a restart.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

STORE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$STORE"

$CLICKHOUSE_LOCAL --path "$STORE" --multiline -q "
CREATE NAMED COLLECTION nc_x AS url = 'http://127.0.0.1:1/none', format = 'TSV';
CREATE TABLE t_x (n UInt32) ENGINE = URL(nc_x);
SET check_named_collection_dependencies = 0;
DROP NAMED COLLECTION nc_x;
"

# The database still loads, and the table is listed as a stand-in for the storage that cannot be
# built. `data_paths` and `metadata_version` reach that storage, so they are the columns that must
# not abort the scan.
$CLICKHOUSE_LOCAL --path "$STORE" -q "SELECT name, engine, data_paths, metadata_version FROM system.tables WHERE database = currentDatabase()"

$CLICKHOUSE_LOCAL --path "$STORE" -q "SELECT name, type, data_compressed_bytes FROM system.columns WHERE database = currentDatabase() AND table = 't_x'"

# Reading the table reports the missing collection itself, not a load job that failed around it,
# so the first line of the error must be the collection error and not a wrapper of it.
$CLICKHOUSE_LOCAL --path "$STORE" -q "SELECT * FROM t_x" 2>&1 \
    | grep -m1 '^Code: 669' | grep -o -m1 'NAMED_COLLECTION_DOESNT_EXIST'

rm -rf "$STORE"

# A refreshable view looks at its target when it starts up, so a view over such a table must not
# fail the load either. Its refreshes wait for the collection instead.
$CLICKHOUSE_LOCAL --path "$STORE" --multiline -q "
CREATE NAMED COLLECTION nc_y AS url = 'http://127.0.0.1:1/none', format = 'TSV';
CREATE TABLE t_y (n UInt32) ENGINE = URL(nc_y);
CREATE MATERIALIZED VIEW mv_y REFRESH EVERY 10 YEAR APPEND TO t_y EMPTY AS SELECT toUInt32(1) AS n;
SET check_named_collection_dependencies = 0;
DROP NAMED COLLECTION nc_y;
"

$CLICKHOUSE_LOCAL --path "$STORE" --multiline -q "
SELECT name, engine FROM system.tables WHERE database = currentDatabase() ORDER BY name;
SELECT view, startsWith(exception, 'Refreshes wait until') FROM system.view_refreshes WHERE database = currentDatabase();
"

# The wait is retried every second. A collection that is back but still cannot build the table
# (`format = 'auto'` has to read the unreachable URL) keeps it waiting, and fixing it resumes the view.
# Every attempt to build the table, both reads and the view's retries, registers it as a dependent
# of the collection, so the `DROP` is refused and lists it once. `clickhouse local` persists no refresh
# schedule, so the resumed view refreshes, which cannot reach the URL either: the wait reports that.
$CLICKHOUSE_LOCAL --path "$STORE" --http_max_tries 1 --max_execution_time 60 --ignore-error --multiline -q "
CREATE NAMED COLLECTION nc_y AS url = 'http://127.0.0.1:1/none', format = 'auto';
SELECT * FROM t_y;
SELECT * FROM t_y;
SELECT sleep(3) FORMAT Null;
SELECT view, status, startsWith(exception, 'Refreshes wait until') FROM system.view_refreshes WHERE database = currentDatabase();
DROP NAMED COLLECTION nc_y;
ALTER NAMED COLLECTION nc_y SET format = 'TSV';
SYSTEM WAIT VIEW mv_y;
" 2> "$STORE.err"
grep -o 'used by tables: [^(]*' "$STORE.err" | grep -o 't_y' | wc -l
grep -o -m1 'REFRESH_FAILED' "$STORE.err"

rm -rf "$STORE" "$STORE.err"
