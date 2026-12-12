#!/usr/bin/env bash
# Tags: no-fasttest

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The 'localtime' and 'utc' modifiers of the SQLite date and time functions convert through the C library.
# SQLite must do it with `localtime_r`: `localtime` is trapped by base/harmful, which terminates the program.

DB="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.sqlite3"
rm -f "$DB"

sqlite3 "$DB" 'CREATE TABLE t (ts INTEGER);'
sqlite3 "$DB" 'INSERT INTO t VALUES (1700000000);'

# The local time depends on the time zone of the environment, so only its length is shown,
# and the conversion back to UTC gives the original time.
${CLICKHOUSE_LOCAL} --query "
SELECT * FROM sqlite('${DB}', query('
    SELECT
        datetime(ts, ''unixepoch'') AS utc,
        length(datetime(ts, ''unixepoch'', ''localtime'')) AS local_length,
        datetime(datetime(ts, ''unixepoch'', ''localtime''), ''utc'') AS round_trip
    FROM t'))
"

rm -f "$DB"
