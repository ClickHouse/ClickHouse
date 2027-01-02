#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: connects to the server's own MySQL protocol port, which the fast test does not open.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The engine arguments are literals: a MySQL table stores them as written and evaluates them again when the
# server attaches it at startup, before `getServerPort` knows any port, so a leftover table would stop the
# server from starting. Both tables are dropped at the end of the test.
MY_HOST="127.0.0.1:${CLICKHOUSE_PORT_MYSQL}"

$CLICKHOUSE_CLIENT <<EOF
-- The MySQL text protocol delivers every value as text, and the MySQL table engine decodes each one with
-- the declared ClickHouse column type. A column declared as a signed integer goes through
-- mysqlxx::Value::getInt -> getIntOrDateTime, which recognises the two MySQL date spellings 'YYYY-MM-DD'
-- and 'YYYY-MM-DD hh:mm:ss' and decodes them in mysqlxx::Value::getDateTimeImpl
-- (src/Common/mysqlxx/Value.cpp); every other text is read as an integer.
-- The contract of that path is stated in src/Common/mysqlxx/mysqlxx/Value.h: "Get signed integer or date
-- or date-time (as unix timestamp according to current time zone)."
-- Declaring a column of a type other than the remote one is documented in
-- docs/reference/engines/table-engines/integrations/mysql.mdx: "Column types may differ from those in the
-- original MySQL table. ClickHouse tries to cast values to the ClickHouse data types."

SET send_logs_level = 'fatal'; -- failed connection tries are ok, if it succeeded after retry.

DROP TABLE IF EXISTS date_text_source;
DROP TABLE IF EXISTS date_text_over_mysql;

CREATE TABLE date_text_source (k UInt8, t String) ENGINE = Memory;

-- Rows 1 to 3 use the 10 character date spelling, rows 4 to 6 the 19 character date-time spelling.
-- A leap day, a year end and the second after midnight are included, so that the month and day digits
-- and the hour, minute and second digits are all read, not only the year.
INSERT INTO date_text_source VALUES (1, '2020-01-02'), (2, '1999-12-31'), (3, '2024-02-29'), (4, '2020-01-02 03:04:05'), (5, '2024-02-29 23:59:58'), (6, '1999-12-31 00:00:01');

CREATE TABLE date_text_over_mysql (k UInt8, t Int64)
ENGINE = MySQL('${MY_HOST}', '${CLICKHOUSE_DATABASE}', 'date_text_source', 'default', '')
SETTINGS connect_timeout = 100, connection_wait_timeout = 100;

-- session_timezone is pinned because the decoded value is the unix timestamp of that wall clock reading in
-- the time zone of the query (DateLUT::instance() reads session_timezone from the query context), and the
-- test runner randomizes that setting. Both time zones below give the same result as
-- toUnixTimestamp(toDateTime(t)) in that time zone, so the values are the documented conversion and not a
-- property of the MySQL transport.
SELECT 'UTC';
SELECT k, t FROM date_text_over_mysql ORDER BY k SETTINGS session_timezone = 'UTC';

-- Asia/Kolkata is +05:30 without daylight saving time for every reading above, so each timestamp is the
-- UTC one minus 19800 seconds.
SELECT 'Asia/Kolkata';
SELECT k, t FROM date_text_over_mysql ORDER BY k SETTINGS session_timezone = 'Asia/Kolkata';

DROP TABLE date_text_over_mysql;
DROP TABLE date_text_source;
EOF
