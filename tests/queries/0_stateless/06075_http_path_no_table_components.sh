#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# URL path forms of the HTTP interface that name no table. The path form is
# `/database/table[.format[.compression]]`, with optional hive-style `/name=value/` filter
# components; `http_allow_database_as_path`, `http_allow_table_as_file` and
# `http_allow_filters_as_path` (documented in src/Core/Settings.cpp, all on by default since
# 26.10) say which of the three kinds a component may become, and each gates only its own kind.
# A path that contributes no component at all must leave the request exactly as it would be at
# the root URL.

BASE_URL="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}"
DB="${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} -q "CREATE TABLE ${DB}.s (a String) ENGINE = Memory AS SELECT arrayJoin(['one', 'two', 'three'])"

# The handler of tests/config/config.d/http_url_prefix.xml is mounted at `/api/v1` and strips the
# prefix before the remainder is interpreted as a path. A remainder of only slashes splits into no
# components at all, so it names neither a database nor a table nor a filter: the request has to
# answer the `?query=` parameter in full, exactly as at the root URL, and not filter it or
# re-target it at a table whose name is empty.
echo "-- a remainder of '/' after the handler prefix contributes nothing"
${CLICKHOUSE_CURL} -sS "${BASE_URL}/api/v1/?query=SELECT+count()+FROM+${DB}.s"
echo "-- a remainder of '//' contributes nothing either"
${CLICKHOUSE_CURL} -sS "${BASE_URL}/api/v1//?query=SELECT+count()+FROM+${DB}.s"

# `http_allow_filters_as_path` decides whether a `name=value` component is a filter. While it is on,
# `/<db>/a=two/s` is the database, the filter `a = 'two'` and the table `s`. With it off the very
# same component is an ordinary path component, so the path carries two database components and
# names no table at all - which is reported as UNKNOWN_TABLE, i.e. HTTP 404 "not found" rather than
# 400 "malformed request".
echo "-- 'a=two' is a filter while http_allow_filters_as_path is on"
${CLICKHOUSE_CURL} -sS "${BASE_URL}/${DB}/a=two/s"
echo "-- with the setting off it is an ordinary component and the path names no table"
${CLICKHOUSE_CURL} -sS "${BASE_URL}/${DB}/a=two/s?http_allow_filters_as_path=0" | grep -o 'UNKNOWN_TABLE'
${CLICKHOUSE_CURL} -sS -o /dev/null -w '%{http_code}\n' "${BASE_URL}/${DB}/a=two/s?http_allow_filters_as_path=0"

# A path built out of filters only names no database and no table. The filters still apply, as a
# wrapping `WHERE` over the query the request carries in `?query=` (the `filter` setting), and they
# keep applying when the database and the table components are switched off for this request.
echo "-- a path of filters only applies its filter to the query of ?query="
${CLICKHOUSE_CURL} -sS "${BASE_URL}/a=two?query=SELECT+a+FROM+${DB}.s+ORDER+BY+a"
echo "-- and it still does with http_allow_database_as_path and http_allow_table_as_file off"
${CLICKHOUSE_CURL} -sS "${BASE_URL}/a=two?query=SELECT+a+FROM+${DB}.s+ORDER+BY+a&http_allow_database_as_path=0&http_allow_table_as_file=0"
