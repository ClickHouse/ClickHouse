#!/usr/bin/env bash
# A Buffer flush writes as the user who inserted the rows. A write the flush is denied, by a privilege of the user or of
# the definer of a view, drops the batch with an error logged, instead of retrying it forever.
# https://github.com/ClickHouse/clickhouse-private/issues/87440

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# A write that skips a failing view with `materialized_views_ignore_errors` logs a warning for it; errors are still shown.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=error
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
protected_db="protected_05813_${CLICKHOUSE_DATABASE}"
user="u_05813_${CLICKHOUSE_DATABASE}"
definer_ok="u_05813_definer_ok_${CLICKHOUSE_DATABASE}"
definer_no="u_05813_definer_no_${CLICKHOUSE_DATABASE}"
shard_user="u_05813_shard_${CLICKHOUSE_DATABASE}"
nc="nc_05813_${CLICKHOUSE_DATABASE}"

run_user() { ${CLICKHOUSE_CLIENT} --user "${user}" "$@"; }
run_shard_user() { ${CLICKHOUSE_CLIENT} --user "${shard_user}" "$@"; }
denied() { if "$@" 2>&1 | grep -q "ACCESS_DENIED"; then echo "OK"; else echo "UNEXPECTED"; fi; }

${CLICKHOUSE_CLIENT} --multiquery <<EOF
DROP DATABASE IF EXISTS ${protected_db};
CREATE DATABASE ${protected_db};
CREATE TABLE ${protected_db}.t (s String) ENGINE = MergeTree ORDER BY s;
DROP USER IF EXISTS ${user}, ${definer_ok}, ${definer_no}, ${shard_user};
CREATE USER ${user};
CREATE USER ${definer_ok}, ${definer_no};
GRANT INSERT, SELECT, OPTIMIZE ON ${db}.* TO ${user};
-- A table named without a database is not looked up in the default database of the user.
CREATE USER ${shard_user} DEFAULT DATABASE ${protected_db};
GRANT INSERT ON ${db}.* TO ${shard_user};
EOF

echo "## The local shard of a Distributed destination"
${CLICKHOUSE_CLIENT} --multiquery <<EOF
CREATE TABLE ${db}.dist (s String) ENGINE = Distributed(test_shard_localhost, ${protected_db}, t);
CREATE TABLE ${db}.dist_buf (s String) ENGINE = Buffer(${db}, dist, 1, 3600, 3600, 1000000, 1000000, 1000000000, 1000000000);
EOF
run_user --query "INSERT INTO ${db}.dist_buf SETTINGS async_insert = 0 VALUES ('dist')"
${CLICKHOUSE_CLIENT} --query "OPTIMIZE TABLE ${db}.dist_buf" 2>/dev/null
# Counts the rows left in the buffer and those in the table of the shard: on this branch, `count()` over a buffer of a
# `Distributed` table returns a row for each.
echo -n "dropped, not written:       "
${CLICKHOUSE_CLIENT} --query "
    SELECT (SELECT total_rows FROM system.tables WHERE database = '${db}' AND name = 'dist_buf') + (SELECT count() FROM ${protected_db}.t)"
${CLICKHOUSE_CLIENT} --query "GRANT INSERT ON ${protected_db}.t TO ${user}"
run_user --query "INSERT INTO ${db}.dist_buf SETTINGS async_insert = 0 VALUES ('dist')"
${CLICKHOUSE_CLIENT} --query "OPTIMIZE TABLE ${db}.dist_buf"
echo -n "written once allowed:       "; ${CLICKHOUSE_CLIENT} --query "SELECT groupArray(s) FROM ${protected_db}.t"
${CLICKHOUSE_CLIENT} --query "REVOKE INSERT ON ${protected_db}.t FROM ${user}"

echo "## The table of a local shard that the user may write only in the columns the Distributed sends"
${CLICKHOUSE_CLIENT} --multiquery <<EOF
CREATE TABLE ${protected_db}.cols (s String, extra String DEFAULT 'x') ENGINE = MergeTree ORDER BY s;
GRANT INSERT(s) ON ${protected_db}.cols TO ${user};
CREATE TABLE ${db}.dist_cols (s String) ENGINE = Distributed(test_shard_localhost, ${protected_db}, cols);
CREATE TABLE ${db}.dist_cols_buf (s String) ENGINE = Buffer(${db}, dist_cols, 1, 3600, 3600, 1000000, 1000000, 1000000000, 1000000000);
EOF
run_user --query "INSERT INTO ${db}.dist_cols_buf SETTINGS async_insert = 0 VALUES ('cols')"
${CLICKHOUSE_CLIENT} --query "OPTIMIZE TABLE ${db}.dist_cols_buf"
echo -n "written:                    "; ${CLICKHOUSE_CLIENT} --query "SELECT groupArray((s, extra)) FROM ${protected_db}.cols"

echo "## The local shard of a Distributed destination naming its table without a database"
# A flush has no current database, whatever the default database of the user: it cannot resolve the table.
${CLICKHOUSE_CLIENT} --multiquery <<EOF
CREATE TABLE ${protected_db}.t_nodb (s String) ENGINE = MergeTree ORDER BY s;
GRANT INSERT ON ${protected_db}.t_nodb TO ${shard_user};
CREATE TABLE ${db}.dist_nodb (s String) ENGINE = Distributed(test_shard_localhost, '', t_nodb);
CREATE TABLE ${db}.dist_nodb_buf (s String) ENGINE = Buffer(${db}, dist_nodb, 1, 3600, 3600, 1000000, 1000000, 1000000000, 1000000000);
EOF
run_shard_user --query "INSERT INTO ${db}.dist_nodb_buf SETTINGS async_insert = 0 VALUES ('nodb')"
echo -n "flush fails:                "
if ${CLICKHOUSE_CLIENT} --query "OPTIMIZE TABLE ${db}.dist_nodb_buf" 2>&1 | grep -q "UNKNOWN_DATABASE"; then echo "OK"; else echo "UNEXPECTED"; fi
# A read of a buffer reads its destination too; `total_rows` counts only the rows buffered in it, as a `Distributed`
# destination reports none.
echo -n "retained:                   "
${CLICKHOUSE_CLIENT} --query "SELECT total_rows FROM system.tables WHERE database = '${db}' AND name = 'dist_nodb_buf'"
echo -n "not in the user's database: "; ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ${protected_db}.t_nodb"

echo "## A materialized view on the destination writes with the rights of its definer"
${CLICKHOUSE_CLIENT} --multiquery <<EOF
CREATE TABLE ${db}.src_ok (s String) ENGINE = MergeTree ORDER BY s;
CREATE TABLE ${db}.src_no (s String) ENGINE = MergeTree ORDER BY s;
CREATE TABLE ${protected_db}.mv_ok_dst (s String) ENGINE = MergeTree ORDER BY s;
CREATE TABLE ${protected_db}.mv_no_dst (s String) ENGINE = MergeTree ORDER BY s;
GRANT SELECT ON ${db}.src_ok TO ${definer_ok};
GRANT INSERT ON ${protected_db}.mv_ok_dst TO ${definer_ok};
GRANT SELECT ON ${db}.src_no TO ${definer_no};
CREATE MATERIALIZED VIEW ${db}.mv_ok TO ${protected_db}.mv_ok_dst DEFINER = ${definer_ok} SQL SECURITY DEFINER AS SELECT s FROM ${db}.src_ok;
CREATE MATERIALIZED VIEW ${db}.mv_no TO ${protected_db}.mv_no_dst DEFINER = ${definer_no} SQL SECURITY DEFINER AS SELECT s FROM ${db}.src_no;
CREATE TABLE ${db}.buf_ok (s String) ENGINE = Buffer(${db}, src_ok, 1, 3600, 3600, 1000000, 1000000, 1000000000, 1000000000);
CREATE TABLE ${db}.buf_no (s String) ENGINE = Buffer(${db}, src_no, 1, 3600, 3600, 1000000, 1000000, 1000000000, 1000000000);
EOF
# The user may write to neither target, but needs to only when the definer may not, as for a direct insert.
run_user --query "INSERT INTO ${db}.buf_ok SETTINGS async_insert = 0 VALUES ('mv')"
${CLICKHOUSE_CLIENT} --query "OPTIMIZE TABLE ${db}.buf_ok"
echo -n "written by the view:        "; ${CLICKHOUSE_CLIENT} --query "SELECT groupArray(s) FROM ${protected_db}.mv_ok_dst"
echo -n "direct insert denied:       "; denied run_user --query "INSERT INTO ${db}.src_no SETTINGS async_insert = 0 VALUES ('mv')"
run_user --query "INSERT INTO ${db}.buf_no SETTINGS async_insert = 0 VALUES ('mv')"
${CLICKHOUSE_CLIENT} --query "OPTIMIZE TABLE ${db}.buf_no" 2>/dev/null
echo -n "denied by the definer:      "; ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ${db}.buf_no"
# `materialized_views_ignore_errors` in the profile of the user lets a direct insert skip the denied view, but not the
# flush, which runs with the settings of the buffer profile.
ignore_user="u_05813_ignore_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CLIENT} --multiquery <<EOF
DROP USER IF EXISTS ${ignore_user};
CREATE USER ${ignore_user} SETTINGS materialized_views_ignore_errors = 1;
GRANT INSERT ON ${db}.* TO ${ignore_user};
CREATE TABLE ${db}.buf_ignore (s String) ENGINE = Buffer(${db}, src_no, 1, 3600, 3600, 1000000, 1000000, 1000000000, 1000000000);
EOF
${CLICKHOUSE_CLIENT} --user "${ignore_user}" --query "INSERT INTO ${db}.src_no SETTINGS async_insert = 0 VALUES ('direct')"
${CLICKHOUSE_CLIENT} --user "${ignore_user}" --query "INSERT INTO ${db}.buf_ignore SETTINGS async_insert = 0 VALUES ('buffered')"
${CLICKHOUSE_CLIENT} --query "OPTIMIZE TABLE ${db}.buf_ignore" 2>/dev/null
echo -n "direct insert skips view:   "; ${CLICKHOUSE_CLIENT} --query "SELECT groupArray(s) FROM ${db}.src_no"
# `total_rows` of a buffer counts the rows of its destination too.
echo -n "flush denied, dropped:      "
${CLICKHOUSE_CLIENT} --query "
    SELECT (SELECT total_rows FROM system.tables WHERE database = '${db}' AND name = 'buf_ignore') - (SELECT count() FROM ${db}.src_no)"
echo -n "view target untouched:      "; ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ${protected_db}.mv_no_dst"

echo "## A privilege lost before the flush"
${CLICKHOUSE_CLIENT} --multiquery <<EOF
CREATE TABLE ${db}.lost_buf (s String) ENGINE = Buffer(${protected_db}, t, 1, 3600, 3600, 1000000, 1000000, 1000000000, 1000000000);
GRANT INSERT ON ${protected_db}.t TO ${user};
EOF
run_user --query "INSERT INTO ${db}.lost_buf SETTINGS async_insert = 0 VALUES ('lost')"
${CLICKHOUSE_CLIENT} --query "REVOKE INSERT ON ${protected_db}.t FROM ${user}"
# The flush of the user's own OPTIMIZE succeeds without writing the batch, and the client gets the error logged for it.
out=$(run_user --query "OPTIMIZE TABLE ${db}.lost_buf" 2>&1)
rc=$?
echo -n "flush succeeds:             "; [ "${rc}" -eq 0 ] && echo "OK" || echo "UNEXPECTED"
echo -n "error logged:               "; echo "${out}" | grep -q "<Error>.*writing them was denied" && echo "OK" || echo "UNEXPECTED"
echo -n "not written:                "; ${CLICKHOUSE_CLIENT} --query "SELECT countIf(s = 'lost') FROM ${protected_db}.t"
echo -n "dropped:                    "; ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ${db}.lost_buf WHERE s = 'lost'"

echo "## A flush rejects AI functions"
${CLICKHOUSE_CLIENT} --multiquery <<EOF
DROP NAMED COLLECTION IF EXISTS ${nc};
CREATE NAMED COLLECTION ${nc} AS provider = 'openai', endpoint = 'http://localhost:1/v1/chat/completions', api_key = 'fake-key';
CREATE TABLE ${db}.ai_dst (x String, CONSTRAINT c CHECK aiFilter(x, 'c', map('credentials', '${nc}', 'model', 'm'))) ENGINE = MergeTree ORDER BY x;
CREATE TABLE ${db}.ai_buf (x String) ENGINE = Buffer(${db}, ai_dst, 1, 3600, 3600, 1000000, 1000000, 1000000000, 1000000000);
INSERT INTO ${db}.ai_buf SETTINGS async_insert = 0 VALUES ('a');
EOF
${CLICKHOUSE_CLIENT} --query "OPTIMIZE TABLE ${db}.ai_buf" 2>/dev/null
echo -n "dropped:                    "; ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ${db}.ai_buf"

${CLICKHOUSE_CLIENT} --multiquery <<EOF
DROP TABLE ${db}.mv_ok;
DROP TABLE ${db}.mv_no;
DROP USER ${user}, ${definer_ok}, ${definer_no}, ${ignore_user}, ${shard_user};
DROP NAMED COLLECTION ${nc};
DROP DATABASE ${protected_db};
EOF
