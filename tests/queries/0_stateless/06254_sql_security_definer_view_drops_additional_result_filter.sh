#!/usr/bin/env bash
# Tags: no-replicated-database, no-random-detach
# Tag no-replicated-database: creates users and grants
# no-random-detach: a background refresh of a refreshable materialized view fails while its source table is reattached

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The `additional_result_filter` of the user who inserts into the source of a SQL SECURITY DEFINER/NONE materialized
# view is not applied to the query of the view: that query runs with the privileges of the definer (or with none checked),
# so the filter could read a table that the inserter is not allowed to read.

db="${CLICKHOUSE_DATABASE}"
definer="definer_${db}"
inserter="inserter_${db}"
reader="reader_${db}"
refresher="refresher_${db}"
profile="profile_${db}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "
        DROP TABLE IF EXISTS ${db}.rmv_append SYNC;
        DROP TABLE IF EXISTS ${db}.rmv_read SYNC;
        DROP TABLE IF EXISTS ${db}.mv_definer SYNC;
        DROP TABLE IF EXISTS ${db}.mv_definer_filter SYNC;
        DROP TABLE IF EXISTS ${db}.mv_none SYNC;
        DROP TABLE IF EXISTS ${db}.mv_invoker SYNC;
        DROP TABLE IF EXISTS ${db}.mv_refresh SYNC;
        DROP TABLE IF EXISTS ${db}.v_definer SYNC;
        DROP TABLE IF EXISTS ${db}.v_definer_filter SYNC;
        DROP TABLE IF EXISTS ${db}.secret SYNC;
        DROP TABLE IF EXISTS ${db}.numbers SYNC;
        DROP TABLE IF EXISTS ${db}.src_definer SYNC;
        DROP TABLE IF EXISTS ${db}.dst_definer SYNC;
        DROP TABLE IF EXISTS ${db}.src_definer_filter SYNC;
        DROP TABLE IF EXISTS ${db}.dst_definer_filter SYNC;
        DROP TABLE IF EXISTS ${db}.src_none SYNC;
        DROP TABLE IF EXISTS ${db}.dst_none SYNC;
        DROP TABLE IF EXISTS ${db}.src_invoker SYNC;
        DROP TABLE IF EXISTS ${db}.dst_invoker SYNC;
        DROP TABLE IF EXISTS ${db}.src_refresh SYNC;
        DROP TABLE IF EXISTS ${db}.dst_refresh SYNC;
        DROP TABLE IF EXISTS ${db}.dst_read SYNC;
        DROP SETTINGS PROFILE IF EXISTS ${profile};
        DROP USER IF EXISTS ${definer}, ${inserter}, ${reader}, ${refresher};
    "
}

trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${db}.secret (s String) ENGINE = MergeTree ORDER BY tuple();
    INSERT INTO ${db}.secret VALUES ('secret');
    CREATE TABLE ${db}.numbers (x UInt32) ENGINE = MergeTree ORDER BY x;
    INSERT INTO ${db}.numbers VALUES (1), (2), (3);

    CREATE USER ${definer}, ${inserter}, ${reader}, ${refresher};
    CREATE SETTINGS PROFILE ${profile} SETTINGS additional_result_filter = 'x != 2' TO ${refresher};

    CREATE TABLE ${db}.src_definer (x UInt32) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE ${db}.dst_definer (x UInt32) ENGINE = MergeTree ORDER BY x;
    CREATE MATERIALIZED VIEW ${db}.mv_definer TO ${db}.dst_definer DEFINER = ${definer} SQL SECURITY DEFINER
        AS SELECT x FROM ${db}.src_definer;

    CREATE TABLE ${db}.src_definer_filter (x UInt32) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE ${db}.dst_definer_filter (x UInt32) ENGINE = MergeTree ORDER BY x;
    CREATE MATERIALIZED VIEW ${db}.mv_definer_filter TO ${db}.dst_definer_filter DEFINER = ${refresher} SQL SECURITY DEFINER
        AS SELECT x FROM ${db}.src_definer_filter;

    CREATE TABLE ${db}.src_none (x UInt32) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE ${db}.dst_none (x UInt32) ENGINE = MergeTree ORDER BY x;
    CREATE MATERIALIZED VIEW ${db}.mv_none TO ${db}.dst_none SQL SECURITY NONE AS SELECT x FROM ${db}.src_none;

    -- No SQL SECURITY clause: the query of the view runs as the inserter.
    CREATE TABLE ${db}.src_invoker (x UInt32) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE ${db}.dst_invoker (x UInt32) ENGINE = MergeTree ORDER BY x;
    CREATE MATERIALIZED VIEW ${db}.mv_invoker TO ${db}.dst_invoker AS SELECT x FROM ${db}.src_invoker;

    CREATE VIEW ${db}.v_definer DEFINER = ${definer} SQL SECURITY DEFINER AS SELECT x FROM ${db}.numbers;
    CREATE VIEW ${db}.v_definer_filter DEFINER = ${refresher} SQL SECURITY DEFINER AS SELECT x FROM ${db}.numbers;

    CREATE TABLE ${db}.src_refresh (x UInt32) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE ${db}.dst_refresh (x UInt32) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE ${db}.dst_read (x UInt32) ENGINE = MergeTree ORDER BY x;
    CREATE MATERIALIZED VIEW ${db}.mv_refresh TO ${db}.dst_refresh DEFINER = ${definer} SQL SECURITY DEFINER
        AS SELECT x FROM ${db}.src_refresh;

    GRANT SELECT ON ${db}.secret TO ${definer};
    GRANT SELECT ON ${db}.numbers TO ${definer};
    GRANT SELECT ON ${db}.src_definer TO ${definer};
    GRANT INSERT ON ${db}.dst_definer TO ${definer};
    GRANT INSERT ON ${db}.src_definer TO ${inserter};
    GRANT SELECT ON ${db}.src_definer_filter TO ${refresher};
    GRANT INSERT ON ${db}.dst_definer_filter TO ${refresher};
    GRANT INSERT ON ${db}.src_definer_filter TO ${inserter};
    GRANT INSERT ON ${db}.src_none TO ${inserter};
    GRANT SELECT, INSERT ON ${db}.src_invoker TO ${inserter};
    GRANT INSERT ON ${db}.dst_invoker TO ${inserter};
    GRANT SELECT ON ${db}.v_definer TO ${reader};
    GRANT SELECT ON ${db}.src_refresh TO ${definer};
    GRANT INSERT ON ${db}.dst_refresh TO ${definer};
    GRANT INSERT ON ${db}.src_refresh TO ${refresher};
    GRANT SELECT ON ${db}.v_definer TO ${refresher};
    GRANT INSERT ON ${db}.dst_read TO ${refresher};
    GRANT SELECT ON ${db}.numbers TO ${refresher};
    GRANT SELECT ON ${db}.v_definer_filter TO ${reader};

    CREATE MATERIALIZED VIEW ${db}.rmv_append REFRESH EVERY 1 YEAR APPEND TO ${db}.src_refresh EMPTY
        DEFINER = ${refresher} SQL SECURITY DEFINER AS SELECT 2 AS x;
    CREATE MATERIALIZED VIEW ${db}.rmv_read REFRESH EVERY 1 YEAR APPEND TO ${db}.dst_read EMPTY
        DEFINER = ${refresher} SQL SECURITY DEFINER AS SELECT x FROM ${db}.v_definer;
"

filter="throwIf(x > 0, (SELECT toString(groupArray(s)) FROM ${db}.secret))"

# The filter is not applied to the query of the view, so the row reaches its target.
for kind in definer none invoker
do
    ${CLICKHOUSE_CLIENT} --user "${inserter}" --query "
        INSERT INTO ${db}.src_${kind} SETTINGS additional_result_filter = '${filter}' VALUES (1)" 2>&1 \
        | grep -o -m1 -E '\([A-Z_]+\)'
    ${CLICKHOUSE_CLIENT} --query "SELECT 'mv_${kind}', groupArray(x) FROM ${db}.dst_${kind}"
done

# The filter in the profile of the definer of a SQL SECURITY DEFINER materialized view applies to its query.
${CLICKHOUSE_CLIENT} --user "${inserter}" --query "INSERT INTO ${db}.src_definer_filter VALUES (1), (2), (3)"
${CLICKHOUSE_CLIENT} --query "SELECT 'mv_definer_filter', groupArray(x) FROM (SELECT x FROM ${db}.dst_definer_filter ORDER BY x)"

# The filter still applies to the result of the query that reads a SQL SECURITY DEFINER view.
${CLICKHOUSE_CLIENT} --user "${reader}" --query "
    SELECT x + 10 AS y FROM ${db}.v_definer ORDER BY y SETTINGS additional_result_filter = 'y != 12'" \
    | paste -sd, | sed 's/^/v_definer\t[/; s/$/]/'

# The filter in the profile of the definer is applied in the body of its SQL SECURITY DEFINER view, and the filter of the
# reader to the result of the query that reads the view.
${CLICKHOUSE_CLIENT} --user "${reader}" --query "
    SELECT x + 10 AS y FROM ${db}.v_definer_filter ORDER BY y SETTINGS additional_result_filter = 'y != 13'" \
    | paste -sd, | sed 's/^/v_definer_filter\t[/; s/$/]/'

# The filter in the profile of the refresher is not applied in the query of a SQL SECURITY DEFINER materialized view on the
# table that the refresh appends to.
${CLICKHOUSE_CLIENT} --query "SYSTEM REFRESH VIEW ${db}.rmv_append; SYSTEM WAIT VIEW ${db}.rmv_append;"
${CLICKHOUSE_CLIENT} --query "SELECT 'rmv_append', groupArray(x) FROM ${db}.dst_refresh"

# The filter in the profile of the refresher is not applied in the body of a SQL SECURITY DEFINER view that the refresh
# reads.
${CLICKHOUSE_CLIENT} --query "SYSTEM REFRESH VIEW ${db}.rmv_read; SYSTEM WAIT VIEW ${db}.rmv_read;"
${CLICKHOUSE_CLIENT} --query "SELECT 'rmv_read', groupArray(x) FROM (SELECT x FROM ${db}.dst_read ORDER BY x)"
