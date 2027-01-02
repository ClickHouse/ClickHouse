#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: a refreshable view with a non-replicated target is refused on a Replicated database

# The `additional_table_filters` of the session or of the `INSERT` are not applied to the inserted rows that a materialized view reads.
# A filter on the source in the `SETTINGS` of the view's own query, and the caller's filters on other tables, still apply.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_06505_${CLICKHOUSE_DATABASE}"
profile="profile_06505_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
    -- The flush context of an asynchronous insert has no current database, so short table names do not match in it.
    SET async_insert = 0;

    CREATE TABLE dst (name String, n UInt64) ENGINE = MergeTree ORDER BY (name, n);
    CREATE TABLE a (n UInt64) ENGINE = MergeTree ORDER BY n;
    CREATE TABLE b (n UInt64) ENGINE = MergeTree ORDER BY n;
    CREATE TABLE o (n UInt64) ENGINE = MergeTree ORDER BY n;
    INSERT INTO a VALUES (1), (2), (3);
    INSERT INTO b VALUES (1), (2), (3);
    INSERT INTO o VALUES (1), (2), (3);
    CREATE VIEW v AS SELECT n FROM a;

    CREATE MATERIALIZED VIEW mv_plain TO dst AS SELECT 'plain' AS name, n FROM a;
    CREATE MATERIALIZED VIEW mv_own TO dst AS SELECT 'own filter' AS name, n FROM a SETTINGS additional_table_filters = {'a': 'n != 2'};
    CREATE MATERIALIZED VIEW mv_own_same TO dst AS SELECT 'own filters, the same as in the insert' AS name, n FROM a
        SETTINGS additional_table_filters = {'a': 'n != 2', 'b': 'n != 3', 'o': 'n != 3'};
    CREATE MATERIALIZED VIEW mv_own_subquery TO dst AS SELECT 'own filter in a subquery' AS name, n
        FROM (SELECT n FROM a SETTINGS additional_table_filters = {'a': 'n != 3'});
    CREATE MATERIALIZED VIEW mv_own_reset TO dst AS SELECT 'own filter reset in a subquery' AS name, n
        FROM (SELECT n FROM a SETTINGS additional_table_filters = DEFAULT) SETTINGS additional_table_filters = {'a': 'n != 3'};
    -- The same scalar subquery with and without the view's own filter, in both orders of analysis.
    CREATE MATERIALIZED VIEW mv_own_scalar_first TO dst AS SELECT 'scalar with own filter, then without' AS name, f.c * 10 + p.c AS n FROM a
        CROSS JOIN (SELECT (SELECT count() FROM a) AS c SETTINGS additional_table_filters = {'a': 'n != 2'}) AS f
        CROSS JOIN (SELECT (SELECT count() FROM a) AS c) AS p;
    CREATE MATERIALIZED VIEW mv_own_scalar_last TO dst AS SELECT 'scalar without own filter, then with' AS name, p.c * 10 + f.c AS n FROM a
        CROSS JOIN (SELECT (SELECT count() FROM a) AS c) AS p
        CROSS JOIN (SELECT (SELECT count() FROM a) AS c SETTINGS additional_table_filters = {'a': 'n != 2'}) AS f;
    -- An array does not become a literal: it is looked up by the name of the scalar when the query runs.
    CREATE MATERIALIZED VIEW mv_own_scalar_array TO dst AS SELECT 'array scalar without own filter, then with' AS name, p.c * 10 + f.c AS n FROM a
        CROSS JOIN (SELECT countIf(has((SELECT groupArray(n) FROM a), number)) AS c FROM numbers(4)) AS p
        CROSS JOIN (SELECT countIf(has((SELECT groupArray(n) FROM a), number)) AS c FROM numbers(4) SETTINGS additional_table_filters = {'a': 'n != 2'}) AS f;
    CREATE MATERIALIZED VIEW mv_other TO dst AS SELECT 'filter on another table' AS name, n FROM a WHERE n IN (SELECT n FROM o);
    CREATE MATERIALIZED VIEW mv_view TO dst AS SELECT 'source read through a view' AS name, n * 10 + (n IN (SELECT n FROM v)) AS n FROM a;
    CREATE MATERIALIZED VIEW mv_none TO dst SQL SECURITY NONE AS SELECT 'security none' AS name, n FROM a;
    CREATE MATERIALIZED VIEW mv_definer TO dst DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT 'security definer' AS name, n FROM a;
    CREATE MATERIALIZED VIEW mv_chain TO b AS SELECT n FROM a;
    CREATE MATERIALIZED VIEW mv_chain_plain TO dst AS SELECT 'chain' AS name, n FROM b;
    CREATE MATERIALIZED VIEW mv_chain_source TO dst AS SELECT 'chain, filter on the first source' AS name, n FROM b WHERE n IN (SELECT n FROM a);

    INSERT INTO a SETTINGS additional_table_filters = {'a': 'n != 2', 'b': 'n != 3', 'o': 'n != 3'} VALUES (1), (2), (3);

    CREATE TABLE a_select (n UInt64) ENGINE = MergeTree ORDER BY n;
    INSERT INTO a_select VALUES (1), (2), (3);
    CREATE MATERIALIZED VIEW mv_select TO dst AS SELECT 'insert select' AS name, n FROM a_select;
    INSERT INTO a_select SELECT n + 10 FROM a_select SETTINGS additional_table_filters = {'a_select': 'n != 2 AND n != 13'};

    CREATE TABLE a_full_name (n UInt64) ENGINE = MergeTree ORDER BY n;
    CREATE MATERIALIZED VIEW mv_full_name TO dst AS SELECT 'full table name' AS name, n FROM a_full_name;
    INSERT INTO a_full_name SETTINGS additional_table_filters = {'$CLICKHOUSE_DATABASE.a_full_name': 'n != 2'} VALUES (1), (2), (3);

    CREATE TABLE a_session (n UInt64) ENGINE = MergeTree ORDER BY n;
    CREATE MATERIALIZED VIEW mv_session TO dst AS SELECT 'session' AS name, n FROM a_session;
    SET additional_table_filters = {'a_session': 'n != 2'};
    INSERT INTO a_session VALUES (1), (2), (3);
    SET additional_table_filters = DEFAULT;

    -- The inserter's profile pins its filters with CONST: the view cannot set other ones.
    CREATE TABLE a_const (n UInt64) ENGINE = MergeTree ORDER BY n;
    CREATE MATERIALIZED VIEW mv_const TO dst AS SELECT 'const, same own filter' AS name, n FROM a_const
        SETTINGS additional_table_filters = {'a_const': 'n != 2'};
    CREATE MATERIALIZED VIEW mv_const_other TO dst AS SELECT 'const, other own filter' AS name, n FROM a_const
        SETTINGS additional_table_filters = {'a_const': 'n != 1'};
    DROP USER IF EXISTS $user;
    CREATE USER $user SETTINGS additional_table_filters = '{''a_const'': ''n != 2''}' CONST;
    GRANT SELECT, INSERT ON a_const TO $user;
    EXECUTE AS $user INSERT INTO a_const SELECT number + 1 FROM numbers(3);

    -- The view's own filter comes from a settings profile and equals the filter of the insert. A profile without filters sets none.
    DROP SETTINGS PROFILE IF EXISTS ${profile}, ${profile}_other;
    CREATE SETTINGS PROFILE ${profile} SETTINGS additional_table_filters = '{''a_profile'': ''n != 2''}';
    CREATE SETTINGS PROFILE ${profile}_other SETTINGS max_block_size = 1000;
    CREATE TABLE a_profile (n UInt64) ENGINE = MergeTree ORDER BY n;
"

# Over HTTP, because the client applies the settings of the view's query itself and does not know the profiles.
$CLICKHOUSE_CURL -sS "$CLICKHOUSE_URL" -d "CREATE MATERIALIZED VIEW mv_profile TO dst
    AS SELECT 'profile, the same filter as in the insert' AS name, n FROM a_profile SETTINGS profile = '${profile}'"
$CLICKHOUSE_CURL -sS "$CLICKHOUSE_URL" -d "CREATE MATERIALIZED VIEW mv_profile_other TO dst
    AS SELECT 'profile without filters' AS name, n FROM a_profile SETTINGS profile = '${profile}_other'"

$CLICKHOUSE_CLIENT -q "
    SET async_insert = 0;
    INSERT INTO a_profile SETTINGS additional_table_filters = {'a_profile': 'n != 2'} VALUES (1), (2), (3);

    -- A refreshable view that appends to the source of a materialized view, and one that reads its target.
    CREATE TABLE a_refresh (n UInt64) ENGINE = MergeTree ORDER BY n;
    CREATE MATERIALIZED VIEW mv_refresh TO dst AS SELECT 'refreshable' AS name, n FROM a_refresh;
    CREATE MATERIALIZED VIEW rmv_append REFRESH EVERY 1 YEAR APPEND TO a_refresh EMPTY
        AS SELECT 2 AS n SETTINGS additional_table_filters = {'a_refresh': 'n != 2'};
    CREATE MATERIALIZED VIEW rmv_read REFRESH EVERY 1 YEAR APPEND TO dst EMPTY
        AS SELECT 'refreshable reading the target' AS name, n FROM dst WHERE dst.name = 'plain' SETTINGS additional_table_filters = {'dst': 'n != 3'};
    SYSTEM REFRESH VIEW rmv_append;
    SYSTEM WAIT VIEW rmv_append;
    SYSTEM REFRESH VIEW rmv_read;
    SYSTEM WAIT VIEW rmv_read;

    SELECT name, arraySort(groupArray(n)) FROM dst GROUP BY name ORDER BY name;

    DROP TABLE rmv_read;
    DROP TABLE rmv_append;
    -- The stress test skips some DROPs, and the server cannot load a view whose settings profile was dropped.
    DROP TABLE mv_profile, mv_profile_other SETTINGS ignore_drop_queries_probability = 0;
    DROP TABLE mv_plain, mv_own, mv_own_same, mv_own_subquery, mv_own_reset, mv_own_scalar_first, mv_own_scalar_last, mv_own_scalar_array, mv_other,
        mv_view, mv_none, mv_definer, mv_chain, mv_chain_plain, mv_chain_source, mv_select, mv_full_name, mv_session, mv_const, mv_const_other, mv_refresh, v;
    DROP TABLE a, b, o, a_select, a_full_name, a_session, a_const, a_profile, a_refresh, dst;
    DROP USER $user;
    DROP SETTINGS PROFILE ${profile}, ${profile}_other;
"
