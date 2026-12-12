#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: the tables are created from a named collection, which exists only on the
# server that ran CREATE NAMED COLLECTION.

# A header value given through the named-collection keys of `URL`, `url`, `urlCluster` and the `HTTP`
# dictionary source is a secret, like a value of `headers(...)`: SHOW CREATE, system.tables, EXPLAIN and
# the query log must hide it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

NC="nc_${CLICKHOUSE_TEST_UNIQUE_NAME}"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} --multiquery --query "
        DROP TABLE IF EXISTS t_quoted;
        DROP TABLE IF EXISTS t_indexed;
        DROP TABLE IF EXISTS t_bare;
        DROP TABLE IF EXISTS t_expr;
        DROP TABLE IF EXISTS t_alias;
        DROP DICTIONARY IF EXISTS d_dotted;
        DROP DICTIONARY IF EXISTS d_indexed;
        DROP NAMED COLLECTION IF EXISTS ${NC};
    "
}
trap cleanup EXIT
cleanup

# Nothing listens on port 1: no statement below reads from the URL.
${CLICKHOUSE_CLIENT} --log_queries=1 --multiquery --query "
    CREATE NAMED COLLECTION ${NC} AS url = 'http://127.0.0.1:1/x.csv', format = 'CSV';
    CREATE TABLE t_quoted (x UInt8) ENGINE = URL(${NC}, \`headers.header.name\` = 'Authorization', \`headers.header.value\` = 'Bearer SEKRIT_QUOTED');
    CREATE TABLE t_indexed (x UInt8) ENGINE = URL(${NC}, 'headers.header[0].name' = 'Authorization', 'headers.header[0].value' = 'SEKRIT_INDEXED');
    CREATE TABLE t_bare (x UInt8) ENGINE = URL(${NC}, headers.header.name = 'X-Token', headers.header.value = 'SEKRIT_BARE', structure = 'x UInt8');
    CREATE TABLE t_expr (x UInt8) ENGINE = URL(${NC}, \`headers.header.name\` = 'Authorization', \`headers.header.value\` = concat('Bearer ', 'SEKRIT_EXPR'));
    CREATE DICTIONARY d_dotted (k UInt64, v String) PRIMARY KEY k
    SOURCE(HTTP(NAME ${NC} \`headers.header.value\` 'SEKRIT_DICT')) LAYOUT(FLAT()) LIFETIME(0);
    CREATE DICTIONARY d_indexed (k UInt64, v String) PRIMARY KEY k
    SOURCE(HTTP(NAME ${NC} \`headers.header.name\` 'X-Token' \`headers.header[0].value\` 'SEKRIT_DICT_INDEXED' \`headers.header[1].value\` 'SEKRIT_DICT_SECOND')) LAYOUT(FLAT()) LIFETIME(0);
"

echo 'SHOW CREATE TABLE'
for t in t_quoted t_indexed t_bare t_expr; do
    ${CLICKHOUSE_CLIENT} --query "SHOW CREATE TABLE $t SETTINGS format_display_secrets_in_show_and_select = 0" | sed "s/${NC}/nc/"
done

echo 'SHOW CREATE DICTIONARY'
for d in d_dotted d_indexed; do
    ${CLICKHOUSE_CLIENT} --query "SHOW CREATE DICTIONARY $d SETTINGS format_display_secrets_in_show_and_select = 0" | sed "s/${NC}/nc/"
done

echo 'system.tables'
${CLICKHOUSE_CLIENT} --query "
    SELECT name, if(engine = 'Dictionary', create_table_query, engine_full) FROM system.tables WHERE database = currentDatabase() ORDER BY name
    SETTINGS format_display_secrets_in_show_and_select = 0" | sed "s/${NC}/nc/"

# A key that only contains a header key is not one: the collection rejects it.
echo 'other header keys'
for key in 'headers.header[0].value[0]' '.headers.header[0].value' 'headers.header[0].value.child' '\\headers.header[0].value' 'headers.header[0].name.headers.header[0].value'; do
    ${CLICKHOUSE_CLIENT} --query "CREATE TABLE t_alias (x UInt8) ENGINE = URL(${NC}, 'headers.header[0].name' = 'X-A', '$key' = 'REJECTED')" 2>&1 \
        | grep -o -m1 'Unexpected key'
done

# The function forms, unresolved (run_passes = 0), so the URL is never accessed.
# Each row: the number of dump lines with the plain value and with a hidden one.
echo 'EXPLAIN QUERY TREE'
${CLICKHOUSE_CLIENT} --log_queries=1 --multiquery --query "
    SET format_display_secrets_in_show_and_select = 0;
    SELECT countIf(explain LIKE concat('%SEK', 'RIT%')), countIf(explain LIKE '%[HIDDEN]%')
    FROM (EXPLAIN QUERY TREE run_passes = 0 SELECT * FROM url(${NC}, \`headers.header.name\` = 'Authorization', \`headers.header.value\` = 'SEKRIT_URL', structure = 'x UInt8'));
    SELECT countIf(explain LIKE concat('%SEK', 'RIT%')), countIf(explain LIKE '%[HIDDEN]%')
    FROM (EXPLAIN QUERY TREE run_passes = 0 SELECT * FROM urlCluster('test_shard_localhost', ${NC}, 'headers.header[1].name' = 'Authorization', 'headers.header[1].value' = 'SEKRIT_CLUSTER', structure = 'x UInt8'));
"

# The query log keeps the statements masked. The needle is built by concat, so this check does not match itself.
echo 'query_log'
${CLICKHOUSE_CLIENT} --multiquery --query "
    SYSTEM FLUSH LOGS query_log;
    SELECT countIf(position(query, concat('SEK', 'RIT')) > 0), countIf(position(query, 'headers.header') > 0) > 0
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday();
"
