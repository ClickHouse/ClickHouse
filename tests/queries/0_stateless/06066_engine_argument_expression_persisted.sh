#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs the SQLite table engine and the sqlite3 tool

# A SQLite (with a query(...) source), MSSQL, YTsaurus or FileLog table stores the value that an expression argument had
# at CREATE, because ATTACH and a restart load the stored definition again. Only the SQLite and FileLog tables open
# their source when they are created.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="${CLICKHOUSE_TMP}/06066.sqlite3"
DATA="${CLICKHOUSE_TMP}/06066_data"
FILES="${CLICKHOUSE_TMP}/06066_files"
rm -rf "$DB" "$DATA" "$FILES"
mkdir -p "$DATA" "$FILES/logs_a"
echo a > "$FILES/logs_a/f.csv"

sqlite3 "$DB" 'CREATE TABLE a(x INTEGER); INSERT INTO a VALUES (1); CREATE TABLE b(x INTEGER); INSERT INTO b VALUES (2);'

# A relative FileLog path is resolved against the current directory here.
(cd "$FILES" && ${CLICKHOUSE_LOCAL} --path "$DATA" -n -q "
SET use_hive_partitioning = 1, enable_mssql = 1, enable_ytsaurus_table_engine = 1, enable_ytsaurus_table_function = 1;

CREATE TABLE t_sqlite_query (x Int32) ENGINE = SQLite('${DB}', query(if(getSetting('use_hive_partitioning'), 'SELECT x FROM a', 'SELECT x FROM b')));
CREATE TABLE t_mssql (x UInt8) ENGINE = MSSQL('127.0.0.1:1433', 'd', if(getSetting('use_hive_partitioning'), 'a', 'b'), 'u', concat('SEC', 'RET1'));
CREATE TABLE t_mssql_query (x UInt8) ENGINE = MSSQL('127.0.0.1:1433', 'd', query(concat('SELECT x FROM ', if(getSetting('use_hive_partitioning'), 'a', 'b'))), 'u', 'p');
CREATE TABLE t_ytsaurus (x UInt8) ENGINE = YTsaurus('http://localhost:8000', if(getSetting('use_hive_partitioning'), '//tmp/a', '//tmp/b'), concat('SEC', 'RET2'));
CREATE TABLE t_filelog (s String) ENGINE = FileLog(concat('logs_', 'a'), concat('CS', 'V'));

-- Literals, identifiers and a subquery stay as written.
CREATE TABLE t_sqlite_subquery (x Int32) ENGINE = SQLite('${DB}', (SELECT x FROM a));
CREATE TABLE t_mssql_identifier (x UInt8) ENGINE = MSSQL('127.0.0.1:1433', d, a, 'u', 'p');

-- The table function path is not changed: a view keeps the arguments of ytsaurus(...) as written.
CREATE VIEW v_ytsaurus AS SELECT * FROM ytsaurus('http://localhost:8000', if(getSetting('use_hive_partitioning'), '//tmp/a', '//tmp/b'), 'tok', 'x UInt8');

SELECT 'create', x FROM t_sqlite_query;
DETACH TABLE t_sqlite_query;
SET use_hive_partitioning = 0;
ATTACH TABLE t_sqlite_query;
SELECT 'attach', x FROM t_sqlite_query;

SELECT name, replaceOne(engine_full, '${DB}', '<db>') FROM system.tables
WHERE database = currentDatabase() AND name LIKE 't\_%' ORDER BY name FORMAT TSV;
SELECT create_table_query FROM system.tables WHERE database = currentDatabase() AND name = 'v_ytsaurus';

SELECT 'secrets shown', count() FROM system.tables
WHERE database = currentDatabase() AND create_table_query LIKE '%' || 'SEC' || 'RET' || '%';
")

rm -rf "$DB" "$DATA" "$FILES"
