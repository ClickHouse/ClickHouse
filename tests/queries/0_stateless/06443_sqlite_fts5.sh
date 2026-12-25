#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: requires the SQLite library.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

DB_PATH=$(mktemp "${CLICKHOUSE_TMP}/sqlite_fts5_XXXXXX.db")
trap 'rm -f "${DB_PATH}"' EXIT

sqlite3 "${DB_PATH}" <<'SQL'
CREATE VIRTUAL TABLE documents USING fts5(title, body);
INSERT INTO documents VALUES ('First', 'SQLite full text search'), ('Second', 'ClickHouse analytics');
SQL

${CLICKHOUSE_LOCAL} --query "
    SELECT 'Table function';
    SELECT * FROM sqlite('${DB_PATH}', 'documents') ORDER BY title;

    SELECT 'Full-text query';
    SELECT title FROM sqlite('${DB_PATH}', query('SELECT title FROM documents WHERE documents MATCH ''sqlite'''));

    SELECT 'Table engine';
    CREATE TABLE fts5_table (title String, body String) ENGINE = SQLite('${DB_PATH}', 'documents');
    SELECT title, body FROM fts5_table ORDER BY title;

    SELECT 'Database engine';
    CREATE DATABASE fts5_database ENGINE = SQLite('${DB_PATH}');
    SELECT * FROM fts5_database.documents ORDER BY title;

    SELECT 'File format';
    SELECT * FROM file('${DB_PATH}', 'SQLite') ORDER BY title
        SETTINGS input_format_sqlite_table_name = 'documents';
"
