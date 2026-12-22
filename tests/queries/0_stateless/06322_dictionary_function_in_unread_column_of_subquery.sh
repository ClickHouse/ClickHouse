#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A SELECT needs no dictGet grant for a dictionary function in a column of a view or a subquery that it does not read,
# and still needs it for every one that it reads.

username="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
definer="definer_${CLICKHOUSE_TEST_UNIQUE_NAME}"

${CLICKHOUSE_CLIENT} -m --query "
    DROP USER IF EXISTS ${username}, ${definer};
    CREATE TABLE src (id UInt64, parent UInt64, v String) ENGINE = Memory;
    INSERT INTO src VALUES (1, 0, 'a'), (2, 1, 'b');
    CREATE DICTIONARY d (id UInt64, parent UInt64 HIERARCHICAL, v String)
    PRIMARY KEY id
    SOURCE(CLICKHOUSE(TABLE 'src' DB '${CLICKHOUSE_DATABASE}'))
    LAYOUT(HASHED())
    LIFETIME(0);
    CREATE TABLE t (id UInt64, x String, al String ALIAS dictGetOrDefault('d', 'v', id, '')) ENGINE = Memory;
    INSERT INTO t (id, x) VALUES (1, 'x1'), (2, 'x2');
    CREATE TABLE plain (id UInt64) ENGINE = Memory;
    INSERT INTO plain VALUES (1), (2);
    CREATE VIEW v AS SELECT id, x, al FROM t;
    CREATE VIEW v2 AS SELECT id, dictGetOrDefault('d', 'v', id, '') AS name FROM plain;
    CREATE VIEW v3 AS SELECT id, dictGetString('d', 'v', id) AS name FROM plain;
    CREATE VIEW v4 AS SELECT id, dictGetHierarchy('d', id) AS h FROM plain;
    CREATE VIEW v5 AS SELECT id, dictGet(d, 'v', id) AS g FROM plain;
    CREATE VIEW v6 AS SELECT dictGetOrDefault('d', 'v', id, '') AS name, id AS uid FROM plain;
    CREATE USER ${username} NOT IDENTIFIED;
    CREATE USER ${definer} NOT IDENTIFIED;
    GRANT SELECT(id, x) ON t TO ${definer};
    GRANT SELECT(id, x) ON v TO ${definer};
    CREATE VIEW vd DEFINER = ${definer} SQL SECURITY DEFINER AS SELECT id, x FROM v;
    GRANT SELECT(id, x) ON t TO ${username};
    GRANT SELECT(id, x) ON v TO ${username};
    GRANT SELECT ON plain TO ${username};
    GRANT SELECT ON v2 TO ${username};
    GRANT SELECT ON v3 TO ${username};
    GRANT SELECT ON v4 TO ${username};
    GRANT SELECT ON v5 TO ${username};
    GRANT SELECT ON v6 TO ${username};
    GRANT SELECT ON vd TO ${username};
"

function as_user()
{
    echo "$1"
    local output
    output=$(${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${username}" --data-binary "$1" 2>&1)
    if grep -q ACCESS_DENIED <<< "${output}"
    then
        echo ACCESS_DENIED
    else
        echo "${output}"
    fi
}

echo "--- not read"
as_user "SELECT id, x FROM v ORDER BY id"
as_user "SELECT id FROM v2 ORDER BY id"
as_user "SELECT id FROM (SELECT id, dictGetOrDefault('d', 'v', id, '') AS n FROM plain) ORDER BY id"
as_user "SELECT id FROM v3 ORDER BY id"
as_user "SELECT id FROM v4 ORDER BY id"
as_user "SELECT id FROM v5 ORDER BY id"
as_user "SELECT id, x FROM vd ORDER BY id"
as_user "SELECT id FROM (SELECT id, dictGet('d', 'v', id) AS n FROM plain) ORDER BY id"
as_user "SELECT id FROM (SELECT p.id, dictGet('d', 'v', p.id) AS n FROM plain AS p) ORDER BY id"
as_user "SELECT id FROM (SELECT dictGet('d', 'v', id) AS n, id FROM plain) ORDER BY id"
as_user "SELECT id FROM (SELECT dictGetOrNull('d', 'v', id) AS n, id FROM plain) ORDER BY id"
as_user "SELECT id FROM (SELECT dictGetHierarchy('d', id) AS n, id FROM plain) ORDER BY id"
as_user "SELECT id FROM (SELECT dictGetString('d', 'v', id) AS n, id FROM plain) ORDER BY id"
as_user "SELECT id FROM (SELECT id, n FROM (SELECT id, dictGet('d', 'v', id) AS n FROM plain)) ORDER BY id"
as_user "SELECT count() FROM v2"
as_user "DESCRIBE (SELECT id FROM v2)"
as_user "SELECT x FROM (SELECT dictGet('d', 'v', id) AS n, id AS x FROM plain) ORDER BY x"
as_user "SELECT uid FROM v6 ORDER BY uid"
as_user "SELECT x FROM (SELECT dictGet('d', 'v', id) AS n, id AS x FROM plain) ORDER BY x SETTINGS analyzer_inline_views = 0"
as_user "SELECT x FROM (SELECT dictGet('d', 'v', id) AS n, id AS x FROM plain) ORDER BY x SETTINGS analyzer_inline_views = 1"

echo "--- read"
as_user "SELECT name FROM v2 ORDER BY id"
as_user "SELECT id FROM v2 WHERE name != '' ORDER BY id"
as_user "SELECT * FROM v2 ORDER BY id"
as_user "SELECT s.n FROM (SELECT id, dictGet('d', 'v', id) AS n FROM plain) AS s ORDER BY s.id"
as_user "SELECT id FROM (SELECT id, dictGet('d', 'v', id) AS n FROM plain ORDER BY n)"
as_user "SELECT id FROM (SELECT DISTINCT id, dictGet('d', 'v', id) AS n FROM plain) ORDER BY id"
as_user "SELECT COLUMNS('id') FROM (SELECT id, dictGet('d', 'v', id) AS n FROM plain) ORDER BY id"
as_user "SELECT count() FROM (SELECT dictGet('d', 'v', id) AS n FROM plain)"
as_user "SELECT id FROM (SELECT id, dictGet('d', 'v', id) AS n FROM plain) NATURAL JOIN (SELECT toUInt64(1) AS id, 'a' AS n)"
as_user "SELECT n + 0 AS a, (SELECT a FROM (SELECT id, dictGet('d', 'v', id) AS n FROM plain WHERE id = 1)) AS b FROM (SELECT 5 AS n)"
as_user "SELECT dictGet('d', 'v', number) FROM numbers(0)"
as_user "DESCRIBE (SELECT name FROM v2)"
as_user "SELECT 1 AS x, x FROM (SELECT dictGet('d', 'v', id) AS n, id AS x FROM plain)"
as_user "SELECT n FROM (SELECT dictGet('d', 'v', id) AS n, id AS x FROM plain) SETTINGS analyzer_inline_views = 1"

${CLICKHOUSE_CLIENT} -m --query "
    GRANT dictGet ON d TO ${username};
    GRANT SELECT(al) ON t TO ${username};
    GRANT SELECT(al) ON v TO ${username};
"

echo "--- granted"
as_user "SELECT name FROM v2 ORDER BY id"
as_user "SELECT id, x, al FROM v ORDER BY id"

echo "--- the rows of a subquery do not change"
file="${CLICKHOUSE_TEST_UNIQUE_NAME}.jsonl"
${CLICKHOUSE_CLIENT} -m --query "
    SELECT count() FROM (SELECT number AS a, arrayJoin([1, 2]) AS b FROM numbers(3));
    SELECT count() FROM (WITH arrayJoin([1, 2]) AS j SELECT number AS a, j AS b FROM numbers(3));
    SELECT count() FROM (SELECT number AS id, unnest([1, 2]) AS x FROM numbers(3));
    SELECT count() FROM (WITH count() AS c SELECT 1 AS a, c AS d FROM numbers(3));
    SELECT count() FROM (SELECT 1 AS a, count() AS c FROM numbers(3));
    SELECT count() FROM (SELECT DISTINCT number % 2 AS a, number AS b FROM numbers(4));
    SELECT a FROM (SELECT number AS a, -number AS b FROM numbers(3) ORDER BY 2) SETTINGS enable_positional_arguments = 1;
    SELECT b FROM (SELECT number AS a, a + 1 AS b FROM numbers(2));
    SELECT count() FROM (SELECT number AS id, number AS k FROM numbers(2)) NATURAL JOIN (SELECT number AS id, number + 1 AS k FROM numbers(2));
    SELECT y FROM (SELECT 1 AS id, 2 AS n) AS s(x, y);
    SELECT id FROM (SELECT number AS id, number AS n FROM numbers(3) ORDER BY COLUMNS(n));
    SELECT s.\`[1, 2]\` FROM (SELECT 3 AS id, [1, 2]) AS s;
    SELECT n + 0 AS a, (SELECT a FROM (SELECT number AS id, number + 100 AS n FROM numbers(1))) AS b FROM (SELECT 5 AS n);
    INSERT INTO FUNCTION file('${file}', 'JSONEachRow', 'a String, b String') SELECT * FROM values(('1', '1'), ('x', '2'), ('3', '3')) SETTINGS engine_file_truncate_on_insert = 1;
    SELECT count() FROM (SELECT a, b FROM file('${file}', 'JSONEachRow', 'a UInt8, b UInt8')) AS s, (SELECT 1 AS b) AS r WHERE r.b = 1 SETTINGS input_format_allow_errors_num = 10;
    SELECT count() FROM (SELECT b FROM (SELECT a, b FROM file('${file}', 'JSONEachRow', 'a UInt8, b UInt8'))) SETTINGS input_format_allow_errors_num = 10;
    SELECT 1 AS b, b FROM (SELECT a, b FROM file('${file}', 'JSONEachRow', 'a UInt8, b UInt8')) SETTINGS input_format_allow_errors_num = 10;
    SELECT bb FROM (SELECT a, b AS bb FROM file('${file}', 'JSONEachRow', 'a UInt8, b UInt8')) SETTINGS input_format_allow_errors_num = 10;
    CREATE VIEW vi AS SELECT 1 AS c, b FROM (SELECT a AS n, b FROM file('${file}', 'JSONEachRow', 'a UInt8, b UInt8'));
    SELECT count() FROM vi SETTINGS analyzer_inline_views = 1, input_format_allow_errors_num = 10;
    CREATE VIEW vi0 AS SELECT 1 AS c, b FROM (SELECT a AS n, b FROM file('${file}', 'JSONEachRow', 'a UInt8, b UInt8')) SETTINGS analyzer_inline_views = 0;
    SELECT count() FROM vi0 SETTINGS analyzer_inline_views = 1, input_format_allow_errors_num = 10;
"

echo "--- the columns that a SQL UDF, a lambda argument or a subquery reads"
# The functions are global, so their names contain the name of the database of the test.
F="f_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CLIENT} -m --query "
    DROP FUNCTION IF EXISTS ${F}_star;
    DROP FUNCTION IF EXISTS ${F}_free;
    DROP FUNCTION IF EXISTS ${F}_add_b;
    DROP FUNCTION IF EXISTS ${F}_count;
    CREATE FUNCTION ${F}_star AS () -> tuple(*);
    CREATE FUNCTION ${F}_free AS () -> b;
    CREATE FUNCTION ${F}_add_b AS x -> x + b;
    CREATE FUNCTION ${F}_count AS x -> (SELECT count() FROM (SELECT 1 AS a, x AS b FROM numbers(3)));
    SELECT ${F}_star() FROM (SELECT 1 AS a, 2 AS b);
    SELECT ${F}_free() FROM (SELECT 1 AS a, 2 AS b);
    SELECT arrayMap(${F}_add_b, [1]) FROM (SELECT 1 AS a, 2 AS b);
    SELECT a FROM (SELECT 1 AS a, 2 AS b WHERE ${F}_free() = 2);
    SELECT ${F}_count(arrayJoin([1, 2]));
    SELECT _subquery_3 FROM (SELECT 1 AS a, (SELECT 10) AS unused, (SELECT 20), (SELECT 30));
    DROP FUNCTION ${F}_star;
    DROP FUNCTION ${F}_free;
    DROP FUNCTION ${F}_add_b;
    DROP FUNCTION ${F}_count;
"

${CLICKHOUSE_CLIENT} -m --query "
    DROP VIEW vd SYNC;
    DROP USER ${username}, ${definer};
    DROP VIEW v SYNC;
    DROP VIEW v2 SYNC;
    DROP VIEW v3 SYNC;
    DROP VIEW v4 SYNC;
    DROP VIEW v5 SYNC;
    DROP VIEW v6 SYNC;
    DROP VIEW vi SYNC;
    DROP VIEW vi0 SYNC;
    DROP TABLE t SYNC;
    DROP DICTIONARY d SYNC;
    DROP TABLE plain SYNC;
    DROP TABLE src SYNC;
"
