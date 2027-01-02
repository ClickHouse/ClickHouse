#!/usr/bin/env bash

# `CREATE TABLE ... AS url(...)` stores the values of the arguments, see
# `06171_create_table_as_table_function_stores_evaluated_arguments`. The tables made from such a table keep them:
# - `CREATE TABLE copy AS src` inherits the table function, and evaluates its arguments again, because `src` can be
#   older than that and still have the expressions in its definition;
# - `RESTORE` creates the table with the values, and accepts it as the table in the backup, which can be older too.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

backup_name="${CLICKHOUSE_DATABASE}_table_function"

$CLICKHOUSE_CLIENT -q "
    -- With a column list, the table function is stored and not the engine.
    CREATE TABLE src (x String) AS url(concat('http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/', '?query=SELECT+1'), 'CSV', 'x String');
    CREATE TABLE copy AS src;
    BACKUP TABLE src TO Disk('backups', '${backup_name}') FORMAT Null;
    RESTORE TABLE src AS restored FROM Disk('backups', '${backup_name}') FORMAT Null;

    -- Whether the definition has the table function, and whether it still has the expression.
    SELECT name, engine, position(create_table_query, ' AS url(') > 0, position(create_table_query, 'concat') > 0
    FROM system.tables WHERE database = currentDatabase() ORDER BY name;

    SELECT * FROM src UNION ALL SELECT * FROM copy UNION ALL SELECT * FROM restored;

    DROP TABLE src;
    DROP TABLE copy;
    DROP TABLE restored;
"
