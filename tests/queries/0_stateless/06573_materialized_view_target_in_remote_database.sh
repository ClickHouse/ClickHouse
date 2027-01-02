#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `Remote` database creates a new table object on every lookup. It is in `clickhouse-local`, because on the server
# every concurrent scan of `system.tables` or `system.columns` would describe its tables, and would get a warning in
# its stderr for a table that is dropped meanwhile.

${CLICKHOUSE_CLIENT} --query "CREATE TABLE target (x UInt8) ENGINE = MergeTree ORDER BY x; INSERT INTO target VALUES (1), (2), (3)"

${CLICKHOUSE_LOCAL} --query "
    CREATE TABLE source (x UInt8) ENGINE = MergeTree ORDER BY x;
    INSERT INTO source VALUES (1), (2), (3);

    CREATE DATABASE remote_db ENGINE = Remote('127.0.0.{2,3}:${CLICKHOUSE_PORT_TCP}', '${CLICKHOUSE_DATABASE}', 'default', '');
    CREATE MATERIALIZED VIEW mv TO remote_db.target (x UInt8) AS SELECT x FROM source;
    CREATE MATERIALIZED VIEW refreshable_mv REFRESH EVERY 1 YEAR APPEND TO remote_db.target (x UInt8) EMPTY AS SELECT x FROM source;

    SELECT count(), sum(x) FROM mv;
    SELECT count() FROM mv GLOBAL RIGHT JOIN source USING (x);
    SELECT count() FROM refreshable_mv GLOBAL FULL JOIN source USING (x);
" 2>&1 | grep -av "ASan doesn't fully support makecontext/swapcontext functions"
echo "exit code: ${PIPESTATUS[0]}"

${CLICKHOUSE_CLIENT} --query "DROP TABLE target"
