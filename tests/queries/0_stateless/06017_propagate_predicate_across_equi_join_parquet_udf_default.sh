#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Parquet

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# The structure of a table function keeps a SQL UDF in a default. Here it numbers the rows the reader returns, so a copy
# of the join key condition that skips data would change the ASOF match.
# The UDF is global: its name includes the database, so concurrent runs of this test do not share it.
function_name="rn_${CLICKHOUSE_DATABASE}"
file_name="${CLICKHOUSE_DATABASE}_06017.parquet"

$CLICKHOUSE_CLIENT -q "
    DROP FUNCTION IF EXISTS ${function_name};
    CREATE FUNCTION ${function_name} AS () -> rowNumberInAllBlocks();
    INSERT INTO FUNCTION file('${file_name}', Parquet, 'k Int64') SELECT number FROM numbers(100)
    SETTINGS output_format_parquet_row_group_size = 10, engine_file_truncate_on_insert = 1;
    CREATE TABLE src (k Int64, ts UInt64) ENGINE = Memory;
    INSERT INTO src VALUES (77, 1000);
"

$CLICKHOUSE_CLIENT -q "
    SET enable_join_runtime_filters = 0, enable_parallel_replicas = 0, input_format_parquet_filter_push_down = 1, max_threads = 1;
    WITH
        (SELECT sum(t.ts) FROM src AS s
         ASOF JOIN file('${file_name}', Parquet, 'k Int64, ts UInt64 DEFAULT ${function_name}()') AS t ON s.k = t.k AND s.ts >= t.ts
         WHERE s.k = 77) AS with_pass,
        (SELECT sum(t.ts) FROM src AS s
         ASOF JOIN file('${file_name}', Parquet, 'k Int64, ts UInt64 DEFAULT ${function_name}()') AS t ON s.k = t.k AND s.ts >= t.ts
         WHERE s.k = 77 SETTINGS query_plan_propagate_predicate_across_join = 0) AS without_pass
    SELECT 'asof udf default', with_pass = without_pass;
"

$CLICKHOUSE_CLIENT -q "DROP FUNCTION ${function_name}; DROP TABLE src;"
