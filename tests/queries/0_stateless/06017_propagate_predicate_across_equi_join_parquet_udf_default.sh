#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: Parquet
# Tag no-replicated-database: `CREATE FUNCTION` is not replicated, so the other replicas cannot apply the default that names the UDF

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
    DROP FUNCTION IF EXISTS ${function_name}_x;
    CREATE FUNCTION ${function_name}_x AS x -> rowNumberInAllBlocks() + 0 * x;
    INSERT INTO FUNCTION file('${file_name}', Parquet, 'k Int64') SELECT number FROM numbers(100)
    SETTINGS output_format_parquet_row_group_size = 10, engine_file_truncate_on_insert = 1;
    CREATE TABLE src (k Int64, ts UInt64) ENGINE = Memory;
    INSERT INTO src VALUES (77, 1000);
    CREATE TABLE tgt (k Int64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 10;
    INSERT INTO tgt SELECT number FROM numbers(100);
    ALTER TABLE tgt ADD COLUMN ts UInt64 DEFAULT arrayMap(${function_name}_x, [k])[1];
    ALTER TABLE tgt ADD COLUMN composed UInt64 DEFAULT arrayMap(${function_name}_x | toUInt64, [k])[1];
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

# A higher-order function takes the UDF by its bare name, alone or in a composition, and the default keeps that name
for target in "file('${file_name}', Parquet, 'k Int64, ts UInt64 DEFAULT arrayMap(${function_name}_x, [k])[1]')" \
    tgt "(SELECT k, composed AS ts FROM tgt)"; do
    $CLICKHOUSE_CLIENT -q "
        SET enable_join_runtime_filters = 0, enable_parallel_replicas = 0, input_format_parquet_filter_push_down = 1, max_threads = 1;
        WITH
            (SELECT sum(t.ts) FROM src AS s ASOF JOIN ${target} AS t ON s.k = t.k AND s.ts >= t.ts WHERE s.k = 77) AS with_pass,
            (SELECT sum(t.ts) FROM src AS s ASOF JOIN ${target} AS t ON s.k = t.k AND s.ts >= t.ts
             WHERE s.k = 77 SETTINGS query_plan_propagate_predicate_across_join = 0) AS without_pass
        SELECT 'asof bare udf default', with_pass = without_pass;
    "
done

$CLICKHOUSE_CLIENT -q "DROP TABLE src; DROP TABLE tgt; DROP FUNCTION ${function_name}; DROP FUNCTION ${function_name}_x;"
