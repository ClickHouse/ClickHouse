#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The Values expression template must calculate a row as it is calculated without a template.
# A SQL UDF is global, so its name includes the database name to keep parallel runs of the test independent.
UDF_NAME="tuple_udf_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --multiquery "
-- Otherwise clickhouse-client parses the inline VALUES itself.
SET send_table_structure_on_insert_with_inline_data = 0;
SET input_format_values_deduce_templates_of_expressions = 1;

-- A scalar subquery inside a lambda is executed with the settings of the session.
SET rewrite_in_to_join = 1;
DROP TABLE IF EXISTS t_values_template_setting;
CREATE TABLE t_values_template_setting (x Bool) ENGINE = Memory;
INSERT INTO t_values_template_setting VALUES (arrayMap(x -> (SELECT getSetting('rewrite_in_to_join')), [1])[1]);
SELECT * FROM t_values_template_setting;
DROP TABLE t_values_template_setting;
SET rewrite_in_to_join = 0;

-- The elements of a named tuple built in the body of a SQL UDF are inserted by position.
SET enable_named_columns_in_function_tuple = 1;
DROP FUNCTION IF EXISTS ${UDF_NAME};
CREATE FUNCTION ${UDF_NAME} AS x -> tuple(toUInt8(x) AS b, toUInt8(x + 1) AS a);
DROP TABLE IF EXISTS t_values_template_udf_tuple;
CREATE TABLE t_values_template_udf_tuple (x Array(Tuple(a UInt8, b UInt8))) ENGINE = Memory;
INSERT INTO t_values_template_udf_tuple VALUES (arrayMap(x -> ${UDF_NAME}(x), [1]));
SELECT * FROM t_values_template_udf_tuple;
DROP TABLE t_values_template_udf_tuple;
DROP FUNCTION ${UDF_NAME};
"
