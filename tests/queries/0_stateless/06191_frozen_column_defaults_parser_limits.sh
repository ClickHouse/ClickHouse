#!/usr/bin/env bash

# A frozen default (see `freeze_column_defaults_on_alter`) is recorded as SQL text in the parts that do not store the
# column, and it is parsed again with the built-in limits of the parser when such a part is loaded and read. A default
# that only a raised `max_parser_depth` of the session could accept is therefore refused by the `ALTER` that would
# freeze it, instead of making the existing rows unreadable.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# About five levels of the parser per addition (the parentheses are kept when the default is formatted): deeper than
# the built-in limit of 1000, while the depth of the AST stays small enough for the analyzer to resolve it within the
# stack of the sanitizer builds.
DEEP_EXPRESSION=1
for _ in $(seq 210); do DEEP_EXPRESSION="($DEEP_EXPRESSION) + 1"; done

# A default that fits the built-in limit is frozen as usual.
SHALLOW_EXPRESSION=1
for _ in $(seq 100); do SHALLOW_EXPRESSION="abs($SHALLOW_EXPRESSION)"; done

$CLICKHOUSE_CLIENT --max_parser_depth 100000 --max_ast_depth 100000 --freeze_column_defaults_on_alter 1 -m -q "
SET mutations_sync = 2;
DROP TABLE IF EXISTS t_deep_default;
DROP TABLE IF EXISTS t_shallow_default;

CREATE TABLE t_deep_default (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_deep_default VALUES (1);
ALTER TABLE t_deep_default ADD COLUMN c UInt64 DEFAULT $DEEP_EXPRESSION;
SELECT 'deep', k, c FROM t_deep_default;

CREATE TABLE t_shallow_default (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_shallow_default VALUES (1);
ALTER TABLE t_shallow_default ADD COLUMN c UInt64 DEFAULT $SHALLOW_EXPRESSION;
ALTER TABLE t_shallow_default MODIFY COLUMN c UInt64 DEFAULT 2;
INSERT INTO t_shallow_default (k) VALUES (2);
SELECT 'shallow', k, c FROM t_shallow_default ORDER BY k;
"

# The refusal comes from the freezing, not from some other check of the parser limits.
$CLICKHOUSE_CLIENT --max_parser_depth 100000 --max_ast_depth 100000 --freeze_column_defaults_on_alter 1 \
    -q "ALTER TABLE t_deep_default MODIFY COLUMN c UInt64 DEFAULT 2" 2>&1 \
    | grep -o -m1 "Cannot keep the values of the existing rows of column \`c\`"

$CLICKHOUSE_CLIENT --max_parser_depth 100000 --max_ast_depth 100000 -m -q "
SELECT 'deep after refused ALTER', k, c FROM t_deep_default;
DROP TABLE t_deep_default;
DROP TABLE t_shallow_default;
"
