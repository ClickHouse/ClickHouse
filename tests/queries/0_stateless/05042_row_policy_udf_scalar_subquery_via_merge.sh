#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `ReadFromMerge::RowPolicyData` compiles the row policy condition as a standalone expression, so
# there is no surrounding query plan to evaluate a scalar subquery later and the helper executes it
# up front. A scalar subquery can also hide inside a SQL UDF body, and the Analyzer inlines SQL UDFs
# only while resolving - after that execution step - so the helper must inline them first. Otherwise
# the policy filters against an unevaluated subquery and the read returns too few rows.
# SQL UDFs are global (not database-scoped), so the names embed $CLICKHOUSE_DATABASE to avoid
# collisions with concurrent test runs.

$CLICKHOUSE_CLIENT -q "
  CREATE TABLE limits (v UInt64) ENGINE = MergeTree ORDER BY v;
  INSERT INTO limits VALUES (3);

  CREATE TABLE data (x UInt64) ENGINE = MergeTree ORDER BY x;
  INSERT INTO data SELECT number FROM numbers(6);

  CREATE FUNCTION ${CLICKHOUSE_DATABASE}_below_limit AS (x) -> (x <= (SELECT max(v) FROM limits));
  CREATE FUNCTION ${CLICKHOUSE_DATABASE}_below_const AS (x) -> (x <= 3);

  SELECT 'scalar subquery hidden in a UDF';
  CREATE ROW POLICY p ON data USING ${CLICKHOUSE_DATABASE}_below_limit(x) TO ALL;
  SELECT x FROM merge(currentDatabase(), '^data\$') ORDER BY x;
  DROP ROW POLICY p ON data;

  SELECT 'the same scalar subquery spelled out';
  CREATE ROW POLICY p ON data USING x <= (SELECT max(v) FROM limits) TO ALL;
  SELECT x FROM merge(currentDatabase(), '^data\$') ORDER BY x;
  DROP ROW POLICY p ON data;

  SELECT 'a UDF without a subquery';
  CREATE ROW POLICY p ON data USING ${CLICKHOUSE_DATABASE}_below_const(x) TO ALL;
  SELECT x FROM merge(currentDatabase(), '^data\$') ORDER BY x;
  DROP ROW POLICY p ON data;

  DROP FUNCTION ${CLICKHOUSE_DATABASE}_below_limit;
  DROP FUNCTION ${CLICKHOUSE_DATABASE}_below_const;
  DROP TABLE data;
  DROP TABLE limits;
"

# A scalar subquery in a SQL UDF of a policy is computed with the restricted settings of the policy as well, so a `break`
# limit of the reader cannot cut its deny list. The deny list is filled by separate INSERTs: a `break` limit stops only
# between blocks. Its name is qualified: a replica looks up an unqualified name in its own current database.
$CLICKHOUSE_CLIENT -q "
  CREATE TABLE deny (v UInt64) ENGINE = Memory;
  INSERT INTO deny VALUES (2);
  INSERT INTO deny VALUES (3);
  INSERT INTO deny VALUES (4);
  INSERT INTO deny VALUES (5);

  CREATE TABLE protected (id UInt64) ENGINE = MergeTree ORDER BY id;
  INSERT INTO protected SELECT number + 1 FROM numbers(7);

  CREATE FUNCTION ${CLICKHOUSE_DATABASE}_not_denied AS (x) -> NOT has((SELECT groupArray(v) FROM (SELECT DISTINCT v FROM ${CLICKHOUSE_DATABASE}.deny)), x);
  CREATE ROW POLICY p ON protected USING ${CLICKHOUSE_DATABASE}_not_denied(id) TO ALL;

  SELECT 'a UDF with a scalar subquery and a break limit of the reader';
  SELECT groupArray(id) FROM (SELECT id FROM protected ORDER BY id);
"
$CLICKHOUSE_CLIENT -q "
  SELECT id FROM protected ORDER BY id SETTINGS max_threads = 1, max_rows_in_distinct = 1, distinct_overflow_mode = 'break'
" 2>&1 | grep -o -m1 'SET_SIZE_LIMIT_EXCEEDED'
$CLICKHOUSE_CLIENT -q "
  SELECT id FROM merge(currentDatabase(), '^protected\$') ORDER BY id SETTINGS max_threads = 1, max_rows_in_distinct = 1, distinct_overflow_mode = 'break'
" 2>&1 | grep -o -m1 'SET_SIZE_LIMIT_EXCEEDED'
$CLICKHOUSE_CLIENT -q "
  DROP ROW POLICY p ON protected;
  DROP FUNCTION ${CLICKHOUSE_DATABASE}_not_denied;
  DROP TABLE protected;
  DROP TABLE deny;
"

# A SQL UDF can be named `lambda`, as the function of `x -> ...` is. In `clickhouse-local`, because a function is global.
$CLICKHOUSE_LOCAL -q "
  CREATE TABLE deny (v UInt64) ENGINE = Memory;
  INSERT INTO deny VALUES (2);
  INSERT INTO deny VALUES (3);

  CREATE TABLE protected (id UInt64) ENGINE = MergeTree ORDER BY id;
  INSERT INTO protected SELECT number + 1 FROM numbers(4);

  CREATE FUNCTION lambda AS (x) -> x NOT IN (SELECT v FROM deny);
  CREATE ROW POLICY p ON protected USING lambda(id) TO ALL;

  SELECT 'a UDF named lambda and a break limit of the reader';
  SELECT groupArray(id) FROM (SELECT id FROM protected ORDER BY id);
  SELECT id FROM protected ORDER BY id SETTINGS max_threads = 1, max_rows_in_set = 1, set_overflow_mode = 'break'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
"
