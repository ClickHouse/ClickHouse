#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Lazy materialization only moves I/O: it reads the columns that nothing needs before the `LIMIT`
# only for the rows that survive it, and the result of the query must not change
# (docs/concepts/features/performance/lazy-materialization.mdx, and the setting
# `query_plan_optimize_lazy_materialization_for_file` in docs/reference/settings/session-settings/query-plan.mdx).
#
# A column that a file does not contain gets its value from its `DEFAULT` expression, which
# `AddingDefaultsTransform` evaluates inside every branch of the split read over the columns of that
# branch alone: an input the branch does not read is substituted with the type's default value. A
# defaulted column must therefore stay on the same branch as the inputs of its expression, and a
# defaulted column on the main branch pins those inputs there. The batteries below are the three ways
# the lazy branch cannot deliver an input, plus the split of a map that is read by one side only:
#   1. two defaults over the same input: the second one re-visits an input the first already pinned;
#   2. a hive partition column, which only the main branch parses from the file path
#      (docs/reference/settings/session-settings/use.mdx#use_hive_partitioning);
#   3. a subcolumn input, which the format reads as its whole parent - the parent is what a branch
#      gets, and the expression does not name it;
#   4. `m.keys` needed before the `LIMIT` keeps the map on the main branch while `s` is deferred, so
#      the map is not handed to the lazy read.
#
# Every battery is run with the optimization enabled and disabled; the results must match.

LOCAL_DIR=$(mktemp -d "${CLICKHOUSE_TMP}/06296_lazy_mat_default_pinning_XXXXXX")
trap 'rm -rf "${LOCAL_DIR}"' EXIT

LOCAL=(${CLICKHOUSE_LOCAL} --path "${LOCAL_DIR}")

DATA_DIR="${LOCAL_DIR}/user_files"
mkdir -p "${DATA_DIR}/p=7"

# Neither file carries the defaulted columns, so they all come from their `DEFAULT` expressions.
"${LOCAL[@]}" --query "
    INSERT INTO FUNCTION file('${DATA_DIR}/data.parquet', Parquet)
    SELECT number AS k, 199 - number AS a, concat('val_', toString(number)) AS s,
        if(number % 3 = 0, NULL, number)::Nullable(UInt64) AS nn,
        map('k' || toString(number), number) AS m
    FROM numbers(200)
    SETTINGS engine_file_truncate_on_insert = 1;

    INSERT INTO FUNCTION file('${DATA_DIR}/p=7/hive.parquet', Parquet)
    SELECT number AS k, concat('val_', toString(number)) AS s
    FROM numbers(200)
    SETTINGS engine_file_truncate_on_insert = 1;
"

QUERIES="
CREATE TABLE t_lazy_pin_chain (k UInt64, a UInt64, s String, d1 UInt64 DEFAULT a + 1, d2 UInt64 DEFAULT a + 2)
    ENGINE = File(Parquet, '${DATA_DIR}/data.parquet');
CREATE TABLE t_lazy_pin_hive (k UInt64, s String, p String, dh String DEFAULT concat('h', p))
    ENGINE = File(Parquet, '${DATA_DIR}/p=7/hive.parquet');
CREATE TABLE t_lazy_pin_subcolumn (k UInt64, nn Nullable(UInt64), s String, dn UInt8 DEFAULT nn.null)
    ENGINE = File(Parquet, '${DATA_DIR}/data.parquet');
CREATE TABLE t_lazy_pin_map (k UInt64, m Map(String, UInt64), s String)
    ENGINE = File(Parquet, '${DATA_DIR}/data.parquet');

SELECT '-- a second default over an input the first default already pinned';
SELECT a, d1, d2, s FROM t_lazy_pin_chain ORDER BY d1 DESC LIMIT 3;
SELECT countIf(explain LIKE '%LazilyReadFromFile%') FROM (EXPLAIN SELECT a, d1, d2, s FROM t_lazy_pin_chain ORDER BY d1 DESC LIMIT 3);
SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT a, d1, d2, s FROM t_lazy_pin_chain ORDER BY d1 DESC LIMIT 3) WHERE explain LIKE '%Lazily read columns%';

SELECT '-- a default over a hive partition column, which the format does not read';
SELECT p, dh, s FROM t_lazy_pin_hive ORDER BY k LIMIT 3;
SELECT countIf(explain LIKE '%LazilyReadFromFile%') FROM (EXPLAIN SELECT p, dh, s FROM t_lazy_pin_hive ORDER BY k LIMIT 3);
SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT p, dh, s FROM t_lazy_pin_hive ORDER BY k LIMIT 3) WHERE explain LIKE '%Lazily read columns%';

SELECT '-- a default over a subcolumn, which the format reads as its parent';
SELECT nn.null, dn, s FROM t_lazy_pin_subcolumn ORDER BY k LIMIT 3;
SELECT countIf(explain LIKE '%LazilyReadFromFile%') FROM (EXPLAIN SELECT nn.null, dn, s FROM t_lazy_pin_subcolumn ORDER BY k LIMIT 3);
SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT nn.null, dn, s FROM t_lazy_pin_subcolumn ORDER BY k LIMIT 3) WHERE explain LIKE '%Lazily read columns%';

SELECT '-- a map read by its keys stays on the main branch while another column is deferred';
SELECT m.keys, s FROM t_lazy_pin_map ORDER BY m.keys DESC LIMIT 3;
SELECT countIf(explain LIKE '%LazilyReadFromFile%') FROM (EXPLAIN SELECT m.keys, s FROM t_lazy_pin_map ORDER BY m.keys DESC LIMIT 3);
SELECT trim(explain) FROM (EXPLAIN actions = 1 SELECT m.keys, s FROM t_lazy_pin_map ORDER BY m.keys DESC LIMIT 3) WHERE explain LIKE '%Lazily read columns%';

DROP TABLE t_lazy_pin_chain;
DROP TABLE t_lazy_pin_hive;
DROP TABLE t_lazy_pin_subcolumn;
DROP TABLE t_lazy_pin_map;
"

for enabled in 1 0; do
    echo "-- query_plan_optimize_lazy_materialization_for_file = $enabled"
    "${LOCAL[@]}" \
        --use_hive_partitioning=1 \
        --query_plan_optimize_lazy_materialization=1 \
        --query_plan_max_limit_for_lazy_materialization=0 \
        --query_plan_optimize_lazy_materialization_for_file="$enabled" \
        --query "$QUERIES"
done
