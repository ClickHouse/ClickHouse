#!/usr/bin/env bash

# A scalar subquery of a materialized view is evaluated per inserted block when a filter of a table it reads has a subquery,
# which reads the inserted block. The database name is spelled out: `currentDatabase()` in the view query does not resolve
# to the test database during the push.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Every row is pushed to the views as its own block, so a scalar subquery result reused across blocks shows.
BLOCK_PER_ROW="max_block_size = 1, max_insert_threads = 1, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0,
    min_insert_block_size_rows_for_materialized_views = 0, min_insert_block_size_bytes_for_materialized_views = 0"
DB="${CLICKHOUSE_DATABASE}"
UDF="udf_05388_${DB}"
DEFINER="user_05388_${DB}"
# Each copy of the scalar is one more chance for concurrently analyzed blocks to bind each other's value.
ARRAY_SCALARS=$(printf '(SELECT groupArray(x) FROM pol_parallel), %.0s' $(seq 31))'(SELECT groupArray(x) FROM pol_parallel)'
POLICY_TABLES="pol, pol_udf, pol_udf_name, pol_alias, pol_nested, pol_array, pol_scalar, pol_variant, pol_variant_source, pol_parallel, denied"
TABLES="mv, mv_filters, mv_insert_filters, mv_parallel, merge_mv, merge_alias, merge_buffer, merge_function, merge_table,
    ${POLICY_TABLES}, plain, plain_alias, mv_target, dist, dist_target, src, src_filters, src_parallel"

# The views are few and wide, one column for each case: the flaky check makes every statement and every push to a view slow.
$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS mv_definer, ${TABLES};
DROP ROW POLICY IF EXISTS policy_05388 ON ${POLICY_TABLES};
DROP FUNCTION IF EXISTS ${UDF};
DROP USER IF EXISTS ${DEFINER};

-- A filter that reads the table instead of the inserted block finds 105.
CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO src SELECT number + 100 FROM numbers(10);
CREATE FUNCTION ${UDF} AS (v) -> v IN (SELECT x FROM ${DB}.src);

CREATE TABLE plain (x UInt64) ENGINE = MergeTree ORDER BY x AS SELECT arrayJoin([1, 2, 105]);
CREATE TABLE plain_alias (x UInt64, in_src UInt8 ALIAS x IN ${DB}.src) ENGINE = MergeTree ORDER BY x;
INSERT INTO plain_alias SELECT x FROM plain;

CREATE TABLE pol ENGINE = MergeTree ORDER BY x AS SELECT x FROM plain;
CREATE TABLE pol_udf ENGINE = MergeTree ORDER BY x AS SELECT x FROM plain;
CREATE TABLE pol_udf_name ENGINE = MergeTree ORDER BY x AS SELECT x FROM plain;
CREATE TABLE pol_alias (x UInt64, in_src UInt8 ALIAS x IN ${DB}.src) ENGINE = MergeTree ORDER BY x;
INSERT INTO pol_alias SELECT x FROM plain;
CREATE TABLE pol_nested ENGINE = MergeTree ORDER BY x AS SELECT x FROM plain;
CREATE TABLE pol_array ENGINE = MergeTree ORDER BY x AS SELECT x FROM plain;
CREATE TABLE pol_scalar ENGINE = MergeTree ORDER BY x AS SELECT x FROM plain;
CREATE TABLE pol_variant ENGINE = MergeTree ORDER BY x AS SELECT x FROM plain;
CREATE TABLE pol_variant_source (x UInt64, v Variant(String, UInt64), d Dynamic) ENGINE = MergeTree ORDER BY x AS SELECT x, x, x FROM plain;
CREATE TABLE denied ENGINE = MergeTree ORDER BY x AS SELECT x FROM plain;

CREATE ROW POLICY policy_05388 ON pol, pol_variant_source USING x IN (SELECT x FROM ${DB}.src) TO ALL;
CREATE ROW POLICY policy_05388 ON pol_udf USING ${UDF}(x) TO ALL;
CREATE ROW POLICY policy_05388 ON pol_udf_name USING arrayExists(${UDF}, [x]) TO ALL;
CREATE ROW POLICY policy_05388 ON pol_alias USING in_src TO ALL;
CREATE ROW POLICY policy_05388 ON pol_nested USING x <= (SELECT max(x) FROM ${DB}.pol) TO ALL;
CREATE ROW POLICY policy_05388 ON pol_array USING has((SELECT groupArray(x) FROM ${DB}.src), x) TO ALL;
CREATE ROW POLICY policy_05388 ON pol_scalar USING x <= (SELECT (SELECT max(x) FROM ${DB}.src)) TO ALL;
CREATE ROW POLICY policy_05388 ON pol_variant USING x = variantElement((SELECT groupArray(v) FROM ${DB}.pol_variant_source)[1], 'UInt64')
    AND dynamicType((SELECT groupArray(d) FROM ${DB}.pol_variant_source)[1]) = 'UInt64'
    AND variantType((SELECT any(v) FROM ${DB}.pol_variant_source)) = 'UInt64' TO ALL;
CREATE ROW POLICY policy_05388 ON denied USING 1 TO ALL EXCEPT CURRENT_USER;

-- 'Alias', 'Buffer', a materialized view and a table function table forward the read to a 'Merge' table.
CREATE TABLE merge_table (x UInt64) ENGINE = Merge(${DB}, '^pol\$');
CREATE TABLE merge_alias ENGINE = Alias(${DB}, merge_table);
CREATE TABLE merge_buffer (x UInt64) ENGINE = Buffer(${DB}, merge_table, 1, 1000, 1000, 1000000000, 1000000000, 1000000000, 1000000000);
CREATE TABLE mv_target (x UInt64) ENGINE = Null;
CREATE MATERIALIZED VIEW merge_mv TO merge_table AS SELECT x FROM mv_target;
CREATE TABLE merge_function AS merge(${DB}, '^pol\$');

-- Every scalar is the 'x' of the inserted block. The policy of a 'Merge' child is analyzed as a standalone expression.
CREATE MATERIALIZED VIEW mv ENGINE = Memory AS SELECT
    x,
    (SELECT max(x) FROM pol) AS policy,
    (SELECT max(x) FROM pol_udf) AS policy_udf,
    (SELECT max(x) FROM pol_udf_name) AS policy_udf_name,
    (SELECT max(x) FROM pol_alias) AS policy_alias_column,
    (SELECT max(x) FROM merge(${DB}, '^pol\$')) AS merge_policy,
    (SELECT max(x) FROM merge(${DB}, '^pol_alias\$')) AS merge_policy_alias_column,
    (SELECT count() FROM merge(${DB}, '^pol_nested\$')) AS merge_policy_nested,
    (SELECT max(x) FROM merge(${DB}, '^pol_array\$')) AS merge_policy_array,
    (SELECT max(x) FROM merge(${DB}, '^pol_scalar\$')) AS merge_policy_scalar_in_scalar,
    -- 'Variant' and 'Dynamic' scalars keep their member types.
    (SELECT max(x) FROM merge(${DB}, '^pol_variant\$')) AS merge_policy_variant,
    -- The user may not read 'denied' ('throw_on_unmatched_row_policies'), and the scalar does not read it.
    -- Its name sorts before 'pol', so the check of the 'Merge' children gets to it.
    (SELECT max(x) FROM merge(${DB}, '^(denied|pol)\$') WHERE _table = 'pol') AS merge_pruned_child,
    (SELECT max(x) FROM merge_alias) AS alias_of_merge,
    (SELECT max(x) FROM merge_buffer) AS buffer_of_merge,
    (SELECT max(x) FROM merge_mv) AS view_of_merge,
    (SELECT max(x) FROM merge_function) AS table_function_merge,
    -- The filter is in the settings of a query nested in the scalar subquery. Function names are found ignoring case.
    (SELECT max(x) FROM (SELECT x FROM plain
        SETTINGS additional_table_filters = {'${DB}.plain': 'x IN (SELECT x FROM ${DB}.src)'})) AS filter,
    (SELECT max(x) FROM (SELECT x FROM plain_alias
        SETTINGS additional_table_filters = {'${DB}.plain_alias': 'in_src'})) AS filter_alias_column,
    (SELECT max(x) FROM (SELECT x FROM plain
        SETTINGS enable_case_insensitive_syntax = 1, additional_table_filters = {'${DB}.plain': 'GLOBALIN(x, ${DB}.src)'})) AS filter_any_case,
    (SELECT max(x) FROM (SELECT x FROM plain
        SETTINGS enable_case_insensitive_syntax = 1, additional_table_filters = {'${DB}.plain': '${UDF^^}(x)'})) AS filter_udf_any_case,
    -- The query that 'loop' runs over a table applies its row policy and filter, and the 'additional_result_filter'.
    (SELECT max(x) FROM (SELECT x FROM loop(${DB}, pol) LIMIT 1)) AS loop_policy,
    (SELECT max(x) FROM (SELECT x FROM loop(${DB}, merge_table) LIMIT 1)) AS loop_merge_policy,
    (SELECT max(x) FROM (SELECT x FROM loop(${DB}, plain) LIMIT 1
        SETTINGS additional_table_filters = {'${DB}.plain': 'x IN (SELECT x FROM ${DB}.src)'})) AS loop_filter,
    (SELECT max(x) FROM (SELECT x FROM loop(${DB}, plain) LIMIT 1
        SETTINGS additional_result_filter = 'x IN (SELECT x FROM ${DB}.src)')) AS loop_result_filter
FROM src;

-- The same scalar in queries with different filters on the source, which its policy reads, and in one without a filter.
CREATE MATERIALIZED VIEW mv_filters ENGINE = Memory AS SELECT x, a.c AS not_1, b.c AS not_2, c.c AS no_filter
FROM src
CROSS JOIN (SELECT (SELECT count() FROM pol) AS c SETTINGS additional_table_filters = {'${DB}.src': 'x != 1'}) AS a
CROSS JOIN (SELECT (SELECT count() FROM pol) AS c SETTINGS additional_table_filters = {'${DB}.src': 'x != 2'}) AS b
CROSS JOIN (SELECT (SELECT count() FROM pol) AS c) AS c;

-- The filters are in the settings of the 'INSERT'. 'dist' makes the 'Merge' read 'plain' through a nested interpreter,
-- which applies its filter.
CREATE TABLE src_filters (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE dist_target (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE dist AS dist_target ENGINE = Distributed(test_shard_localhost, ${DB}, dist_target);
CREATE MATERIALIZED VIEW mv_insert_filters ENGINE = Memory AS SELECT
    x, (SELECT max(x) FROM plain) AS filter, (SELECT max(x) FROM merge(${DB}, '^(plain|dist)\$')) AS merge_filter
FROM src_filters;

-- The definer cannot see 'plain', whose name sorts before 'pol', so its malformed filter must not fail the 'INSERT'.
CREATE USER ${DEFINER};
GRANT CREATE TEMPORARY TABLE ON *.* TO ${DEFINER};
GRANT SELECT ON ${DB}.src TO ${DEFINER};
GRANT SELECT ON ${DB}.pol TO ${DEFINER};
CREATE MATERIALIZED VIEW mv_definer ENGINE = Memory DEFINER = ${DEFINER} SQL SECURITY DEFINER AS
SELECT x, (SELECT max(x) FROM merge(${DB}, '^(plain|pol)\$')
    SETTINGS additional_table_filters = {'${DB}.plain': 'x +'}) AS merge_invisible_child
FROM src;

-- An 'Array' scalar with the blocks pushed to the view concurrently.
CREATE TABLE src_parallel (x UInt64) ENGINE = Null;
CREATE TABLE pol_parallel ENGINE = Memory AS SELECT number AS x FROM numbers(25);
CREATE ROW POLICY policy_05388 ON pol_parallel USING x IN (SELECT x FROM ${DB}.src_parallel) TO ALL;
CREATE MATERIALIZED VIEW mv_parallel ENGINE = Memory AS SELECT x, [${ARRAY_SCALARS}] AS arrs FROM src_parallel;

INSERT INTO src SELECT number + 1 FROM numbers(2) SETTINGS ${BLOCK_PER_ROW};
INSERT INTO src_filters SELECT number + 1 FROM numbers(2)
    SETTINGS ${BLOCK_PER_ROW}, additional_table_filters = {'${DB}.plain': 'x IN (SELECT x FROM ${DB}.src_filters)'};
INSERT INTO src_parallel SELECT number FROM numbers_mt(25)
    SETTINGS max_block_size = 1, max_threads = 8, max_insert_threads = 8, parallel_view_processing = 1,
        optimize_trivial_insert_select = 0, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0,
        min_insert_block_size_rows_for_materialized_views = 0, min_insert_block_size_bytes_for_materialized_views = 0;

SELECT * FROM mv ORDER BY x FORMAT Vertical;
SELECT 'filters on the source', * FROM mv_filters ORDER BY x;
SELECT 'filters of the insert', * FROM mv_insert_filters ORDER BY x;
SELECT 'invisible child', * FROM mv_definer ORDER BY x;
SELECT 'parallel', count(), countIf(NOT arrayAll(a -> a = [x], arrs)) FROM mv_parallel;
SELECT 'variant policy without a view', count() FROM merge(${DB}, '^pol_variant\$');

DROP ROW POLICY policy_05388 ON ${POLICY_TABLES};
-- A user cannot be dropped while a view has it as the definer.
DROP TABLE mv_definer SYNC;
DROP TABLE ${TABLES};
DROP FUNCTION ${UDF};
DROP USER ${DEFINER};
"

# The input query of `executable` needs `user_scripts_path`, which is a server config option.
WORK_DIR=$(mktemp -d "${CLICKHOUSE_TMP}/05388_XXXXXX")
trap 'rm -rf "${WORK_DIR}"' EXIT
mkdir -p "${WORK_DIR}/user_scripts" "${WORK_DIR}/data"

cat > "${WORK_DIR}/user_scripts/echo_rows.sh" <<'SCRIPT'
#!/usr/bin/env bash
while IFS= read -r x; do
    printf '%s\n' "${x}"
done
SCRIPT
chmod +x "${WORK_DIR}/user_scripts/echo_rows.sh"

cat > "${WORK_DIR}/config.xml" <<EOF
<clickhouse>
    <user_scripts_path>${WORK_DIR}/user_scripts/</user_scripts_path>
    <path>${WORK_DIR}/data/</path>
</clickhouse>
EOF

$CLICKHOUSE_LOCAL --config-file="${WORK_DIR}/config.xml" -m --query "
CREATE DATABASE db_05388;
CREATE TABLE db_05388.src (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO db_05388.src SELECT number + 100 FROM numbers(10);

CREATE TABLE db_05388.pol ENGINE = MergeTree ORDER BY x AS SELECT arrayJoin([1, 2, 105]) AS x;
CREATE ROW POLICY policy_05388 ON db_05388.pol USING x IN (SELECT x FROM db_05388.src) TO ALL;
CREATE TABLE db_05388.merge_table (x UInt64) ENGINE = Merge(db_05388, '^pol\$');
CREATE MATERIALIZED VIEW db_05388.mv ENGINE = Memory AS
    SELECT x, (SELECT max(x) FROM executable('echo_rows.sh', 'TSV', 'x UInt64', (SELECT x FROM db_05388.merge_table))) AS value
    FROM db_05388.src;

INSERT INTO db_05388.src SELECT number + 1 FROM numbers(2) SETTINGS ${BLOCK_PER_ROW};

SELECT 'executable merge policy', * FROM db_05388.mv ORDER BY x;
"
