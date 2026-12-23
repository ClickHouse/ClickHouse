#!/usr/bin/env bash
# Tags: no-random-settings, no-random-merge-tree-settings, no-parallel-replicas
# no-parallel-replicas: the ProfileEvents with the expected values are reported on the replicas the query runs in,
# and the coordinator does not collect all ProfileEvents values.
# The assertions count PREWHERE read steps and the rows and bytes they read, so the part format and
# the prewhere related settings must be fixed.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# RowsReadByPrewhereReaders counts the rows each prewhere read step that reads columns reads, so it
# grows with the number of steps that read: 4 grouped conditions over one Map read 1 x N rows, and
# three steps over three different columns read 3 x N.
# gate and gate2 are constant 1, so conditions on them filter nothing and only change how the
# conditions are grouped into steps.
# The Maps are not bucketed, so `tags['kN']` is not rewritten to a key subcolumn and every condition
# on it reads the column `tags`.
${CLICKHOUSE_CLIENT} -q "
  DROP TABLE IF EXISTS t_steps_group;
  DROP TABLE IF EXISTS t_steps_throwing;
  DROP TABLE IF EXISTS t_steps_top_k;

  CREATE TABLE t_steps_group (id UInt64, gate UInt8, gate2 UInt8, tags Map(String, String))
  ENGINE = MergeTree ORDER BY id
  SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0,
           ratio_of_defaults_for_sparse_serialization = 1.0,
           map_serialization_version = 'basic', map_serialization_version_for_zero_level_parts = 'basic';

  CREATE TABLE t_steps_throwing (id UInt64, tags Map(String, String))
  ENGINE = MergeTree ORDER BY id
  SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0,
           ratio_of_defaults_for_sparse_serialization = 1.0,
           map_serialization_version = 'basic', map_serialization_version_for_zero_level_parts = 'basic';

  CREATE TABLE t_steps_top_k (id UInt64, s String)
  ENGINE = MergeTree ORDER BY id
  SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0,
           add_minmax_index_for_string_columns = 0, ratio_of_defaults_for_sparse_serialization = 1.0;

  INSERT INTO t_steps_group
  SELECT number, 1, 1, mapFromArrays(arrayMap(i -> 'k' || toString(i), range(4)), arrayMap(i -> toString(number + i), range(4)))
  FROM numbers(100000);

  INSERT INTO t_steps_throwing
  SELECT number, map('safe', if(number % 3 = 0, '', 'y'), 'val', if(number % 3 = 0, 'not a number', toString(number % 100)))
  FROM numbers(100000);

  INSERT INTO t_steps_top_k SELECT number, if(number % 3 = 0, '', toString(number)) FROM numbers(100000);

  OPTIMIZE TABLE t_steps_group FINAL;
  OPTIMIZE TABLE t_steps_throwing FINAL;
  OPTIMIZE TABLE t_steps_top_k FINAL;
"

# A string key looked up in the keys of an Enum keyed Map is converted to the Enum, which may throw.
${CLICKHOUSE_CLIENT} -q "
  DROP TABLE IF EXISTS t_steps_enum;

  CREATE TABLE t_steps_enum (id UInt64, em Map(Enum8('a' = 1, 'b' = 2), String))
  ENGINE = MergeTree ORDER BY id
  SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0,
           ratio_of_defaults_for_sparse_serialization = 1.0,
           map_serialization_version = 'basic', map_serialization_version_for_zero_level_parts = 'basic';

  INSERT INTO t_steps_enum SELECT number, map('a', toString(number), 'b', toString(number + 1)) FROM numbers(100000);

  OPTIMIZE TABLE t_steps_enum FINAL;
"

query_id_group=group_$CLICKHOUSE_DATABASE
query_id_throwing=throwing_$CLICKHOUSE_DATABASE
query_id_interleaved=interleaved_$CLICKHOUSE_DATABASE
query_id_nested=nested_$CLICKHOUSE_DATABASE
query_id_nested_split=nested_split_$CLICKHOUSE_DATABASE
query_id_read_ahead=read_ahead_$CLICKHOUSE_DATABASE
query_id_top_k_where=top_k_where_$CLICKHOUSE_DATABASE
query_id_top_k_prewhere=top_k_prewhere_$CLICKHOUSE_DATABASE
query_id_starts_with=starts_with_$CLICKHOUSE_DATABASE
query_id_like=like_$CLICKHOUSE_DATABASE
query_id_like_column=like_column_$CLICKHOUSE_DATABASE
query_id_like_invalid=like_invalid_$CLICKHOUSE_DATABASE
query_id_starts_with_lower=starts_with_lower_$CLICKHOUSE_DATABASE
query_id_enum_key=enum_key_$CLICKHOUSE_DATABASE

opts=(
  --optimize_functions_to_subcolumns 1
  --enable_multiple_prewhere_read_steps 1
  --use_query_condition_cache 0
)

# The rows a step reads cannot count a run of steps over the same columns, because only its first
# step reads: MergeTreeRangeReader::continueReadingChain returns before the row counter when a step
# reads no columns, so such a run reads the rows once, exactly like a single step over them would.
# MergeTreeSelectProcessor reports the number of steps at TEST level, so ask it directly.
# Replace the level the runner passes instead of appending: boost multitoken may prefer the first one.
if [ -n "${CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL:-}" ]; then
  CLICKHOUSE_CLIENT_TEST_LOGS=${CLICKHOUSE_CLIENT//--send_logs_level=${CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL}/--send_logs_level=test}
else
  CLICKHOUSE_CLIENT_TEST_LOGS="${CLICKHOUSE_CLIENT} --send_logs_level=test"
fi

# Runs the query and prints the step counts its MergeTreeSelectProcessors reported, deduplicated, so
# that a plan whose processors disagree prints a list and fails the comparison.
read_steps() {
  # shellcheck disable=SC2086
  ${CLICKHOUSE_CLIENT_TEST_LOGS} "${opts[@]}" --query_id "$1" -q "$2" 2>&1 \
    | sed -n 's/.*PREWHERE condition was split into \([0-9]*\) steps.*/\1/p' | sort -u | paste -sd,
}

steps_group=$(read_steps "$query_id_group" "
  SELECT count() FROM t_steps_group
  PREWHERE tags['k0'] != '' AND tags['k1'] != '' AND tags['k2'] != '' AND tags['k3'] != ''
  FORMAT Null
")

steps_throwing=$(read_steps "$query_id_throwing" "
  SELECT count() FROM t_steps_throwing
  PREWHERE tags['safe'] != '' AND toUInt64(tags['val']) > 50
  FORMAT Null
")

# Conditions that may throw get a step each, but the columns of that run of steps are read by its
# first step, so the Map is deserialized once, as for the grouped query above. Every row passes, so
# a step per condition that read its own key would deserialize the whole Map four times.
steps_read_ahead=$(read_steps "$query_id_read_ahead" "
  SELECT count() FROM t_steps_group
  PREWHERE NOT startsWith(tags['k0'], 'z') AND NOT startsWith(tags['k1'], 'z')
       AND NOT startsWith(tags['k2'], 'z') AND NOT startsWith(tags['k3'], 'z')
  FORMAT Null
")

# Only adjacent conditions over the same columns are merged, so the condition on gate keeps
# the two Map conditions in separate steps. The last step takes the Map the first one read,
# so the query reads the rows twice.
steps_interleaved=$(read_steps "$query_id_interleaved" "
  SELECT count() FROM t_steps_group
  PREWHERE tags['k0'] != '' AND gate = 1 AND tags['k1'] != ''
  FORMAT Null
")

# A WHERE moved into an existing PREWHERE arrives as a nested conjunction. Flattening it must not
# fragment conditions that used to be grouped, so these three non throwing conditions over one Map
# still read the rows once. The query reads id too: a condition that reads all queried columns is
# not moved to PREWHERE.
steps_nested=$(read_steps "$query_id_nested" "
  SELECT sum(id) FROM t_steps_group
  PREWHERE tags['k0'] != ''
  WHERE tags['k1'] != '' AND tags['k2'] != ''
  FORMAT Null
  SETTINGS optimize_prewhere_after_pushdown = 1
")

# The same nested conjunction, but its conditions read different columns, so flattening it splits
# the step it would otherwise be evaluated in: the rows are read three times, not twice.
steps_nested_split=$(read_steps "$query_id_nested_split" "
  SELECT count() FROM t_steps_group
  PREWHERE tags['k0'] != ''
  WHERE gate = 1 AND gate2 = 1
  FORMAT Null
  SETTINGS optimize_prewhere_after_pushdown = 1
")

# A condition on the column of `ORDER BY ... LIMIT` gets its own step after `__topKFilter`, which reads that
# column first, whether it is written in WHERE (and moved to PREWHERE) or in PREWHERE.
steps_top_k_where=$(read_steps "$query_id_top_k_where" "
  SELECT s FROM t_steps_top_k WHERE s != 'zzzz' ORDER BY s LIMIT 5 FORMAT Null
  SETTINGS use_top_k_dynamic_filtering = 1, use_top_k_dynamic_filtering_for_single_string_sort_column = 1
")

steps_top_k_prewhere=$(read_steps "$query_id_top_k_prewhere" "
  SELECT s FROM t_steps_top_k PREWHERE s != 'zzzz' ORDER BY s LIMIT 5 FORMAT Null
  SETTINGS use_top_k_dynamic_filtering = 1, use_top_k_dynamic_filtering_for_single_string_sort_column = 1
")

# startsWith and LIKE with a constant pattern on a String cannot throw, so they share the step of the condition
# before them, while a condition containing a function that is not known to be unable to throw keeps its own step.
steps_starts_with=$(read_steps "$query_id_starts_with" "
  SELECT count() FROM t_steps_group PREWHERE tags['k0'] != '' AND startsWith(tags['k1'], '1') FORMAT Null
")

steps_like=$(read_steps "$query_id_like" "
  SELECT count() FROM t_steps_group PREWHERE tags['k0'] != '' AND tags['k1'] LIKE '1%' FORMAT Null
")

# A pattern that is not constant is compiled for every row.
steps_like_column=$(read_steps "$query_id_like_column" "
  SELECT count() FROM t_steps_group PREWHERE tags['k0'] != '' AND tags['k1'] LIKE tags['k2'] FORMAT Null
")

# The pattern 1\ ends with an escape character, so building it throws. The first condition rejects every row.
steps_like_invalid=$(read_steps "$query_id_like_invalid" "
  SELECT count() FROM t_steps_group PREWHERE tags['k0'] = 'none' AND tags['k1'] LIKE '1\\\\' FORMAT Null
")

steps_starts_with_lower=$(read_steps "$query_id_starts_with_lower" "
  SELECT count() FROM t_steps_group PREWHERE tags['k0'] != '' AND startsWith(lower(tags['k1']), '1') FORMAT Null
")

steps_enum_key=$(read_steps "$query_id_enum_key" "
  SELECT count() FROM t_steps_enum PREWHERE em['a'] != '' AND startsWith(em['b'], '1') FORMAT Null
")

# The first function inside the PREWHERE conjunction.
# pretty = 0: the pretty form does not print the conjuncts in the order of the steps.
first_prewhere_function() {
  ${CLICKHOUSE_CLIENT} "${opts[@]}" -q "$1" | grep -m1 'Prewhere filter column' \
    | sed -n 's/.*Prewhere filter column: and(\([a-zA-Z0-9]*\)(.*/\1/p'
}

${CLICKHOUSE_CLIENT} -q "
  SYSTEM FLUSH LOGS query_log;

  -- 4 non throwing conditions over the same Map stay in one step: 100000 rows read once.
  SELECT 'grouped steps', '$steps_group' = '1' AND ProfileEvents['RowsReadByPrewhereReaders'] = 100000
    FROM system.query_log
   WHERE current_database = currentDatabase() AND query_id = '$query_id_group' AND type = 'QueryFinish';

  -- The throwing condition gets its own step, which sees only the rows the first step kept. That step
  -- reads no columns, its key was read ahead by the first step, so the Map is still read once.
  SELECT 'split steps', '$steps_throwing' = '2' AND ProfileEvents['RowsReadByPrewhereReaders'] = 100000
    FROM system.query_log
   WHERE current_database = currentDatabase() AND query_id = '$query_id_throwing' AND type = 'QueryFinish';

  -- Four steps, one per condition, that read the Map once: at most as many bytes as the grouped query
  -- (the marks may already be cached), far fewer than four reads of the Map.
  SELECT 'read ahead bytes', '$steps_read_ahead' = '4' AND ra.b < 2 * g.b
    FROM (SELECT ProfileEvents['ReadCompressedBytes'] AS b FROM system.query_log
           WHERE current_database = currentDatabase() AND query_id = '$query_id_read_ahead' AND type = 'QueryFinish') AS ra,
         (SELECT ProfileEvents['ReadCompressedBytes'] AS b FROM system.query_log
           WHERE current_database = currentDatabase() AND query_id = '$query_id_group' AND type = 'QueryFinish') AS g;

  -- Three steps, but the last one reuses the Map read by the first, so only two of them read.
  SELECT 'interleaved steps', '$steps_interleaved' = '3' AND ProfileEvents['RowsReadByPrewhereReaders'] = 200000
    FROM system.query_log
   WHERE current_database = currentDatabase() AND query_id = '$query_id_interleaved' AND type = 'QueryFinish';

  -- Flattening a nested conjunction of non throwing conditions over one Map keeps them in one step.
  SELECT 'nested grouped steps', '$steps_nested' = '1' AND ProfileEvents['RowsReadByPrewhereReaders'] = 100000
    FROM system.query_log
   WHERE current_database = currentDatabase() AND query_id = '$query_id_nested' AND type = 'QueryFinish';

  -- Without flattening the nested conjunction is one condition and the query reads the rows twice.
  SELECT 'nested split steps', '$steps_nested_split' = '3' AND ProfileEvents['RowsReadByPrewhereReaders'] = 300000
    FROM system.query_log
   WHERE current_database = currentDatabase() AND query_id = '$query_id_nested_split' AND type = 'QueryFinish';

  -- __topKFilter in the first step, the condition on its column in the second.
  SELECT 'top-k where steps', '$steps_top_k_where' = '2';
  SELECT 'top-k prewhere steps', '$steps_top_k_prewhere' = '2';

  -- Conditions that cannot throw share one step: the Map is read once.
  SELECT 'startsWith grouped steps', '$steps_starts_with' = '1' AND ProfileEvents['RowsReadByPrewhereReaders'] = 100000
    FROM system.query_log
   WHERE current_database = currentDatabase() AND query_id = '$query_id_starts_with' AND type = 'QueryFinish';
  SELECT 'like grouped steps', '$steps_like' = '1';
  SELECT 'like column pattern split steps', '$steps_like_column' = '2';
  SELECT 'like invalid pattern split steps', '$steps_like_invalid' = '2';
  SELECT 'startsWith lower split steps', '$steps_starts_with_lower' = '2';
  SELECT 'enum key split steps', '$steps_enum_key' = '2';

  DROP TABLE t_steps_group;
  DROP TABLE t_steps_throwing;
  DROP TABLE t_steps_top_k;
  DROP TABLE t_steps_enum;
"

for version in with_size_stream adaptive; do
  echo "$version"
  # When WHERE is moved to PREWHERE, a condition on one subcolumn guards a throwing condition on its sibling,
  # a condition that cannot throw does not need it.
  ${CLICKHOUSE_CLIENT} -q "
    DROP TABLE IF EXISTS t_steps_sibling;

    -- enable_adaptive_codec_selection = 0: the order of the conditions follows the compressed column sizes.
    CREATE TABLE t_steps_sibling (id UInt64, t Tuple(safe String, val String))
    ENGINE = MergeTree ORDER BY id
    SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0,
             string_serialization_version = '$version',
             ratio_of_defaults_for_sparse_serialization = 1.0, enable_adaptive_codec_selection = 0;

    INSERT INTO t_steps_sibling
    -- Vary the nonempty lengths so reading t.safe.size costs more than reading the repeating t.val.
    SELECT number, if(number % 3 = 0, ('', 'n/a'),
        (left(hex(sipHash128(number)), 1 + cityHash64(number) % 32), toString(number % 100)))
    FROM numbers(100000);

    OPTIMIZE TABLE t_steps_sibling FINAL;
  "

  order_sibling_safe=$(first_prewhere_function "
    EXPLAIN actions = 1, pretty = 0 SELECT count() FROM t_steps_sibling WHERE t.safe != '' AND startsWith(t.val, '5')
    SETTINGS optimize_move_to_prewhere = 1, allow_reorder_prewhere_conditions = 1, move_all_conditions_to_prewhere = 1,
             use_statistics = 0
  ")

  order_sibling_throwing=$(first_prewhere_function "
    EXPLAIN actions = 1, pretty = 0 SELECT count() FROM t_steps_sibling WHERE t.safe != '' AND toUInt64(t.val) > 50
    SETTINGS optimize_move_to_prewhere = 1, allow_reorder_prewhere_conditions = 1, move_all_conditions_to_prewhere = 1,
             use_statistics = 0
  ")

  ${CLICKHOUSE_CLIENT} -q "
    -- t.val is smaller than t.safe, so cost order puts the condition on it first unless it is kept behind its guard.
    SELECT 'sibling cannot throw reordered', '$order_sibling_safe' = 'startsWith';
    SELECT 'sibling throwing guarded', '$order_sibling_throwing' = 'notEquals';

    DROP TABLE t_steps_sibling;
  "
done
