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

# When WHERE is moved to PREWHERE, a condition on one subcolumn guards a throwing condition on its sibling,
# a condition that cannot throw does not need it.
${CLICKHOUSE_CLIENT} -q "
  DROP TABLE IF EXISTS t_steps_sibling;

  -- enable_adaptive_codec_selection = 0: the order of the conditions follows the compressed column sizes.
  CREATE TABLE t_steps_sibling (id UInt64, t Tuple(safe String, val String))
  ENGINE = MergeTree ORDER BY id
  SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0,
           ratio_of_defaults_for_sparse_serialization = 1.0, enable_adaptive_codec_selection = 0;

  INSERT INTO t_steps_sibling
  SELECT number, if(number % 3 = 0, ('', 'n/a'), (hex(sipHash128(toString(number))), toString(number % 100))) FROM numbers(100000);

  OPTIMIZE TABLE t_steps_sibling FINAL;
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
query_id_starts_with_throwing=starts_with_throwing_$CLICKHOUSE_DATABASE
query_id_force_enable=force_enable_$CLICKHOUSE_DATABASE
query_id_no_read_ahead=no_read_ahead_$CLICKHOUSE_DATABASE
query_id_order_sensitive=order_sensitive_$CLICKHOUSE_DATABASE
query_id_cheap_after=cheap_after_$CLICKHOUSE_DATABASE
query_id_plain_column=plain_column_$CLICKHOUSE_DATABASE
query_id_shared_lookup=shared_lookup_$CLICKHOUSE_DATABASE
query_id_defer=defer_$CLICKHOUSE_DATABASE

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

# The step counts of a query log as read_steps prints them, followed by three flags of each step of the first PREWHERE
# actions dump. NEED_FILTER: 1 if the step filters the block before the next step runs, 0 if it leaves that to the
# reader. DEFER_FILTER: 1 if the step keeps the block whole and drops it only when no row passed.
# REMOVE_COLUMN: 0 if the step keeps its filter column, for example for the next step to take it.
steps_and_filters() {
  local steps
  steps=$(echo "$1" | sed -n 's/.*PREWHERE condition was split into \([0-9]*\) steps.*/\1/p' | sort -u | paste -sd,)
  echo "$steps:$(echo "$1" | grep -o 'NEED_FILTER: [01]' | head -n "${steps%%,*}" | sed 's/NEED_FILTER: //' | paste -sd,):$(
    echo "$1" | grep -o 'DEFER_FILTER: [01]' | head -n "${steps%%,*}" | sed 's/DEFER_FILTER: //' | paste -sd,):$(
    echo "$1" | grep -o 'REMOVE_COLUMN: [01]' | head -n "${steps%%,*}" | sed 's/REMOVE_COLUMN: //' | paste -sd,)"
}

# Runs the query and prints steps_and_filters of its log.
read_steps_need_filter() {
  # shellcheck disable=SC2086
  steps_and_filters "$(${CLICKHOUSE_CLIENT_TEST_LOGS} "${opts[@]}" --query_id "$1" -q "$2" 2>&1)"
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

# startsWith and LIKE with a constant pattern on a String cannot throw, so they get their own step, but the step
# before them does not filter: it keeps the block whole and drops it only when no row passed. A condition containing a
# function that is not known to be unable to throw keeps its own step, and the filter in front of it.
steps_starts_with=$(read_steps_need_filter "$query_id_starts_with" "
  SELECT count() FROM t_steps_group PREWHERE tags['k0'] != '' AND startsWith(tags['k1'], '1') FORMAT Null
")

steps_like=$(read_steps_need_filter "$query_id_like" "
  SELECT count() FROM t_steps_group PREWHERE tags['k0'] != '' AND tags['k1'] LIKE '1%' FORMAT Null
")

# The step in front of a throwing condition filters, which also applies the filter the step before it deferred.
steps_starts_with_throwing=$(read_steps_need_filter "$query_id_starts_with_throwing" "
  SELECT count() FROM t_steps_throwing
  PREWHERE tags['safe'] != '' AND startsWith(tags['val'], '') AND toUInt64(tags['val']) > 50
  FORMAT Null
")

# With force_enable every function is lazy, so being lazy gives a condition no step of its own.
steps_force_enable=$(read_steps "$query_id_force_enable" "
  SELECT count() FROM t_steps_group PREWHERE tags['k0'] != '' AND tags['k1'] != '' FORMAT Null
  SETTINGS short_circuit_function_evaluation = 'force_enable'
")

# The part lacks the column, so the reader fills it before any filter and cannot leave filters to later steps.
${CLICKHOUSE_CLIENT} -q "
  DROP TABLE IF EXISTS t_steps_missing;

  CREATE TABLE t_steps_missing (id UInt64)
  ENGINE = MergeTree ORDER BY id
  SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0,
           ratio_of_defaults_for_sparse_serialization = 1.0,
           map_serialization_version = 'basic', map_serialization_version_for_zero_level_parts = 'basic';

  INSERT INTO t_steps_missing SELECT number FROM numbers(1000);

  ALTER TABLE t_steps_missing ADD COLUMN tags Map(String, String);
"

steps_no_read_ahead=$(read_steps "$query_id_no_read_ahead" "
  SELECT count() FROM t_steps_missing PREWHERE tags['k0'] = '' AND startsWith(tags['k1'], '') FORMAT Null
")

# rand64 makes the result of that step depend on which rows it sees, so the step before it filters.
steps_order_sensitive=$(read_steps_need_filter "$query_id_order_sensitive" "
  SELECT count() FROM t_steps_group
  PREWHERE tags['k0'] != '' AND (startsWith(tags['k1'], '1') = bitAnd(rand64(), 1))
  FORMAT Null
")

# A cheap condition over the same column follows, which one step may evaluate first, so the conditions share a step.
steps_cheap_after=$(read_steps_need_filter "$query_id_cheap_after" "
  SELECT count() FROM t_steps_group
  PREWHERE startsWith(tags['k0'], '1') AND startsWith(tags['k1'], '1') AND tags['k2'] != ''
  FORMAT Null
")

# On a plain column one step already evaluates LIKE only on the rows the first condition keeps.
steps_plain_column=$(read_steps_need_filter "$query_id_plain_column" "
  SELECT count() FROM t_steps_top_k PREWHERE s < '5' AND s LIKE '%1%2%' FORMAT Null
")

# The LIKE condition reuses the lookup of the startsWith condition, so it joins the step of that condition.
steps_shared_lookup=$(read_steps_need_filter "$query_id_shared_lookup" "
  SELECT count() FROM t_steps_group
  PREWHERE tags['k0'] != '' AND startsWith(tags['k1'], '1') AND tags['k1'] LIKE '%2%'
  FORMAT Null
")

# Every other row passes the first condition, so no block is rejected entirely. The step in front of the startsWith
# condition keeps the block whole and only the second step filters it, so the reader filters the rows of each block
# once, and not again after the first step.
${CLICKHOUSE_CLIENT} -q "
  DROP TABLE IF EXISTS t_steps_defer;

  CREATE TABLE t_steps_defer (id UInt64, tags Map(String, String))
  ENGINE = MergeTree ORDER BY id
  SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0,
           ratio_of_defaults_for_sparse_serialization = 1.0,
           map_serialization_version = 'basic', map_serialization_version_for_zero_level_parts = 'basic';

  INSERT INTO t_steps_defer SELECT number, map('k0', toString(number % 2), 'k1', toString(number % 3)) FROM numbers(100000);

  OPTIMIZE TABLE t_steps_defer FINAL;
"

# shellcheck disable=SC2086
log_defer=$(${CLICKHOUSE_CLIENT_TEST_LOGS} "${opts[@]}" --query_id "$query_id_defer" -q "
  SELECT count() FROM t_steps_defer PREWHERE tags['k0'] = '0' AND startsWith(tags['k1'], '1') FORMAT Null
" 2>&1)
steps_defer=$(steps_and_filters "$log_defer")
rows_defer=$(echo "$log_defer" | grep -o 'applyFilter() num_rows before: [0-9]*' | awk '{s += $NF} END {print s + 0}')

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

  -- A condition that cannot throw gets its own step, but the step before it defers its filter.
  -- The second step reads no column, so the Map is still read once.
  SELECT 'startsWith split steps', '$steps_starts_with' = '2:0,1:1,0:0,1' AND ProfileEvents['RowsReadByPrewhereReaders'] = 100000
    FROM system.query_log
   WHERE current_database = currentDatabase() AND query_id = '$query_id_starts_with' AND type = 'QueryFinish';
  SELECT 'like split steps', '$steps_like' = '2:0,1:1,0:0,1';
  -- The reader filters the 100000 rows once: in the second step.
  SELECT 'startsWith step keeps the block', '$steps_defer' = '2:0,1:1,0:0,1' AND '$rows_defer' = '100000';
  -- The query finishes: toUInt64 sees only the rows both steps before it kept.
  SELECT 'startsWith before throwing steps', '$steps_starts_with_throwing' = '3:0,1,1:1,0,0:0,1,1'
         AND ProfileEvents['RowsReadByPrewhereReaders'] = 100000
    FROM system.query_log
   WHERE current_database = currentDatabase() AND query_id = '$query_id_starts_with_throwing' AND type = 'QueryFinish';
  SELECT 'force_enable grouped steps', '$steps_force_enable' = '1';
  SELECT 'no read ahead grouped steps', '$steps_no_read_ahead' = '1';
  SELECT 'split step with an order sensitive condition steps', '$steps_order_sensitive' = '2:1,1:0,0:1,1';
  SELECT 'cheap condition after it grouped steps', '$steps_cheap_after' = '1:1:0:1';
  SELECT 'plain column grouped steps', '$steps_plain_column' = '1:1:0:1';
  SELECT 'shared lookup steps', '$steps_shared_lookup' = '2:0,1:1,0:0,1';
  SELECT 'like column pattern split steps', '$steps_like_column' = '2';
  SELECT 'like invalid pattern split steps', '$steps_like_invalid' = '2';
  SELECT 'startsWith lower split steps', '$steps_starts_with_lower' = '2';
  SELECT 'enum key split steps', '$steps_enum_key' = '2';

  -- t.val is smaller than t.safe, so cost order puts the condition on it first unless it is kept behind its guard.
  SELECT 'sibling cannot throw reordered', '$order_sibling_safe' = 'startsWith';
  SELECT 'sibling throwing guarded', '$order_sibling_throwing' = 'notEquals';

  DROP TABLE t_steps_group;
  DROP TABLE t_steps_throwing;
  DROP TABLE t_steps_top_k;
  DROP TABLE t_steps_enum;
  DROP TABLE t_steps_sibling;
  DROP TABLE t_steps_missing;
  DROP TABLE t_steps_defer;
"
