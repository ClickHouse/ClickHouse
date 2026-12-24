#!/usr/bin/env bash
# The minimum merge width of the Simple merge selector, which `max_parts_to_merge_at_once` caps.
# Specification: the comment on `small_parts_min_count` in
# src/Storages/MergeTree/Compaction/MergeSelectors/SimpleMergeSelector.h and the
# `min_parts_to_merge_at_once`, `merge_selector_small_parts_threshold`,
# `merge_selector_small_parts_min_count`, `merge_selector_base` and
# `min_partition_age_to_force_merge_seconds` blocks of src/Storages/MergeTree/MergeTreeSettings.cpp.
# No assertion waits for a background merge: in every table below the background selector can
# only withhold a merge, never assign one, so each part count is settled when it is read. The
# merges that the test does assert are the ones an explicit OPTIMIZE performs synchronously.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

parts_of()
{
    echo "(SELECT count() FROM system.parts
           WHERE active AND database = currentDatabase() AND table = '$1')"
}

$CLICKHOUSE_CLIENT --query "
-- Fresh parts below the threshold are merged only in batches of 8 or more. With base = 1 that
-- gate is the only thing that holds the 3 parts of this table back.
CREATE TABLE all_small (s String) ENGINE = MergeTree ORDER BY tuple()
SETTINGS merge_selector_algorithm = 'Simple', merge_selector_base = 1,
         merge_selector_small_parts_min_count = 8, merge_selector_small_parts_threshold = 1048576;

-- The same gate, but the range that ends in the large part below is not an all-small one, so the
-- gate does not apply to it and the default base decides alone. Every range of these 4 parts is
-- dominated by one part, so its sum/max ratio stays under 4 and never reaches the base of 5.
CREATE TABLE small_with_large (s String) ENGINE = MergeTree ORDER BY tuple()
SETTINGS merge_selector_algorithm = 'Simple',
         merge_selector_small_parts_min_count = 8, merge_selector_small_parts_threshold = 1048576;

-- A cap below the minimum width is a contradictory configuration that is not compensated for:
-- no range of 2 parts reaches the floor of 4, so nothing is merged.
CREATE TABLE cap_below_min (k UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS merge_selector_algorithm = 'Simple', merge_selector_base = 1,
         max_parts_to_merge_at_once = 2, min_parts_to_merge_at_once = 4,
         merge_selector_small_parts_min_count = 4, merge_selector_small_parts_threshold = 1048576,
         merge_selector_enable_heuristic_to_lower_max_parts_to_merge_at_once = 0,
         min_partition_age_to_force_merge_seconds = 600;

-- The stochastic selector slides its window over the parts instead of taking the last ones.
CREATE TABLE sliding_window (k UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS merge_selector_algorithm = 'StochasticSimple', merge_selector_window_size = 2;
"

$CLICKHOUSE_CLIENT --query "
INSERT INTO all_small VALUES ('a');
INSERT INTO all_small VALUES ('bb');
INSERT INTO all_small VALUES ('ccc');
INSERT INTO small_with_large VALUES ('a');
INSERT INTO small_with_large VALUES ('bb');
INSERT INTO small_with_large VALUES ('ccc');
INSERT INTO cap_below_min VALUES (1);
INSERT INTO cap_below_min VALUES (2);
INSERT INTO cap_below_min VALUES (3);
INSERT INTO cap_below_min VALUES (4);
INSERT INTO sliding_window VALUES (1);
INSERT INTO sliding_window VALUES (2);
"

# One part of about 4 MB, two orders of magnitude above the threshold of its table: this is the
# part that makes the range enumerated around it stop being an all-small one.
$CLICKHOUSE_CLIENT --query "INSERT INTO small_with_large SELECT randomPrintableASCII(500) FROM numbers(10000)"

$CLICKHOUSE_CLIENT --query "
SELECT 'all small', $(parts_of all_small), (SELECT sum(length(s)) FROM all_small);
SELECT 'small with large', $(parts_of small_with_large), (SELECT sum(length(s)) FROM small_with_large);
"

# Both parts are within the window, so the selector offers them to an explicit OPTIMIZE.
$CLICKHOUSE_CLIENT --query "
OPTIMIZE TABLE sliding_window;
SELECT 'sliding window', $(parts_of sliding_window), (SELECT sum(k) FROM sliding_window);
"

# Aggressive selection (OPTIMIZE without FINAL) waives the batch minimum of the fresh small parts
# and selects with base = 1, so both tables above collapse into one part - the batching gate and
# the base are a background policy, not a restriction on an explicit request.
$CLICKHOUSE_CLIENT --query "
OPTIMIZE TABLE all_small;
OPTIMIZE TABLE small_with_large;
SELECT 'all small optimized', $(parts_of all_small), (SELECT sum(length(s)) FROM all_small);
SELECT 'small with large optimized', $(parts_of small_with_large), (SELECT sum(length(s)) FROM small_with_large);
"

# An explicit OPTIMIZE does not resolve the contradiction of the cap: it waives the batch minimum
# of the fresh small parts, but not the floor of `min_parts_to_merge_at_once`.
$CLICKHOUSE_CLIENT --query "
OPTIMIZE TABLE cap_below_min;
SELECT 'cap below min', $(parts_of cap_below_min), (SELECT sum(k) FROM cap_below_min);
"

$CLICKHOUSE_CLIENT --query "
DROP TABLE all_small;
DROP TABLE small_with_large;
DROP TABLE cap_below_min;
DROP TABLE sliding_window;
"
