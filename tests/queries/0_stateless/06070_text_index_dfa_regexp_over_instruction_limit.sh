#!/usr/bin/env bash

# A text index can evaluate a `LIKE` pattern by scanning the dictionary with a DFA built from the pattern
# (setting `use_text_index_like_evaluation_by_dictionary_scan`, see its description in `src/Core/Settings.cpp`).
# The DFA is bounded: `TextIndexDictionaryDFA::fromRegexp` hands its memory budget to RE2's `CompileToProg`,
# which refuses to compile a program that does not fit. A pattern with thousands of single-character wildcards
# needs more RE2 instructions than the budget allows, so no DFA is available for it.
#
# Documented contract (`src/Storages/MergeTree/TextIndexDictionaryDFA.h`): a missing DFA means "use the regular
# dictionary scan", it must never be read as "no token matches". So the row must still be found: the result with
# the index must equal the result without it.
#
# The second half of the test runs a short pattern over the same data, for which the DFA does fit the budget and
# is built completely. Both halves must return the same count as a scan without the index.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
DROP TABLE IF EXISTS text_dfa_regexp_limit;
CREATE TABLE text_dfa_regexp_limit (id UInt32, body String,
    INDEX idx body TYPE text(tokenizer = array, dictionary_block_size = 4))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 4;
INSERT INTO text_dfa_regexp_limit SELECT number, concat('filler', toString(number)) FROM numbers(512);
INSERT INTO text_dfa_regexp_limit VALUES (1000, concat('a', repeat('x', 4000)));
OPTIMIZE TABLE text_dfa_regexp_limit FINAL;
"

# 'a' followed by 4000 '_'. Each '_' becomes '.' in the regexp and costs several RE2 instructions in UTF-8 mode,
# which is far beyond the instruction budget derived from the per-pattern DFA memory limit.
PATTERN="a$(printf '_%.0s' $(seq 1 4000))"

# `use_text_index_like_evaluation_by_dictionary_scan` sends the pattern to the dictionary scan, and
# `optimize_rewrite_like_perfect_affix` must not rewrite it; the remaining settings keep the chosen path
# deterministic under the test randomizer, which randomizes all of them.
SETTINGS="use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, use_query_condition_cache = 0,
    optimize_rewrite_like_perfect_affix = 0, use_text_index_like_evaluation_by_dictionary_scan = 1,
    text_index_like_min_pattern_length = 1, query_plan_direct_read_from_text_index = 1,
    query_plan_text_index_add_hint = 1, max_threads = 1"

echo "no dfa, index on"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM text_dfa_regexp_limit WHERE body LIKE '${PATTERN}' SETTINGS ${SETTINGS}"
echo "no dfa, index off"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM text_dfa_regexp_limit WHERE body LIKE '${PATTERN}' SETTINGS ${SETTINGS}, use_skip_indexes = 0"

# The same data with a pattern of three characters: its RE2 program is tiny, so the DFA is built completely and
# the dictionary scan really uses it to skip dictionary blocks. Only the long row starts with 'a' and ends in 'x'.
echo "complete dfa, index on"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM text_dfa_regexp_limit WHERE body LIKE 'a%x' SETTINGS ${SETTINGS}"
echo "complete dfa, index off"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM text_dfa_regexp_limit WHERE body LIKE 'a%x' SETTINGS ${SETTINGS}, use_skip_indexes = 0"

$CLICKHOUSE_CLIENT -q "DROP TABLE text_dfa_regexp_limit"
