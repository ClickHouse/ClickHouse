#!/usr/bin/env bash

# Predicates that a text index does not answer, or answers only in some parts, return the same as without the direct read from
# the index: for all kinds of predicates and columns, wherever the predicates are used, and with changed or hidden rows.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Abandon every dictionary scan of a pattern, and never use the index for phrases.
settings="
    SET use_skip_indexes = 1;
    SET max_rows_to_read = 0; -- the limit disables use_skip_indexes_on_data_read
    SET use_query_condition_cache = 0;
    SET use_text_index_like_evaluation_by_dictionary_scan = 1;
    SET text_index_like_max_postings_to_read = 0;
    SET text_index_like_min_pattern_length = 1;
    SET use_text_index_pattern_bypass_cache = 0;
    SET text_index_hint_max_selectivity = 0;
    SET apply_mutations_on_fly = 1;
"

queries="
    SELECT 'like', count(), sum(id) FROM tab WHERE s LIKE '%b1%' AND k = 3;
    SELECT 'ilike', count(), sum(id) FROM tab WHERE s ILIKE '%B1%' AND k = 3;
    SELECT 'startsWith', count(), sum(id) FROM tab WHERE startsWith(s, 'ab1') AND k = 3;
    SELECT 'endsWith', count(), sum(id) FROM tab WHERE endsWith(s, 'b1 cd') AND k = 3;
    SELECT 'match', count(), sum(id) FROM tab WHERE match(s, 'b[12]') AND k = 3;
    SELECT 'phrase', count(), sum(id) FROM tab WHERE hasPhrase(s, 'ab1 cd') AND k = 3;
    SELECT 'not', count(), sum(id) FROM tab WHERE NOT (s LIKE '%b1%') AND k = 3;
    SELECT 'or', count(), sum(id) FROM tab WHERE (s LIKE '%b1%' OR id % 10 = 0) AND k = 3;
    SELECT 'pattern and token', count(), sum(id) FROM tab WHERE s LIKE '%b1%' AND hasToken(s, 'ab15') AND k = 3;
    SELECT 'pattern or token', count(), sum(id) FROM tab WHERE (s LIKE '%b2%' OR hasToken(s, 'ab15')) AND k = 3;
    SELECT 'two patterns', count(), sum(id) FROM tab WHERE s LIKE '%b1%' AND s LIKE '%5%' AND k = 3;
    SELECT 'nullable', count(), sum(id) FROM tab WHERE n LIKE '%b1%' AND k = 3;
    SELECT 'not nullable', count(), sum(id) FROM tab WHERE NOT (n LIKE '%b1%') AND k = 3;
    SELECT 'low cardinality', count(), sum(id) FROM tab WHERE lc LIKE '%b1%' AND k = 3;
    SELECT 'array', count(), sum(id) FROM tab WHERE arrayExists(x -> x LIKE '%b1%', arr) AND k = 3;
    SELECT 'map', count(), sum(id) FROM tab WHERE arrayExists(x -> x LIKE '%b1%', mapValues(m)) AND k = 3;
    SELECT 'several columns', count(), sum(id) FROM tab WHERE s LIKE '%b1%' AND lc LIKE '%b%' AND n LIKE '%5%' AND k = 3;
    SELECT 'returned', count(), sum(cityHash64(s, n, lc)) FROM tab WHERE s LIKE '%b1%' AND n LIKE '%b%' AND k = 3;
    SELECT 'sorted', id, s, n FROM tab WHERE s LIKE '%b1%' AND k = 3 ORDER BY id DESC LIMIT 3;
    SELECT 'sorted by text', s, id FROM tab WHERE s LIKE '%b1%' AND k = 3 ORDER BY s DESC, id LIMIT 3;
    SELECT 'result', countIf(s LIKE '%b1%'), sum(id * (s LIKE '%b1%')) FROM tab WHERE k = 3 AND s LIKE '%b%';
    SELECT 'result only', countIf(s LIKE '%b1%'), countIf(n LIKE '%b1%') FROM tab WHERE hasToken(s, 'cd');
    SELECT 'user prewhere', count(), sum(id) FROM tab PREWHERE s LIKE '%b1%' AND k = 3;
    SELECT 'user prewhere returned', sum(s LIKE '%b1%'), sum(length(s)) FROM tab PREWHERE s LIKE '%b1%' AND k = 3 WHERE n LIKE '%b%';
    SELECT 'filter', count(), sum(id) FROM tab WHERE s LIKE '%b1%' AND k = 3 SETTINGS optimize_move_to_prewhere = 0;
    SELECT 'nullable filter', count(), sum(id) FROM tab WHERE n LIKE '%b1%' AND k = 3 SETTINGS optimize_move_to_prewhere = 0;
    SELECT 'nullable count', count() FROM tab WHERE n LIKE '%b1%';
    SELECT 'one step', count(), sum(length(s)) FROM tab WHERE s LIKE '%b1%' AND k = 3 SETTINGS enable_multiple_prewhere_read_steps = 0;
    SELECT 'final', count(), sum(length(s)) FROM tab FINAL WHERE s LIKE '%b1%' AND k = 3;
"

check()
{
    local direct_read="$settings SET query_plan_direct_read_from_text_index = 1;"
    local expected
    expected=$($CLICKHOUSE_CLIENT -q "$settings SET query_plan_direct_read_from_text_index = 0; $queries" 2>&1)

    if [ "$(echo "$expected" | cut -f 1 | sort -u | wc -l)" != 29 ]; then
        echo "$1: unexpected result without the direct read"
        echo "$expected"
    fi

    for on_data_read in 0 1; do
        local result
        result=$($CLICKHOUSE_CLIENT -q "$direct_read SET use_skip_indexes_on_data_read = $on_data_read; $queries" 2>&1)
        if [ "$result" == "$expected" ]; then
            echo "$1, use_skip_indexes_on_data_read = $on_data_read: OK"
        else
            echo "$1, use_skip_indexes_on_data_read = $on_data_read: FAIL"
            diff <(echo "$expected") <(echo "$result")
        fi
    done
}

for part_type in wide compact; do
    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS tab;
        CREATE TABLE tab
        (
            id UInt64,
            k UInt8,
            s String,
            n Nullable(String),
            lc LowCardinality(String),
            arr Array(String),
            m Map(String, String)
        )
        ENGINE = ReplacingMergeTree ORDER BY id
        SETTINGS index_granularity = 128, min_bytes_for_wide_part = $([ $part_type == wide ] && echo 0 || echo "'1Gi'"), min_rows_for_wide_part = 0,
            enable_block_number_column = 1, enable_block_offset_column = 1, allow_experimental_text_index_phrase_search = 1;

        SYSTEM STOP MERGES tab;

        INSERT INTO tab
        SELECT
            number AS id, number % 7 AS k, concat('ab', toString(number % 100), ' cd') AS s, if(number % 11 = 0, NULL, s) AS n,
            s AS lc, [s, 'x'] AS arr, map('key', s) AS m
        FROM numbers(3000);

        ALTER TABLE tab
            ADD INDEX idx_s(s) TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1),
            ADD INDEX idx_n(n) TYPE text(tokenizer = splitByNonAlpha),
            ADD INDEX idx_lc(lc) TYPE text(tokenizer = splitByNonAlpha),
            ADD INDEX idx_arr(arr) TYPE text(tokenizer = array),
            ADD INDEX idx_m(mapValues(m)) TYPE text(tokenizer = array);

        INSERT INTO tab
        SELECT
            number AS id, number % 7 AS k, concat('ab', toString(number % 100), ' cd') AS s, if(number % 11 = 0, NULL, s) AS n,
            s AS lc, [s, 'x'] AS arr, map('key', s) AS m
        FROM numbers(2500, 10000);
    "
    check "$part_type parts"

    $CLICKHOUSE_CLIENT -q "
        SET lightweight_deletes_sync = 0, mutations_sync = 0, alter_sync = 0;
        ALTER TABLE tab UPDATE s = concat('zab1', toString(id % 10), ' cd'), n = NULL WHERE id % 13 = 0;
    "
    check "$part_type parts, mutation on the fly"

    $CLICKHOUSE_CLIENT -q "
        SYSTEM START MERGES tab;
        ALTER TABLE tab UPDATE k = k WHERE 0 SETTINGS mutations_sync = 2;
        SYSTEM STOP MERGES tab;
        SET enable_lightweight_update = 1;
        UPDATE tab SET s = concat('yab1', toString(id % 10), ' cd') WHERE id % 17 = 0;
    "
    check "$part_type parts, patch parts"

    $CLICKHOUSE_CLIENT -q "
        SYSTEM START MERGES tab;
        SET mutations_sync = 2, lightweight_deletes_sync = 2;
        ALTER TABLE tab APPLY PATCHES;
        DELETE FROM tab WHERE id % 5 = 0 SETTINGS lightweight_delete_mode = 'alter_update';
        CREATE ROW POLICY policy_06429 ON tab USING length(s) < 8 AND id % 3 != 0 TO ALL;
    "
    check "$part_type parts, lightweight delete and row policy"
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY policy_06429 ON tab"
done

$CLICKHOUSE_CLIENT -q "DROP TABLE tab"
