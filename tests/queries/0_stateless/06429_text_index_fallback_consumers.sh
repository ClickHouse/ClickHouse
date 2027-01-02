#!/usr/bin/env bash

# Predicates that a text index does not answer, or answers only in some parts, return the same as without the direct read
# from the index: for all kinds of predicates and columns, and wherever the predicates are used.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./text_index_fallback.lib
. "$CUR_DIR"/text_index_fallback.lib

create_text_index_fallback_table

check_text_index_fallback "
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

$CLICKHOUSE_CLIENT -q "DROP TABLE tab"
