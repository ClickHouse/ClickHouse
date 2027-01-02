#!/usr/bin/env bash

# Predicates that a text index does not answer, or answers only in some parts, return the same as without the direct read
# from the index when rows of the parts are changed or hidden: by a mutation on the fly, by patch parts, by a lightweight
# delete and by a row policy.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./text_index_fallback.lib
. "$CUR_DIR"/text_index_fallback.lib

queries="
    SELECT 'like', count(), sum(id) FROM tab WHERE s LIKE '%b1%' AND k = 3;
    SELECT 'phrase', count(), sum(id) FROM tab WHERE hasPhrase(s, 'ab1 cd') AND k = 3;
    SELECT 'several columns', count(), sum(id) FROM tab WHERE s LIKE '%b1%' AND lc LIKE '%b%' AND n LIKE '%5%' AND k = 3;
    SELECT 'returned', count(), sum(cityHash64(s, n, lc)) FROM tab WHERE s LIKE '%b1%' AND n LIKE '%b%' AND k = 3;
    SELECT 'result', countIf(s LIKE '%b1%'), sum(id * (s LIKE '%b1%')) FROM tab WHERE k = 3 AND s LIKE '%b%';
    SELECT 'result only', countIf(s LIKE '%b1%'), countIf(n LIKE '%b1%') FROM tab WHERE hasToken(s, 'cd');
    SELECT 'user prewhere', count(), sum(length(s)) FROM tab PREWHERE s LIKE '%b1%' AND k = 3;
    SELECT 'nullable filter', count(), sum(id) FROM tab WHERE n LIKE '%b1%' AND k = 3 SETTINGS optimize_move_to_prewhere = 0;
    SELECT 'final', count(), sum(length(s)) FROM tab FINAL WHERE s LIKE '%b1%' AND k = 3;
"

create_text_index_fallback_table

echo "mutation on the fly"
$CLICKHOUSE_CLIENT -q "
    SET mutations_sync = 0, alter_sync = 0;
    ALTER TABLE tab UPDATE s = concat('zab1', toString(id % 10), ' cd'), n = NULL WHERE id % 13 = 0;
"
check_text_index_fallback "$queries"

echo "patch parts"
$CLICKHOUSE_CLIENT -q "
    SYSTEM START MERGES tab;
    ALTER TABLE tab UPDATE k = k WHERE 0 SETTINGS mutations_sync = 2;
    SYSTEM STOP MERGES tab;
    SET enable_lightweight_update = 1;
    UPDATE tab SET s = concat('yab1', toString(id % 10), ' cd') WHERE id % 17 = 0;
"
check_text_index_fallback "$queries"

echo "lightweight delete and row policy"
$CLICKHOUSE_CLIENT -q "
    SYSTEM START MERGES tab;
    SET mutations_sync = 2, lightweight_deletes_sync = 2;
    ALTER TABLE tab APPLY PATCHES;
    DELETE FROM tab WHERE id % 5 = 0 SETTINGS lightweight_delete_mode = 'alter_update';
    CREATE ROW POLICY policy_06493 ON tab USING length(s) < 8 AND id % 3 != 0 TO ALL;
"
check_text_index_fallback "$queries"

$CLICKHOUSE_CLIENT -q "
    DROP ROW POLICY policy_06493 ON tab;
    DROP TABLE tab;
"
