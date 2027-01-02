#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Use an engine configuration default different from the compiled default.
$CLICKHOUSE_LOCAL --query "
    SET allow_statistics = 1;
    SET allow_non_metadata_alters = 0;
    CREATE TABLE tab (n UInt64, s String, reset_n UInt64) ENGINE = MergeTree ORDER BY n;
    ALTER TABLE tab ADD STATISTICS n, s;
    ALTER TABLE tab MODIFY SETTING auto_statistics_types = '';
    SELECT 'inherited', name, if(empty(statistics), 'none', statistics) FROM system.columns
    WHERE database = currentDatabase() AND table = 'tab' ORDER BY name;

    ALTER TABLE tab MODIFY SETTING auto_statistics_types = 'basic';
    ALTER TABLE tab (MODIFY SETTING auto_statistics_types = DEFAULT), (ADD STATISTICS reset_n);
    ALTER TABLE tab MODIFY SETTING auto_statistics_types = '';
    DETACH TABLE tab;
    ATTACH TABLE tab;
    SELECT 'reset', name, if(empty(statistics), 'none', statistics) FROM system.columns
    WHERE database = currentDatabase() AND table = 'tab' ORDER BY name;
" -- --merge_tree.auto_statistics_types=tdigest,uniq_v2
