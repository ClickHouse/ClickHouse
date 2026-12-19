#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# When stderr is merged into stdout, the progress line and the result rows share one stream.
# The progress line must be cleared before every block, otherwise the rows are appended to it.
${CLICKHOUSE_LOCAL} --progress=err --max_block_size 1 --query "SELECT number FROM numbers(100)" 2>&1 \
    | LC_ALL=C awk '
        {
            progress += gsub(/ Progress: /, "");
            mixed += gsub(/[^[:cntrl:]]\033\[K[0-9]/, "");
        }
        END {
            print (progress >= 10 ? "progress rendered" : "progress not rendered: " progress);
            print (mixed == 0 ? "no rows mixed with progress" : "rows mixed with progress: " mixed);
        }'
