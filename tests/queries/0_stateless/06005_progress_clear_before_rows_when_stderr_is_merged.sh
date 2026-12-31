#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# When stderr is merged into stdout, the progress line and the result rows share one stream.
# The progress line must be cleared before every block, otherwise the rows are appended to it.
check_no_mixed_progress()
{
    local label="$1"
    shift
    "$@" 2>&1 \
        | LC_ALL=C awk -v label="$label" '
            {
                progress += gsub(/ Progress: /, "");
                mixed += gsub(/[^[:cntrl:]]\033\[K[0-9]/, "");
            }
            END {
                print label ": " (progress >= 10 ? "progress rendered" : "progress not rendered: " progress);
                print label ": " (mixed == 0 ? "no rows mixed with progress" : "rows mixed with progress: " mixed);
            }'
}

check_no_mixed_progress "stdout" \
    ${CLICKHOUSE_LOCAL} --progress=err --max_block_size 1 --query "SELECT number FROM numbers(100)"

OUTFILE="${CLICKHOUSE_TMP}/06005_progress_clear_before_rows_when_stderr_is_merged.tsv"
rm -f "$OUTFILE"
trap 'rm -f "$OUTFILE"' EXIT

check_no_mixed_progress "INTO OUTFILE AND STDOUT" \
    ${CLICKHOUSE_LOCAL} --progress=err --max_block_size 1 \
        --query "SELECT number FROM numbers(100) INTO OUTFILE '${OUTFILE}' TRUNCATE AND STDOUT FORMAT TSV"
