#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `additional_result_filter` filters the final result, so a set operation requested up to an
# intermediate stage returns the same intermediate columns and rows with and without it.

for filter in "" "a = 1"
do
    echo "additional_result_filter: '$filter'"

    # The aggregate function states, not the finalized counts.
    $CLICKHOUSE_CLIENT --stage with_mergeable_state --format TSVWithNamesAndTypes --query "
        SELECT count() AS a FROM numbers(3) UNION ALL SELECT count() AS a FROM numbers(4)
        SETTINGS additional_result_filter = '$filter'" | sed -n '2p'

    # The rows before `WHERE`.
    $CLICKHOUSE_CLIENT --stage fetch_columns --query "
        SELECT number AS a FROM numbers(2) WHERE number = 1 UNION ALL SELECT number AS a FROM numbers(2) WHERE number = 1
        SETTINGS additional_result_filter = '$filter'" | sort
done
