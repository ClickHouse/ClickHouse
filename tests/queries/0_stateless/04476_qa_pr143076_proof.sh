#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: Arrow is not available in fasttest builds.

# With case-insensitive column matching, declaring the columns of an Arrow file in another case than the file must cost
# about as much as declaring them as spelled in the file, not one comparison per (declared column, file column) pair.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

set -e

DIR="${CLICKHOUSE_TEST_UNIQUE_NAME}"
trap 'rm -rf "${CLICKHOUSE_USER_FILES_UNIQUE:?}"' EXIT

columns() { echo "arrayStringConcat(arrayMap(i -> concat('$1', i, ' Int32'), range(1, 3001)), ', ')"; }

$CLICKHOUSE_CLIENT -q "
    INSERT INTO FUNCTION file('$DIR/f_{_partition_id}.arrow', 'Arrow') PARTITION BY C1
    SELECT * FROM format(CSV, $(columns C),
        arrayStringConcat(arrayMap(k -> arrayStringConcat(arrayMap(i -> if(i = 1, k, i), range(1, 3001)), ','), range(1, 11)), '\n'))"

for run in 1 2 3; do
    for arm in exact folded; do
        prefix=C
        [ "$arm" = folded ] && prefix=c
        $CLICKHOUSE_CLIENT --query_id "${CLICKHOUSE_DATABASE}-04476-${arm}-${run}" -q "
            SELECT sum(arraySum(array(*))), count() FROM file('$DIR/*.arrow', 'Arrow', $(columns $prefix))
            SETTINGS max_threads = 1, input_format_arrow_case_insensitive_column_matching = 1"
    done
done

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"

# Minimum CPU time of each read. On a release build the folded read costs 8.5x the exact one when every name scans
# all fields of the file, and about 1x with a hash lookup per name.
$CLICKHOUSE_CLIENT -q "
    SELECT if(folded < 3 * exact, 'OK', format('The folded read took {}x the CPU time of the exact read', round(folded / exact, 1)))
    FROM
    (
        SELECT minIf(cpu, arm = 'exact') AS exact, minIf(cpu, arm = 'folded') AS folded
        FROM
        (
            SELECT
                extract(query_id, '-(exact|folded)-') AS arm,
                ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds'] AS cpu
            FROM system.query_log
            WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
                AND startsWith(query_id, '${CLICKHOUSE_DATABASE}-04476-')
        )
        HAVING count() = 6
    )"
