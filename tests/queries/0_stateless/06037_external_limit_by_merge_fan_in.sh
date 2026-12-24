#!/usr/bin/env bash
# Tags: long

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

LOCAL_DIR=$(mktemp -d "${CLICKHOUSE_TMP}/external-merge-fan-in.XXXXXX")
export LOCAL_DIR
trap 'rm -rf "${LOCAL_DIR}"' EXIT

PYTHONPATH="$CUR_DIR/helpers" python3 - <<'PY'
import re

from external_merge_fan_in import check


# Without an input order, a group keeps any rows of its window. Input runs repeat the keys across run
# boundaries, and intermediate merges keep the first `offset + length` rows of each group.
for name, clause in (('limit_by', 'LIMIT 2 BY k'), ('limit_by_offset', 'LIMIT 2 OFFSET 1 BY k')):
    check(name, f'''
        SELECT count(), sum(c), min(c), max(c), sum(bad), sum(u) FROM
        (SELECT k, count() AS c, countIf(v % 1000 != k) AS bad, uniqExact(v) AS u
         FROM (SELECT number % 1000 AS k, number AS v FROM numbers(32768) {clause}) GROUP BY k)
        ''', '1000\t2000\t2\t2\t0\t2000')

# A larger threshold lets hashing count rows of every group before the spill. The seen runs carry these
# counts through intermediate merges, so the final merge adds only the rows that the window has room for.
_, log = check('limit_by_seen', '''
    SELECT count(), sum(c), min(c), max(c) FROM
    (SELECT k, count() AS c FROM
     (SELECT concat(repeat('x', 128), toString(number % 262144)) AS k FROM numbers(1048576) LIMIT 2 BY k)
     GROUP BY k)
    ''', '262144\t524288\t2\t2', extra=('--max_bytes_before_external_limit_by=67108864',))
assert re.search(r'Extracting [1-9]\d* LIMIT BY seen groups', log), log
PY
