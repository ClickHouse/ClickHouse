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
from external_merge_fan_in import check


# Intermediate merges combine the files in size order, so the final merge ranks the rows of a group by the
# input order: the two largest values of each key stay, and the result is sorted back. The order columns
# rank them when the spilled rows carry them without a collation, and arrival numbers otherwise: `v + 1` is
# dropped below the `LIMIT BY`, and `s` sorts like `v` but with a collation. Parallel `LIMIT BY` would move
# the projection that drops `v + 1` above the `LIMIT BY`, so it is disabled.
for name, columns, order, restore in (
        ('limit_by_order_columns', 'k, v', 'v DESC', 'by sort columns'),
        ('limit_by_order_arrival', 'k, v', 'v + 1 DESC', 'by arrival numbers'),
        ('limit_by_order_collation', 'k, v, s', "s DESC COLLATE 'en'", 'by arrival numbers')):
    _, log = check(name, f'''
        SELECT count(), groupArray(v) = arrayReverse(range(30768, 32768)) FROM
        (SELECT {columns} FROM
         (SELECT number % 1000 AS k, number AS v, leftPad(toString(number), 5, '0') AS s FROM numbers(32768))
         ORDER BY {order} LIMIT 2 BY k)
        ''', '2000\t1', extra=('--allow_parallel_limit_by=0',))
    assert f'restore input order: {restore}' in log, (name, log[-10000:])
PY
