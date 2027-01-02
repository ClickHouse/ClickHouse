#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the polyglot dialect requires Rust

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

POLYGLOT_OPTS=(--enable_polyglot_dialect 1 --dialect polyglot --polyglot_dialect postgresql)

$CLICKHOUSE_CLIENT "${POLYGLOT_OPTS[@]}" -q "SELECT 7 / (7 / 2), 7 / 2 / 2, COALESCE(7 / 2, 0) / 2, (7 & 3) / 2"
$CLICKHOUSE_CLIENT "${POLYGLOT_OPTS[@]}" -q "SELECT CASE 1 WHEN 0 THEN 1 / 0 WHEN 1 THEN 1 ELSE 2 / 0 END"
$CLICKHOUSE_CLIENT "${POLYGLOT_OPTS[@]}" -q "SELECT array_remove(ARRAY[1, NULL, 2], NULL), array_remove(ARRAY[1, NULL, 2], 1)"
$CLICKHOUSE_CLIENT "${POLYGLOT_OPTS[@]}" -q "SELECT ARRAY[1, 2, 3]::text[]"

# An explicit ALL must override the session default.
$CLICKHOUSE_CLIENT "${POLYGLOT_OPTS[@]}" --intersect_default_mode DISTINCT -q \
    "(SELECT 1 UNION ALL SELECT 1) INTERSECT ALL (SELECT 1 UNION ALL SELECT 1)"
$CLICKHOUSE_CLIENT "${POLYGLOT_OPTS[@]}" --except_default_mode DISTINCT -q \
    "(SELECT 1 UNION ALL SELECT 1) EXCEPT ALL (SELECT 1)"
