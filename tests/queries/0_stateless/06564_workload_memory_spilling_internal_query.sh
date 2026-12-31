#!/usr/bin/env bash
# Tags: long, no-parallel
# The singleton `MEMORY RESERVATION` resource is created and dropped by these tests.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

workload=w_$CLICKHOUSE_TEST_UNIQUE_NAME

function cleanup()
{
  $CLICKHOUSE_CLIENT -nm -q "DROP DICTIONARY IF EXISTS dict_sorted_source; DROP WORKLOAD $workload" >& /dev/null || :
  $CLICKHOUSE_CLIENT -q "DROP RESOURCE IF EXISTS memory" >& /dev/null || :
}
trap cleanup EXIT

function sort_parts()
{
  $CLICKHOUSE_CLIENT -q "SELECT sum(value) FROM system.events WHERE event = 'ExternalSortWritePart'"
}

# The source query of a dictionary is an internal query: it has no memory reservation, so the workload scheduler cannot
# ask it to spill. Its static threshold applies, although the query that loads the dictionary has a reservation.
$CLICKHOUSE_CLIENT -nm -q "
CREATE OR REPLACE RESOURCE memory (MEMORY RESERVATION);
CREATE OR REPLACE WORKLOAD $workload SETTINGS max_memory = '4Gi', max_memory_before_spill = '16Mi';
CREATE OR REPLACE DICTIONARY dict_sorted_source (id UInt64, value UInt64)
PRIMARY KEY id
SOURCE(CLICKHOUSE(QUERY '
  SELECT number AS id, number AS value FROM numbers(1000000) ORDER BY number DESC
  SETTINGS max_threads = 1, max_bytes_before_external_sort = 1048576, max_bytes_ratio_before_external_sort = 0'))
LAYOUT(HASHED()) LIFETIME(0);
"

before=$(sort_parts)
$CLICKHOUSE_CLIENT --workload "$workload" --enable_workload_memory_spilling 1 -q "SELECT dictGet('dict_sorted_source', 'value', toUInt64(42))"
after=$(sort_parts)
echo "spilled: $((after > before))"
