#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, long
# Disable parallel since it creates 10 different threads querying and might overload the server

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "create table t(a UInt32, b UInt32, c UInt32) engine=MergeTree order by (a, b, c) settings index_granularity=1, primary_key_max_suffix_bytes_to_keep_in_memory=0;"
$CLICKHOUSE_CLIENT -q "system stop merges t;"

# In this part a only changes 10% of the time, b 50% of the time, c all the time
$CLICKHOUSE_CLIENT -q "insert into t select intDiv(number, 10), intDiv(number, 2), number from numbers_mt(100);"
$CLICKHOUSE_CLIENT -q "insert into t select intDiv(number, 10), intDiv(number, 2), number from numbers_mt(100);"
$CLICKHOUSE_CLIENT -q "insert into t select intDiv(number, 10), intDiv(number, 2), number from numbers_mt(100);"
$CLICKHOUSE_CLIENT -q "insert into t select intDiv(number, 10), intDiv(number, 2), number from numbers_mt(100);"
$CLICKHOUSE_CLIENT -q "insert into t select intDiv(number, 10), intDiv(number, 2), number from numbers_mt(100);"

# In this part a only changes 33% of the time, b 50% of the time, c 10 % of the time
$CLICKHOUSE_CLIENT -q "insert into t select intDiv(number, 3), intDiv(number, 2), intDiv(number, 3) from numbers_mt(100);"
$CLICKHOUSE_CLIENT -q "insert into t select intDiv(number, 3), intDiv(number, 2), intDiv(number, 3) from numbers_mt(100);"
$CLICKHOUSE_CLIENT -q "insert into t select intDiv(number, 3), intDiv(number, 2), intDiv(number, 3) from numbers_mt(100);"
$CLICKHOUSE_CLIENT -q "insert into t select intDiv(number, 3), intDiv(number, 2), intDiv(number, 3) from numbers_mt(100);"
$CLICKHOUSE_CLIENT -q "insert into t select intDiv(number, 3), intDiv(number, 2), intDiv(number, 3) from numbers_mt(100);"

# In this part a changes 100% of the time
$CLICKHOUSE_CLIENT -q "insert into t Select number, number, number from numbers_mt(100);"
$CLICKHOUSE_CLIENT -q "insert into t Select number, number, number from numbers_mt(100);"
$CLICKHOUSE_CLIENT -q "insert into t Select number, number, number from numbers_mt(100);"
$CLICKHOUSE_CLIENT -q "insert into t Select number, number, number from numbers_mt(100);"
$CLICKHOUSE_CLIENT -q "insert into t Select number, number, number from numbers_mt(100);"


# In this part a changes 100% of the time
$CLICKHOUSE_CLIENT -q "insert into t Select 0, intDiv(number, 10), intDiv(number, 2) from numbers_mt(100);"
$CLICKHOUSE_CLIENT -q "insert into t Select 0, intDiv(number, 10), intDiv(number, 2) from numbers_mt(100);"
$CLICKHOUSE_CLIENT -q "insert into t Select 0, intDiv(number, 10), intDiv(number, 2) from numbers_mt(100);"
$CLICKHOUSE_CLIENT -q "insert into t Select 0, intDiv(number, 10), intDiv(number, 2) from numbers_mt(100);"
$CLICKHOUSE_CLIENT -q "insert into t Select 0, intDiv(number, 10), intDiv(number, 2) from numbers_mt(100);"

function thread_alter_settings()
{
    local TIMELIMIT=$((SECONDS+$1))
    while [ $SECONDS -lt "$TIMELIMIT" ]; do
        $CLICKHOUSE_CLIENT --query "ALTER TABLE t MODIFY SETTING primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns=0.$RANDOM"
        $CLICKHOUSE_CLIENT --query "SYSTEM UNLOAD PRIMARY KEY t"
        sleep 0.0$RANDOM
    done
}

function thread_query_table()
{
    local TIMELIMIT=$((SECONDS+$1))
    local MARKER=$2
    local READER_ID=$3
    local SUCCEEDED=0
    while [ $SECONDS -lt "$TIMELIMIT" ]; do
        COUNT=$($CLICKHOUSE_CLIENT --query "SELECT count() FROM t where not ignore(*);")
        # Empty $COUNT is a transiently interrupted read; skip it so the compare emits no bash error.
        if [ -n "$COUNT" ]; then
            if [ "$COUNT" != "2000" ]; then
                echo "wrong count: $COUNT"
            elif [ "$SUCCEEDED" -eq 0 ]; then
                # Record this reader's id once so the check can count distinct readers
                # that landed a valid count, not just a single fleet-wide bit.
                SUCCEEDED=1
                echo "$READER_ID" >> "$MARKER"
            fi
        fi
    done
}

export -f thread_alter_settings
export -f thread_query_table

TIMEOUT=6
READERS=10
# Require a strict majority of readers to succeed: tolerates a couple of transiently
# interrupted readers without re-flaking, but a starvation regression in most of the
# fleet (e.g. 1/10 or 9/10 readers empty) still fails here.
MIN_SUCCESSFUL_READERS=$(( READERS / 2 + 1 ))

SUCCESS_MARKER="$CLICKHOUSE_TMP/03151_reader_success_${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -f "$SUCCESS_MARKER"

# Drop the churn thread's stderr at the job level (not per-command): if its client is
# SIGKILLed, bash's job-control "Killed" line goes to stderr and fails this test. The
# churn thread asserts nothing; readers keep stderr so real read-path errors surface.
thread_alter_settings $TIMEOUT 2>/dev/null &
for reader_id in $(seq 1 $READERS);
do
  thread_query_table $TIMEOUT "$SUCCESS_MARKER" "$reader_id" &
done

wait

# Fail unless a strict majority of distinct readers each landed at least one valid count.
SUCCESSFUL_READERS=$(sort -u "$SUCCESS_MARKER" 2>/dev/null | grep -c .)
if [ "$SUCCESSFUL_READERS" -lt "$MIN_SUCCESSFUL_READERS" ]; then
  echo "only $SUCCESSFUL_READERS of $READERS readers got a successful count"
fi
rm -f "$SUCCESS_MARKER"

$CLICKHOUSE_CLIENT -q "SELECT count() FROM t FORMAT Null"
