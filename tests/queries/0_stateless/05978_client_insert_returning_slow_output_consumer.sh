#!/usr/bin/env bash

# The receive deadline of `INSERT ... RETURNING` must count only the time spent waiting for the
# server, not the time spent writing the result to a slow output consumer. Here the consumer
# pauses for 5 seconds after the first block, and the next block arrives about 2 seconds after it
# resumes reading - well within `receive_timeout` of 4 seconds - so the query must succeed.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

INFILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_slow_output_consumer.tsv"
trap 'rm -f "$INFILE"' EXIT

echo 1 > "$INFILE"

set -o pipefail
$CLICKHOUSE_CLIENT --receive_timeout=4 --max_block_size=1 --max_threads=1 \
    --output_format_parallel_formatting=0 --interactive_delay=100000000 \
    --short_circuit_function_evaluation=force_enable \
    --function_sleep_max_microseconds_per_block=10000000 --query "
    INSERT INTO FUNCTION null('x UInt64')
    RETURNING (SELECT repeat('xxxx', 524288), if(number = 0, sleepEachRow(0.5), sleepEachRow(7)) FROM numbers(2))
    FROM INFILE '$INFILE' FORMAT TSV" \
    | { head -c 1 > /dev/null; sleep 5; cat > /dev/null; }
echo "exit code: $?"
