#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A threshold flush of a `Buffer` table writes out a block that can hold rows buffered by several
# queries, and its pre-write decision has to be shared with each of them: a query whose rows were
# flushed by another query's `INSERT` must not re-run the `Too many parts` check later and count the
# part that flush created from its own rows.
#
# Query B buffers its first block and writes its second one 1.5 seconds later. In between, query A
# appends to the buffer, and doing so flushes B's buffered block to the destination, creating a part.
# B's second block exceeds the buffer thresholds and is written to the destination directly - with
# `parts_to_throw_insert = 1` that nested `INSERT` used to run the check, count the part holding B's
# own rows, and reject B in the middle of the query.
#
# B reads its two blocks from a `Memory` source table in a single stream, so that the one-row block
# comes first regardless of how many threads the query is granted. (Two branches of a `UNION ALL` do
# not give that: when the query gets a single thread, the sleeping branch can run first, and the
# one-row block reaches the buffer only together with the second one.) A `Memory` table returns the
# blocks exactly as they were inserted. The parts of a `MergeTree` table do not give that either: with
# the randomized settings of the tests the three-row part can be read as several smaller blocks, which
# go through the buffer instead of skipping it, and B then flushes the rows of query A - a write that
# is rightly rejected by the limit, but is not the scenario of the test. The interleaving still depends
# on timing: when it is not reached, query A runs only after B, see below.

${CLICKHOUSE_CLIENT} -q "
    DROP TABLE IF EXISTS t_05054_dst;
    DROP TABLE IF EXISTS t_05054_buf;
    DROP TABLE IF EXISTS t_05054_src;

    -- Two blocks: the first one holds a single row, the second one three rows.
    CREATE TABLE t_05054_src (n UInt64) ENGINE = Memory;
    INSERT INTO t_05054_src SELECT number FROM numbers(1) SETTINGS async_insert = 0;
    INSERT INTO t_05054_src SELECT number + 10 FROM numbers(3) SETTINGS async_insert = 0, max_block_size = 65536;

    CREATE TABLE t_05054_dst (n UInt64) ENGINE = MergeTree ORDER BY n
        SETTINGS parts_to_throw_insert = 1;

    -- Two rows fit into the buffer; appending a block that would push it over max_rows = 2 first
    -- flushes the buffered data, and a block of more than two rows skips the buffer entirely.
    CREATE TABLE t_05054_buf (n UInt64)
        ENGINE = Buffer(currentDatabase(), t_05054_dst, 1, 1000000, 1000000, 1000000, 2, 1000000000, 1000000000);
"

# Query B: every block sleeps for half a second per row, so the single-row block is buffered after
# 0.5 seconds, and the three-row block is written 1.5 seconds later.
${CLICKHOUSE_CLIENT} -q "
    INSERT INTO t_05054_buf
    SELECT n + ignore(sleepEachRow(0.5)) FROM t_05054_src
    SETTINGS max_block_size = 65536, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 1,
        max_insert_threads = 1, max_threads = 1
" &
query_b_pid=$!

# Wait until B's first block sits in the buffer, so that query A below is the one to flush it.
# The wait ends as soon as B does: once B has written its second block, the interleaving cannot be
# reached anymore. The deadline is only a safeguard, and it is in wall-clock time rather than in
# iterations, because every poll starts a client process, which is slow under a sanitizer.
poll_deadline=$((SECONDS + 10))
buffered_b=0
while [ "$SECONDS" -lt "$poll_deadline" ] && kill -0 "$query_b_pid" 2>/dev/null
do
    if [ "$(${CLICKHOUSE_CLIENT} -q 'SELECT count() FROM t_05054_buf')" = "1" ]
    then
        buffered_b=1
        break
    fi
    sleep 0.1
done

if [ "$buffered_b" = "1" ]
then
    # Query A: two rows are buffered, and appending them first flushes B's block to the destination.
    ${CLICKHOUSE_CLIENT} -q "INSERT INTO t_05054_buf SELECT number + 20 FROM numbers(2) SETTINGS async_insert = 0"

    # B has to succeed: the flush of its first block already made its pre-write decision for it.
    wait $query_b_pid
else
    # The interleaving was not reached: B's first row was never observed in the buffer before B finished,
    # so A could have buffered its rows first and made B's first block flush them, which is not the scenario
    # of the test. Let B finish alone instead, and run A only afterwards, with the limit lifted: the flush of
    # B's row then happens on behalf of A alone. The result is the same as in the interleaving.
    wait $query_b_pid
    ${CLICKHOUSE_CLIENT} -q "ALTER TABLE t_05054_dst MODIFY SETTING parts_to_throw_insert = 1000"
    ${CLICKHOUSE_CLIENT} -q "INSERT INTO t_05054_buf SELECT number + 20 FROM numbers(2) SETTINGS async_insert = 0"
fi

# All four of B's rows reach the destination; A's two rows are still buffered.
${CLICKHOUSE_CLIENT} -q "
    SELECT count() FROM t_05054_dst;
    SELECT count() FROM t_05054_buf;

    -- Let the buffered rows flush on DROP without tripping the limit.
    ALTER TABLE t_05054_dst MODIFY SETTING parts_to_throw_insert = 1000;

    DROP TABLE t_05054_buf;
    DROP TABLE t_05054_dst;
    DROP TABLE t_05054_src;
"
