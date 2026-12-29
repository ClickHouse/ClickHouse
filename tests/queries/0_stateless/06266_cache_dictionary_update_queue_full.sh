#!/usr/bin/env bash
# Tags: no-fasttest, no-random-detach
# Tag no-fasttest: the source of the cache dictionary sleeps for 1.5 seconds
# Tag no-random-detach: a re-attach of the dictionary drops the contents of the cache and the state of its update queue
# that the test checks

# A lookup of a key that a cache dictionary does not hold is pushed into a bounded update queue, and
# docs/reference/statements/create/dictionary/layouts/cache.mdx describes the four parameters of that
# queue: `max_update_queue_size` ("Max size of update queue"),
# `update_queue_push_timeout_milliseconds` ("Max timeout in milliseconds for push update task into
# queue"), `query_wait_timeout_milliseconds` ("Max wait timeout in milliseconds for update task to
# complete") and `max_threads_for_updates`. A lookup that finds the queue full gives up after
# `update_queue_push_timeout_milliseconds` with the error CACHE_DICTIONARY_UPDATE_FAIL instead of
# waiting for the source.
#
# The test does not depend on how the update thread and the clients are scheduled. With one update
# thread, a queue of one request and a source that needs 1.5 seconds, the dictionary can take a
# request out of the queue at most once per 1.5 seconds, plus the one request that fits into the
# queue. Eight lookups of eight different keys are started at the same time and each of them gives up
# after 100 ms, so at most 2 + floor(span / 1.5 s) of them can be accepted and at least
# 8 - 2 - floor(span / 1.5 s) must find the queue full: at least two for any launch span below seven
# seconds, whatever the order of the clients and whenever the update thread starts.
#
# The same error name also reports a source that fails, and the backoff that follows such a failure.
# Both of those record the failure in `last_exception` of this very dictionary and hold it for at
# least `backoff_initial_sec` = 5 seconds (src/Interpreters/IExternalLoadable.cpp), because during
# the backoff no request is sent to the source and only a successful update clears it. The test reads
# that field of `cache_slow_queue` right after the lookups and requires it to be empty, so neither of
# the two can have produced any of the refusals counted above and the push timeout is the only
# remaining source of them. `cache_slow_control` reads the very same view at the very same time with
# the default queue parameters and must return its value.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

RESP_PREFIX="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}_resp"

$CLICKHOUSE_CLIENT --query "
CREATE TABLE source_data (id UInt64, val UInt64) ENGINE = Memory;
INSERT INTO source_data SELECT number, number + 100 FROM numbers(16);

-- Reading this view takes 1.5 seconds. The scalar subquery is evaluated once per query, so the
-- duration is the same for every request the dictionary sends, whichever keys it asks for, and it is
-- wall time, so it does not depend on the speed or on the load of the machine.
CREATE VIEW slow_source AS
SELECT id, val FROM source_data WHERE (SELECT sum(sleepEachRow(0.3)) FROM numbers(5)) = 0;

CREATE DICTIONARY cache_slow_queue (id UInt64, val UInt64)
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 'slow_source' DB currentDatabase()))
LIFETIME(MIN 0 MAX 0)
LAYOUT(CACHE(SIZE_IN_CELLS 128 MAX_UPDATE_QUEUE_SIZE 1 MAX_THREADS_FOR_UPDATES 1
             UPDATE_QUEUE_PUSH_TIMEOUT_MILLISECONDS 100 QUERY_WAIT_TIMEOUT_MILLISECONDS 100));

-- The control: the same view, but with the default queue size, the default number of update threads
-- and the default wait timeout, so its own update is never refused and never has to wait for a slot.
CREATE DICTIONARY cache_slow_control (id UInt64, val UInt64)
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 'slow_source' DB currentDatabase()))
LIFETIME(MIN 0 MAX 0)
LAYOUT(CACHE(SIZE_IN_CELLS 128));
"

# None of the eight lookups can return a value: their keys are not cached and the source needs 1.5
# seconds, while a lookup waits 100 ms at most. Each of them either leaves its request in the queue or
# finds the queue full. They are started together, and over the native protocol, so that all of them
# reach the same server.
for key in 1 2 3 4 5 6 7 8; do
    $CLICKHOUSE_CLIENT --query "SELECT dictGet(cache_slow_queue, 'val', toUInt64($key))" \
        > "${RESP_PREFIX}_${key}" 2>&1 &
done

# At the same time, and from the same view, a dictionary with the default queue parameters.
$CLICKHOUSE_CLIENT --query "SELECT dictGet(cache_slow_control, 'val', toUInt64(9))" \
    > "${RESP_PREFIX}_control" 2>&1 &

wait

refused=$(cat "${RESP_PREFIX}"_[1-8] | grep -c CACHE_DICTIONARY_UPDATE_FAIL)

if [ "$refused" -ge 2 ]; then
    echo "at least two lookups refused by the full update queue"
else
    echo "only $refused lookups refused by the full update queue"
fi

# 109: the source answers and an update of it succeeds, so none of the refusals above came from a
# failing source or from the backoff after such a failure.
cat "${RESP_PREFIX}_control"
rm -f "${RESP_PREFIX}"_*

# 1: this dictionary recorded no error of its own, so none of the refusals counted above came from a
# source that failed or from the backoff after such a failure. Reading it here, and not five seconds
# later, is what makes the answer definite.
$CLICKHOUSE_CLIENT --query "
SELECT empty(last_exception) FROM system.dictionaries
WHERE database = currentDatabase() AND name = 'cache_slow_queue'"

$CLICKHOUSE_CLIENT --query "
DROP DICTIONARY cache_slow_queue;
DROP DICTIONARY cache_slow_control;
DROP VIEW slow_source;
DROP TABLE source_data;
"
