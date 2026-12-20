#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A lookup that misses a dictionary with a `cache` layout, when the dictionary has no running update, waits for a thread
# of the pool that all such dictionaries share, for up to `update_queue_push_timeout_milliseconds`. Meanwhile the other
# lookups of the same dictionary wait for the outcome. Both waits must observe the cancellation of the query.
#
# The pool has one thread here, which needs a server setting: so the test runs in `clickhouse-local` with its own
# configuration. The update of `holder` takes the thread and does not give it back: the source of `holder` looks a key up
# in `waited`, and this lookup waits for a thread of the pool itself.
#
# Without the cancellation, the lookup in `other` fails with `CANNOT_SCHEDULE_TASK` after its 30 seconds, and the lookup
# in `waited` fails with it when the lookup from the source of `holder` gives up.
#
# A cancelled lookup takes its request back. Otherwise such requests would stay in a queue that no update thread reads,
# and they could fill it. So at most two requests are left at the end: the one of `holder` and the one from its source.

$CLICKHOUSE_LOCAL --config-file <(echo "<clickhouse><max_cache_dictionary_update_thread_pool_size>1</max_cache_dictionary_update_thread_pool_size></clickhouse>") --query "
    CREATE TABLE source (key UInt64, value String) ENGINE = Memory;
    INSERT INTO source VALUES (1, 'one'), (2, 'two');

    CREATE DICTIONARY waited (key UInt64, value String)
    PRIMARY KEY key
    SOURCE(CLICKHOUSE(TABLE 'source'))
    LIFETIME(MIN 0 MAX 1000)
    LAYOUT(CACHE(SIZE_IN_CELLS 10 UPDATE_QUEUE_PUSH_TIMEOUT_MILLISECONDS 120000));

    CREATE DICTIONARY other (key UInt64, value String)
    PRIMARY KEY key
    SOURCE(CLICKHOUSE(TABLE 'source'))
    LIFETIME(MIN 0 MAX 1000)
    LAYOUT(CACHE(SIZE_IN_CELLS 10 UPDATE_QUEUE_PUSH_TIMEOUT_MILLISECONDS 30000));

    CREATE VIEW source_of_holder AS SELECT key, dictGet('waited', 'value', key) AS value FROM source;

    CREATE DICTIONARY holder (key UInt64, value String)
    PRIMARY KEY key
    SOURCE(CLICKHOUSE(TABLE 'source_of_holder'))
    LIFETIME(MIN 0 MAX 1000)
    LAYOUT(CACHE(SIZE_IN_CELLS 10 QUERY_WAIT_TIMEOUT_MILLISECONDS 200));

    SELECT 'The update of holder takes the only thread';
    SELECT dictGet('holder', 'value', toUInt64(1)); -- { serverError TIMEOUT_EXCEEDED }
    SELECT value FROM system.metrics WHERE metric = 'CacheDictionaryThreadsScheduled';

    SELECT 'A lookup that waits for a thread';
    SELECT dictGet('other', 'value', toUInt64(1)) SETTINGS max_execution_time = 1; -- { serverError TIMEOUT_EXCEEDED }
    SELECT value FROM system.metrics WHERE metric = 'CacheDictionaryThreadsScheduled';

    SELECT 'A lookup that waits for another lookup of the dictionary, which waits for a thread';
    SELECT dictGet('waited', 'value', toUInt64(2)) SETTINGS max_execution_time = 1; -- { serverError TIMEOUT_EXCEEDED }
    SELECT value FROM system.metrics WHERE metric = 'CacheDictionaryThreadsScheduled';

    SELECT 'The cancelled lookups did not leave their requests in the queues';
    SELECT value <= 2 FROM system.metrics WHERE metric = 'CacheDictionaryUpdateQueueBatches';
"
