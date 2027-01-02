#!/usr/bin/env bash
# Tags: no-darwin
# no-darwin: the remote shard is a random 127.0.0.0/8 address, and macOS answers only on the addresses assigned to lo0.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A connection pool of its own: a pooled connection would skip the handshake.
ADDR="127.$((RANDOM % 250 + 2)).$((RANDOM % 250 + 2)).$((RANDOM % 250 + 2))"

# The query ends with the first row of either shard. The remote shard (2) has one after 0.5 seconds, the local
# shard (1) only after 20 seconds, so the local shard is first only if the single thread does not resume the remote
# source while it processes the local shard. The order is checked and not the time, which depends on the server's speed.
${CLICKHOUSE_CLIENT} -q "
    SELECT shardNum() FROM remote('127.0.0.1,$ADDR', numbers(40))
    WHERE number + sleepEachRow(0.5) >= if(shardNum() = 1, 39, 0)
    LIMIT 1
    SETTINGS max_threads = 1, max_block_size = 1, prefer_localhost_replica = 1, async_query_sending_for_remote = 1"
