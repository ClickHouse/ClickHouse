#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the interserver secret requires SSL

# A server reads at most 4 MiB of an interserver `Query` packet before the query text, because it reads
# this part before it checks the hash of the cluster secret, and it closes the connection without a reply
# when the part is larger. The initiator checks the same bound and fails with a clear error instead.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A single command line argument is limited to 128 KiB, so the query goes through the standard input.
python3 -c "print(\"SELECT count() FROM cluster(test_cluster_interserver_secret, system.one) SETTINGS prefer_localhost_replica = 0, log_comment = '\" + 'x' * (5 * 1024 * 1024) + \"'\")" \
    | $CLICKHOUSE_CLIENT --max_query_size 10000000 2>&1 | grep -o -m1 'over the cluster secret.*maximum is [0-9]* bytes' | sed 's/take [0-9]* bytes/take N bytes/'

# A query with small settings still works.
$CLICKHOUSE_CLIENT -q "SELECT count() FROM cluster(test_cluster_interserver_secret, system.one) SETTINGS prefer_localhost_replica = 0, log_comment = 'small'"
