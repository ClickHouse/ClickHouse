#!/usr/bin/env bash
# Tags: zookeeper
# `clickhouse-client --dump-schema` warns that a `Replicated` database reads the named collection of its
# `collection_name` setting when it is created, which the dump does not create.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./04836_client_dump_schema.lib
. "$CUR_DIR"/04836_client_dump_schema.lib
exec < /dev/null

run "
CREATE NAMED COLLECTION ${D}_auth AS cluster_username = 'default';
CREATE DATABASE ${D}_r ENGINE = Replicated('/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/r', 's1', 'r1')
    SETTINGS collection_name = '${D}_auth'"
$CLICKHOUSE_CLIENT --dump-schema="${D}_r" 2>&1 > /dev/null | normalize
drop "${D}_r"
run "DROP NAMED COLLECTION ${D}_auth"
rm -rf "$WORK"
