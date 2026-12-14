#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The error for a cluster that does not exist shows the cluster name as written, not with its macros expanded:
# the value of a macro is shown only to the users who can read it. The test config has the macro `test`.
function cluster_error()
{
    $CLICKHOUSE_CLIENT -q "$1" 2>&1 | grep -o -m1 "Requested cluster '[^']*' not found"
}

cluster_error "SYSTEM FLUSH LOGS ON CLUSTER '{test}'"
cluster_error "CREATE TABLE ${CLICKHOUSE_DATABASE}.distributed_with_macro ENGINE = Distributed('{test}', system, one)"
