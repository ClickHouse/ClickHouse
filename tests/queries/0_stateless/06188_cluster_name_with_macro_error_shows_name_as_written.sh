#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The error for a cluster that does not exist shows the cluster name as written, not with its macros expanded:
# the value of a macro is shown only to the users who can read it. The test config has the macros `test` and
# `default_path_test`, whose value has the macro `database`, which is not defined outside a table definition.
function cluster_error()
{
    $CLICKHOUSE_CLIENT -q "$1" 2>&1 | grep -o -m1 -E "Requested cluster '[^']*' not found|Cannot expand the value of a macro[^.(]*"
}

cluster_error "SYSTEM FLUSH LOGS ON CLUSTER '{test}'"
cluster_error "CREATE TABLE ${CLICKHOUSE_DATABASE}.distributed_with_macro ENGINE = Distributed('{test}', system, one)"
cluster_error "CREATE TABLE ${CLICKHOUSE_DATABASE}.distributed_with_macro (dummy UInt8) ENGINE = Distributed('{test}', system, one)"
cluster_error "SYSTEM FLUSH LOGS ON CLUSTER '{default_path_test}'"
cluster_error "SELECT * FROM clusterAllReplicas('{default_path_test}', system.one)"
