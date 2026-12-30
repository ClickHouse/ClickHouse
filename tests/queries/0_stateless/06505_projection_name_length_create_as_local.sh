#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `CREATE TABLE ... AS` checks the length of the copied projection names. A source with a longer name needs a full-definition
# `ATTACH`, which a server refuses, so the test runs in clickhouse-local. In a `Memory` database the `ATTACH` needs no UUID.
too_long=$(printf 'p%.0s' {1..215})

$CLICKHOUSE_LOCAL -m -q "
CREATE DATABASE d ENGINE = Memory;
USE d;
ATTACH TABLE t_source (x Int, PROJECTION ${too_long} (SELECT x ORDER BY x)) ENGINE = MergeTree ORDER BY x;
SELECT table, length(name) FROM system.projections WHERE database = 'd';
CREATE TABLE t_rejected AS t_source; -- { serverError ARGUMENT_OUT_OF_BOUND }
"
