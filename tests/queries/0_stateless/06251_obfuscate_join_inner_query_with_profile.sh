#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A profile in the `SETTINGS` clause of `DESCRIBE` leaves the obsolete `enable_analyzer` setting at zero
# in the query context. The `obfuscate` table function must use the analyzer anyway: the old interpreter
# supports neither `WITH RECURSIVE` nor table joins.
# `clickhouse-client` rejects the `profile` setting on its side, so use `clickhouse-local`.
$CLICKHOUSE_LOCAL --query "
    DESCRIBE TABLE obfuscate(
        WITH RECURSIVE t AS (SELECT 1 AS k)
        SELECT t.k AS k FROM t JOIN numbers(2) AS r ON t.k = r.number
    ) SETTINGS profile = 'default', enable_analyzer = 0, describe_compact_output = 1"
