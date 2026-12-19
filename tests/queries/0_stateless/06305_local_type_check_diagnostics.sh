#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

# Read the most recent error in an isolated process so parallel tests cannot overwrite it.
${CLICKHOUSE_LOCAL} --multiquery <<'SQL'
    SET async_insert = 0, max_threads = 1, max_insert_threads = 1;
    CREATE TABLE checked
    (
        LOCAL TYPE KeyId AS UInt64 CHECK VALUE > 0 CHECK VALUE < 100,
        a KeyId, b KeyId, c KeyId,
        CONSTRAINT ordered CHECK a < c
    ) ENGINE = Memory;

    -- The second bound on b fails on the second row.
    INSERT INTO checked VALUES (1, 2, 3), (2, 100, 4); -- { serverError VIOLATED_CONSTRAINT }
    SELECT replaceRegexpOne(last_error_message, ' for table .* is violated', ' is violated')
    FROM system.errors WHERE name = 'VIOLATED_CONSTRAINT' AND NOT remote FORMAT TSVRaw;

    -- The explicit check still wins when two checks fail on the same row.
    INSERT INTO checked VALUES (1, 2, 3), (4, 0, 3); -- { serverError VIOLATED_CONSTRAINT }
    SELECT replaceRegexpOne(last_error_message, ' for table .* is violated', ' is violated')
    FROM system.errors WHERE name = 'VIOLATED_CONSTRAINT' AND NOT remote FORMAT TSVRaw;

    -- The row number includes preceding chunks.
    INSERT INTO checked SELECT number + 1, if(number = 5, 0, 3), number + 2 FROM numbers(8)
    SETTINGS max_block_size = 2, min_insert_block_size_bytes = 0, min_insert_block_size_rows = 0; -- { serverError VIOLATED_CONSTRAINT }
    SELECT replaceRegexpOne(last_error_message, ' for table .* is violated', ' is violated')
    FROM system.errors WHERE name = 'VIOLATED_CONSTRAINT' AND NOT remote FORMAT TSVRaw;
SQL
