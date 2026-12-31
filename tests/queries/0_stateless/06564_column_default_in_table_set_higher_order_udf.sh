#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A default can read a table through a SQL UDF that is passed by its bare name to a higher-order function:
# `arrayExists(udf, [p])` with `udf AS x -> x IN keys`. Reading a part that misses the column, or that stores
# it as `Nullable` before the mutation converting its type, must evaluate such a default on behalf of the
# reading query, as for `p IN keys` written directly.

# With parallel replicas a part may be read by a replica, which runs the query as the user of the cluster.
CLICKHOUSE_CLIENT="$CLICKHOUSE_CLIENT --enable_parallel_replicas=0"

udf="udf_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -m -q "
    DROP TABLE IF EXISTS udf_keys;
    DROP TABLE IF EXISTS udf_defaults;
    DROP TABLE IF EXISTS udf_conversion;
    DROP FUNCTION IF EXISTS ${udf};

    CREATE TABLE udf_keys (p UInt64) ENGINE = Set;
    INSERT INTO udf_keys VALUES (1);
    CREATE FUNCTION ${udf} AS x -> x IN ${CLICKHOUSE_DATABASE}.udf_keys;

    CREATE TABLE udf_defaults (p UInt64) ENGINE = MergeTree ORDER BY p;
    INSERT INTO udf_defaults VALUES (1), (2);
    ALTER TABLE udf_defaults ADD COLUMN f UInt8 DEFAULT arrayExists(${udf}, [p]);

    CREATE TABLE udf_conversion (p UInt64, f Nullable(UInt8)) ENGINE = MergeTree ORDER BY p;
    INSERT INTO udf_conversion VALUES (1, NULL), (2, NULL), (3, 5);
    -- Keep the part with the nullable column: the mutation of the type is never executed.
    SYSTEM STOP MERGES udf_conversion;
    ALTER TABLE udf_conversion MODIFY COLUMN f UInt8 DEFAULT 0 SETTINGS alter_sync = 0;
    -- Changing only the default needs no conversion of the data. The conversion of a part sees only the column
    -- it converts, so the default does not refer to other columns.
    ALTER TABLE udf_conversion MODIFY COLUMN f UInt8 DEFAULT arrayExists(${udf}, [toUInt64(1)]) SETTINGS alter_sync = 0;
"

echo 'missing column'
$CLICKHOUSE_CLIENT -q "SELECT p, f FROM udf_defaults ORDER BY p"

echo 'nullable conversion'
$CLICKHOUSE_CLIENT -q "SELECT p, f FROM udf_conversion ORDER BY p SETTINGS apply_mutations_on_fly = 0"

$CLICKHOUSE_CLIENT -m -q "
    DROP TABLE udf_conversion;
    DROP TABLE udf_defaults;
    DROP TABLE udf_keys;
    DROP FUNCTION ${udf};
"
