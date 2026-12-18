#!/usr/bin/env bash

# The blocks in the data file of a `StripeLog` table carry their own types. After a restore from a backup of a table
# with another definition (`allow_different_table_def`), these are not the types of the table. The columns used to
# go out as they were, under a header with the types of the table. Now they are converted to the types of the table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"

$CLICKHOUSE_CLIENT -m <<EOS_SQL
CREATE TABLE source (x UInt64, s String) ENGINE = StripeLog;
INSERT INTO source VALUES (1000000, 'a'), (4000000000, 'b');
BACKUP TABLE source TO $backup FORMAT Null;

SELECT 'A type that can be converted';
CREATE TABLE as_string (x String, s String) ENGINE = StripeLog;
RESTORE TABLE source AS as_string FROM $backup SETTINGS allow_different_table_def = 1 FORMAT Null;
SELECT x, toTypeName(x), s FROM as_string ORDER BY s;
SELECT x, count() FROM as_string GROUP BY x ORDER BY x;
SELECT s FROM as_string ORDER BY s;
INSERT INTO as_string VALUES ('c', 'c');
SELECT x, length(x) FROM as_string ORDER BY s;
-- One stream reads the blocks of both types.
SELECT x, length(x) FROM as_string ORDER BY s SETTINGS max_threads = 1, max_streams_to_max_threads_ratio = 1;

SELECT 'A type that cannot be converted';
CREATE TABLE as_array (x Array(String), s String) ENGINE = StripeLog;
RESTORE TABLE source AS as_array FROM $backup SETTINGS allow_different_table_def = 1 FORMAT Null;
SELECT x FROM as_array; -- { serverError TYPE_MISMATCH }
SELECT s FROM as_array ORDER BY s;
EOS_SQL
