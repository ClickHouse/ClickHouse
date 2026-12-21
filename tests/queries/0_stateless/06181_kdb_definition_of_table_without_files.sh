#!/usr/bin/env bash

# A `CREATE TABLE` query with the `KDB` engine is refused if the table has no files yet and an `INSERT` could not create it:
# a column of a type that kdb+ tables do not store, a name that is not a name of a file, or a directory that has something else.
# Nothing is left of such a query.
# A table with files can be for reading, so it can declare its columns with other types.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- Types that are not stored';
    CREATE TABLE bad (chars Array(FixedString(1))) ENGINE = KDB('$DIR/t'); -- { serverError NOT_IMPLEMENTED }
    CREATE TABLE bad (x Int64, d Decimal(10, 2)) ENGINE = KDB('$DIR/t'); -- { serverError NOT_IMPLEMENTED }
    CREATE TABLE bad (x Int64, m Map(String, Int64)) ENGINE = KDB('$DIR/db', 't'); -- { serverError NOT_IMPLEMENTED }
    CREATE TABLE bad (date Date32, x Tuple(Int64, Int64)) ENGINE = KDB('$DIR/db', 't') PARTITION BY date; -- { serverError NOT_IMPLEMENTED }
    -- Also in a column with an expression: it is stored as the other columns are.
    CREATE TABLE bad (x Int64, d Decimal(10, 2) MATERIALIZED x) ENGINE = KDB('$DIR/t'); -- { serverError NOT_IMPLEMENTED }

    SELECT '--- Names that are not names of files';
    CREATE TABLE bad (x Int64) ENGINE = KDB('$DIR/db', '../evil'); -- { serverError BAD_ARGUMENTS }
    CREATE TABLE bad (x Int64) ENGINE = KDB('$DIR/db', '.hidden'); -- { serverError BAD_ARGUMENTS }
    CREATE TABLE bad (\`a/b\` Int64) ENGINE = KDB('$DIR/t'); -- { serverError BAD_ARGUMENTS }
    CREATE TABLE bad (\`.d\` Int64) ENGINE = KDB('$DIR/t'); -- { serverError BAD_ARGUMENTS }
    CREATE TABLE bad (date Date32, \`x#\` Int64) ENGINE = KDB('$DIR/db', 't') PARTITION BY date; -- { serverError BAD_ARGUMENTS }

    SELECT '--- The name of the list of symbols';
    CREATE TABLE bad (s LowCardinality(String)) ENGINE = KDB('$DIR/db', 'sym'); -- { serverError BAD_ARGUMENTS }
    CREATE TABLE bad (x Int64, s LowCardinality(String)) ENGINE = KDB('$DIR/sym'); -- { serverError BAD_ARGUMENTS }

    SELECT '--- Nothing is created';
    SELECT count() FROM system.tables WHERE database = currentDatabase();
"
echo "files: $(find "$DIR" -mindepth 1 | wc -l | tr -d ' ')"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A column that is not stored can be anything';
    CREATE TABLE with_alias (x Int64, d Decimal(10, 2) ALIAS x / 4) ENGINE = KDB('$DIR/with_alias');
    INSERT INTO with_alias VALUES (1), (2);
    SELECT x, d FROM with_alias ORDER BY x;

    SELECT '--- Without symbols, sym is a name like the others';
    CREATE TABLE named_sym (x Int64, s String) ENGINE = KDB('$DIR/names', 'sym');
    INSERT INTO named_sym VALUES (1, 'a');
    SELECT x, s FROM named_sym;

    SELECT '--- A table with files can be read with other types';
    INSERT INTO FUNCTION kdb('$DIR/data/t') SELECT number AS x, number / 4 AS f FROM numbers(3);
    CREATE TABLE for_reading (x Int128, f Decimal(10, 2)) ENGINE = KDB('$DIR/data/t');
    SELECT x, f, toTypeName(x), toTypeName(f) FROM for_reading ORDER BY x;
    SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name;
"

# A table is created only in a directory that does not exist or has nothing.
mkdir -p "$DIR/other/t" "$DIR/empty" "$DIR/parted/2024.01.02/t"
touch "$DIR/other/t/unrelated" "$DIR/parted/2024.01.02/t/unrelated" "$DIR/file"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- A directory with something that is not a table';
    CREATE TABLE bad (x Int64) ENGINE = KDB('$DIR/other', 't'); -- { serverError BAD_ARGUMENTS }
    CREATE TABLE bad (x Int64) ENGINE = KDB('$DIR/other/t'); -- { serverError BAD_ARGUMENTS }

    SELECT '--- A file on the way to the directory';
    CREATE TABLE bad (x Int64) ENGINE = KDB('$DIR/file/t'); -- { serverError BAD_ARGUMENTS }
    CREATE TABLE bad (x Int64) ENGINE = KDB('$DIR/file', 't'); -- { serverError BAD_ARGUMENTS }
    CREATE TABLE bad (x Int64) ENGINE = KDB('$DIR/file/deeper/db', 't'); -- { serverError BAD_ARGUMENTS }
    CREATE TABLE bad (date Date32, x Int64) ENGINE = KDB('$DIR/file', 't') PARTITION BY date; -- { serverError BAD_ARGUMENTS }
    -- An INSERT tells the same, and not an error of the file system.
    INSERT INTO FUNCTION kdb('$DIR/file/t') SELECT 1 AS x; -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/file', 't') SELECT 1 AS x; -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/file', 't') PARTITION BY date SELECT toDate32('2024-01-02') AS date, 1 AS x; -- { serverError BAD_ARGUMENTS }
    SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'bad';

    SELECT '--- An empty directory is a place for a table';
    CREATE TABLE in_empty (x Int64) ENGINE = KDB('$DIR/empty');
    INSERT INTO in_empty VALUES (1);
    SELECT x FROM in_empty;

    SELECT '--- The directories of a partitioned table are in its partitions: an INSERT checks the ones that it creates';
    CREATE TABLE by_date (date Date32, x Int64) ENGINE = KDB('$DIR/parted', 't') PARTITION BY date;
    INSERT INTO by_date VALUES ('2024-01-03', 1);
    INSERT INTO by_date VALUES ('2024-01-02', 2); -- { serverError BAD_ARGUMENTS }
    SELECT date, x FROM by_date ORDER BY date;
"

# A test drops the tables that it creates.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE by_date;
    DROP TABLE for_reading;
    DROP TABLE in_empty;
    DROP TABLE named_sym;
    DROP TABLE with_alias;
"

rm -rf "$DIR"
