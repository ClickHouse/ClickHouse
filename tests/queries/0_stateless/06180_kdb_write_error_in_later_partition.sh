#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest
# Tag no-parallel: the fail point is global for the server, and an insert of another test into a kdb+ table would hit it.
# Tag no-fasttest: the Fast test build has no fail points.

# Writing the rows of a block to a partition of a kdb+ table can fail after the rows are written to other partitions:
# the disk is full, for example. The files of the partitions that were written are brought back then.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

# The fail point does not stay for the other tests, whatever happens here.
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT kdb_fail_after_first_table_of_block"' EXIT

# The files of a directory with their sizes, and its directories.
function files()
{
    [ -d "$1" ] || return 0
    (
        cd "$1" || exit
        find . -mindepth 1 | LC_ALL=C sort | while read -r file
        do
            if [ -d "$file" ]; then echo "$file/"; else echo "$file $(wc -c < "$file" | tr -d ' ')"; fi
        done
    )
}

function checksums()
{
    [ -d "$1" ] || return 0
    (cd "$1" && find . -type f ! -name sym | LC_ALL=C sort | xargs cksum)
}

for COMPRESSION in none lz4
do
    # An empty directory in the place of the table of the first partition: the table is put in place of it,
    # and the directory is back when the table is taken away.
    mkdir -p "$DIR/new_$COMPRESSION/2024.01.01/t"

    $CLICKHOUSE_CLIENT --enable_kdb 1 -q "
        SELECT '--- compression_method = $COMPRESSION';
        SELECT '--- A new table: the rows of the first partition are written, and the second partition fails';
        CREATE TABLE new_table (date Date32, s LowCardinality(String), l Array(String), x Int64)
            ENGINE = KDB('$DIR/new_$COMPRESSION', 't') PARTITION BY date SETTINGS compression_method = '$COMPRESSION';
        SYSTEM ENABLE FAILPOINT kdb_fail_after_first_table_of_block;
        INSERT INTO new_table VALUES ('2024-01-01', 'a', ['p'], 1), ('2024-01-02', 'b', ['q', 'r'], 2); -- { serverError FAULT_INJECTED }
        SYSTEM DISABLE FAILPOINT kdb_fail_after_first_table_of_block;
    "
    # The list of symbols of the database stays with the symbols of the rows: another program can refer to them
    # as soon as they are in the file.
    echo "what is left: $(files "$DIR/new_$COMPRESSION" | tr '\n' ' ' | sed 's/ $//')"

    $CLICKHOUSE_CLIENT --enable_kdb 1 -q "
        SELECT '--- A table with rows: a partition that exists is written, and the next partition fails';
        INSERT INTO new_table SELECT toDate32('2024-01-01') + number % 2, toString(number % 3), [toString(number)], number FROM numbers(1000);
        SELECT count(), sum(x), uniqExact(s), sum(length(l)) FROM new_table;
    "
    files "$DIR/new_$COMPRESSION" > "$DIR/before.txt"
    checksums "$DIR/new_$COMPRESSION" > "$DIR/checksums_before.txt"
    echo "the table has $(wc -l < "$DIR/before.txt" | tr -d ' ') files and directories"

    $CLICKHOUSE_CLIENT --enable_kdb 1 -q "
        SYSTEM ENABLE FAILPOINT kdb_fail_after_first_table_of_block;
        INSERT INTO new_table SELECT toDate32('2024-01-01') + number % 2, toString(number % 5), [toString(number)], number
            FROM numbers(1000); -- { serverError FAULT_INJECTED }
        INSERT INTO new_table SELECT toDate32('2024-01-02') + number % 2, toString(number % 5), [toString(number)], number
            FROM numbers(1000); -- { serverError FAULT_INJECTED }
        SYSTEM DISABLE FAILPOINT kdb_fail_after_first_table_of_block;
        SELECT count(), sum(x), uniqExact(s), sum(length(l)) FROM new_table;
    "
    # The names that the blocks added to the list of symbols of the database stay: a list of symbols only grows.
    files "$DIR/new_$COMPRESSION" | grep -v -F './sym ' > "$DIR/after.txt"
    grep -v -F './sym ' "$DIR/before.txt" | diff - "$DIR/after.txt" && echo "the files of the table have the sizes that they had"
    checksums "$DIR/new_$COMPRESSION" | diff "$DIR/checksums_before.txt" - && echo "the files of the table have the content that they had"

    $CLICKHOUSE_CLIENT --enable_kdb 1 -q "
        SELECT '--- The table can be written to after that';
        INSERT INTO new_table SELECT toDate32('2024-01-02') + number % 2, toString(number % 5), [toString(number)], number FROM numbers(1000);
        SELECT date, count(), sum(x), uniqExact(s), sum(length(l)) FROM new_table GROUP BY date ORDER BY date;
        DROP TABLE new_table;
    "
done

rm -rf "$DIR"
