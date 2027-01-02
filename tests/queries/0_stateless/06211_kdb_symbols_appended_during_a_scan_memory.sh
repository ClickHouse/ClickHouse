#!/usr/bin/env bash

# A reader of a column of symbols of a kdb+ table takes memory by the rows that it reads at once, and not by the size
# of the list of symbols of the database. It holds also when the list becomes long while the query reads the table:
# the query loads the list once more, once for all columns, and a reader does not make an array of the size of the list.
#
# The table has 32 columns of symbols, so one thread has 32 readers of them. The query is stopped in the first partition
# as in `06199_kdb_symbols_appended_during_a_scan`: `clickhouse-local` writes the result to a pipe that nobody reads.
# Then the list gets a million of names, and the second partition gets a row with the last of them in every column,
# between two rows with the symbol that the list had: the three rows are read at once, so the reader has a position
# for the old symbol when it finds the new one, and the row after it gets the same position.
# The query takes less than 32 MB with the list that it loads, and an array for the list would take 4 MB in every reader:
# 128 MB more, which is over the limit of the query.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"
mkdir -p "$DIR"

# The columns `s1` ... `s32` with the values of one expression.
function symbols()
{
    for i in $(seq 1 32)
    do
        printf ", toLowCardinality(%s) AS s%d" "$1" "$i"
    done
}

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/db', 't') PARTITION BY date
    SELECT toDate32('2024-01-01') AS date, number AS x $(symbols "'A'"), repeat('p', 65536) AS payload FROM numbers(128)
    UNION ALL
    SELECT toDate32('2024-01-02'), 1000 $(symbols "'A'"), 'q';
"

mkfifo "$DIR/result"
$CLICKHOUSE_LOCAL --enable_kdb 1 --max_threads 1 --max_block_size 4 --max_memory_usage 64M -q "
    SELECT * FROM kdb('$DIR/db', 't') FORMAT TSV
" > "$DIR/result" 2> "$DIR/errors" &
pid_of_query=$!

# The first byte of the result: the query has read rows of the first partition, and the list of symbols with them.
# The shell chooses the descriptor: the descriptor 3 is the trace of the test (see `shell_config.sh`).
exec {fd_of_result}< "$DIR/result"
first_byte=$(dd bs=1 count=1 <&"$fd_of_result" 2>/dev/null)

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/db', 'names') SELECT toLowCardinality(toString(number)) AS s FROM numbers(1000000);
    INSERT INTO FUNCTION kdb('$DIR/db', 't') PARTITION BY date
    SELECT toDate32('2024-01-02') AS date, 2000 + 1000 * number AS x $(symbols "if(number = 0, '999999', 'A')"), 'q' AS payload
    FROM numbers(2);
"

# The partition, the symbol of the first column, whether the other columns have the same one,
# the number of the rows and the sum of `x`.
{ printf '%s' "$first_byte"; cat <&"$fd_of_result"; } | awk -F'\t' '
    {
        same = "the same symbol in all columns"
        for (i = 4; i <= 34; ++i)
            if ($i != $3)
                same = "different symbols"
        key = $1 "\t" $3 "\t" same
        rows[key] += 1
        sum[key] += $2
    }
    END { for (key in rows) print key "\t" rows[key] "\t" sum[key] }' | LC_ALL=C sort
exec {fd_of_result}<&-
if wait "$pid_of_query"
then
    echo 'It is done'
else
    cat "$DIR/errors"
fi

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT date, s1, s32, count(), sum(x) FROM kdb('$DIR/db', 't') GROUP BY ALL ORDER BY ALL;
"

rm -rf "$DIR"
