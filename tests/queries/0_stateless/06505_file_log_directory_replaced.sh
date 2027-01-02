#!/usr/bin/env bash
# A `FileLog` table on a directory starts to read the new directory, from the start of its files, after the directory was
# deleted or renamed and created again, or a symlink in the path was switched.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir=${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}
rm -rf "${dir:?}"
mkdir -p "$dir"

# `retry`: the new directory cannot be loaded at first. `select`: the table has no materialized view.
cases="deleted glob renamed retry retry_select select symlink"
settings="SETTINGS poll_directory_watch_events_backoff_init = 100, poll_directory_watch_events_backoff_max = 500"

for t in $cases; do
    mkdir "$dir/$t"
    echo '{"a":1}' > "$dir/$t/f.log"
done
mv "$dir/symlink" "$dir/symlink.1"
ln -s symlink.1 "$dir/symlink"

$CLICKHOUSE_CLIENT -q "CREATE TABLE dst (t String, a UInt64) ENGINE = MergeTree ORDER BY (t, a)"
for t in $cases; do
    path="$dir/$t/"
    [[ $t == glob ]] && path+="*.log"
    echo "CREATE TABLE fl_$t (a UInt64) ENGINE = FileLog('$path', 'JSONEachRow') $settings;"
    [[ $t == *select ]] || echo "CREATE MATERIALIZED VIEW mv_$t TO dst AS SELECT '$t' AS t, a FROM fl_$t;"
done | $CLICKHOUSE_CLIENT

# Reads the tables that have no materialized view.
function select_directly()
{
    local name
    for name in "$@"; do
        echo "INSERT INTO dst SELECT '$name', a FROM fl_$name SETTINGS stream_like_engine_allow_direct_select = 1;"
    done | $CLICKHOUSE_CLIENT --send_logs_level=fatal
}

# Waits until $1 tables have delivered the row $2.
function wait_for()
{
    for _ in {1..200}; do
        select_directly select retry_select
        [[ $($CLICKHOUSE_CLIENT -q "SELECT uniqExactIf(t, a = $2) FROM dst") -ge $1 ]] && return
        sleep 0.2
    done
    echo "Timeout: fewer than $1 tables have delivered the row $2"
    exit 1
}

# The new directory is filled before it gets its name: a file created while the table loads the directory may be missed.
function replace()
{
    mkdir "$dir/$1.new"
    # The new file has the inode and the size of the old one, as a file system that reuses inode numbers can do. Not on
    # macOS: there the table compares listings of the path and takes it for the same file.
    [[ -e "$dir/$1.held" ]] && mv "$dir/$1.held" "$dir/$1.new/f.log"
    echo '{"a":2}' > "$dir/$1.new/f.log"
    [[ $1 == retry* ]] && ln -s loop "$dir/$1.new/loop"
    mv "$dir/$1.new" "$dir/$1"
}

wait_for 7 1

if [[ $(uname -s) == Linux ]]; then
    ln "$dir/deleted/f.log" "$dir/deleted.held"
    ln "$dir/renamed/f.log" "$dir/renamed.held"
fi

for t in deleted glob select; do
    rm -rf "${dir:?}/$t"
    replace "$t"
done
for t in renamed retry retry_select; do
    mv "$dir/$t" "$dir/$t.old"
    replace "$t"
done
mkdir "$dir/symlink.2"
echo '{"a":2}' > "$dir/symlink.2/f.log"
ln -sfn symlink.2 "$dir/symlink"

wait_for 5 2
# An event of the old directory must not make a SELECT read the file of that name in the new one.
rm "$dir/retry_select.old/f.log"
echo '{"a":9}' > "$dir/retry_select.old/f.log"
# Longer than the interval between two tries to load the directory.
sleep 1.5
select_directly retry_select
$CLICKHOUSE_CLIENT -q "SELECT 'cannot be loaded yet', t, groupArray(a) FROM dst WHERE t LIKE 'retry%' GROUP BY t ORDER BY t"
rm "$dir/retry/loop" "$dir/retry_select/loop"
wait_for 7 2

# The new directory is watched.
for t in $cases; do
    echo '{"a":3}' >> "$dir/$t/f.log"
done
wait_for 7 3

$CLICKHOUSE_CLIENT -q "SELECT t, arraySort(groupArray(a)) FROM dst GROUP BY t ORDER BY t"

for t in $cases; do
    [[ $t == *select ]] || echo "DROP TABLE mv_$t;"
    echo "DROP TABLE fl_$t;"
done | $CLICKHOUSE_CLIENT
$CLICKHOUSE_CLIENT -q "DROP TABLE dst"
rm -rf "${dir:?}"
