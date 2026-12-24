#!/usr/bin/env bash
# Tags: no-fasttest
# UNIQUE KEY: a power loss after an INSERT has written its part and before it commits; the part fails to load and is removed.
# Red if it is detached (`detached 1`), its directory is left, or a repeat of the INSERT is taken for a duplicate (`TIMEOUT_EXCEEDED`).
# A committed part whose bitmap pack changed at the same size fails to load and is detached. Red if it stays active.
# no-fasttest: a UNIQUE KEY INSERT writes the dense-index SST, which needs RocksDB.
# A private `clickhouse-local` database, whose process can be killed.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

work="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${work}"
mkdir -p "${work}"

cat > "${work}/cfg.xml" <<XML
<clickhouse>
    <zookeeper><implementation>testkeeper</implementation></zookeeper>
</clickhouse>
XML

LOCAL="${CLICKHOUSE_LOCAL} --config-file=${work}/cfg.xml --path ${work}/db --enable_unique_key 1"

$LOCAL --query "
CREATE DATABASE uk ENGINE = Atomic;
CREATE TABLE uk.t (id UInt32, v UInt32) ENGINE = MergeTree ORDER BY id UNIQUE KEY (id)
SETTINGS merge_selector_algorithm = 'Manual', non_replicated_deduplication_window = 100;
INSERT INTO uk.t SELECT number, 1 FROM numbers(10);
INSERT INTO uk.t SELECT 10 + number, 1 FROM numbers(10);
" < /dev/null

# Replaces a key of each part, and is held once its part is in the part set, before the commit.
insert="INSERT INTO uk.t VALUES (5, 2), (15, 2)"
$LOCAL --query "
SYSTEM STOP MERGES uk.t;
SYSTEM ENABLE FAILPOINT unique_key_insert_pause_before_commit;
${insert};
" < /dev/null > /dev/null 2>&1 &
pid=$!

# The deduplication record is written after the part.
record=""
for _ in $(seq 600); do
    record=$(grep -ls all_3_3_0 "${work}"/db/store/*/*/deduplication_logs/*)
    [ -n "${record}" ] && break
    sleep 0.1
done
kill -9 "${pid}"
wait "${pid}" 2> /dev/null
[ -n "${record}" ] || { echo "the INSERT did not write its deduplication record"; exit 1; }
written="${record%/deduplication_logs/*}/all_3_3_0"

# What a power loss leaves of a file that was written and not synced.
bitmaps=("${written}"/delete_bitmap*)
echo "bitmaps ${#bitmaps[@]}"
for bitmap in "${bitmaps[@]}"; do
    : > "${bitmap}"
done

# A load that fails after it has found the part leaves the part to the next one, with its deduplication record.
mutation="$(dirname "${written}")/mutation_99.txt"
echo broken > "${mutation}"
$LOCAL --query "SELECT count() FROM uk.t" < /dev/null 2>&1 | grep -q CANNOT_PARSE_INPUT || echo "the load did not fail"
rm "${mutation}"

$LOCAL --query "SELECT 'detached', count() FROM system.detached_parts WHERE database = 'uk' AND table = 't'" < /dev/null
echo "directory $([ -e "${written}" ] && echo left || echo gone)"
# A duplicate waits for the last commit to be visible, forever here: `testkeeper` lost the transaction log with its process.
$LOCAL --max_execution_time 60 --query "${insert}; SELECT 'repeated', count() FROM uk.t WHERE v = 2" < /dev/null || exit 1

# The part of the repeated INSERT holds the only pack.
pack=("${work}"/db/store/*/*/all_*/delete_bitmaps.packed)
part=$(basename "$(dirname "${pack[0]}")")
# `0_all_1_1_0`, the first name in the index, becomes `0_all_1_2_0`.
printf '2' | dd of="${pack[0]}" bs=1 seek=18 count=1 conv=notrunc status=none
$LOCAL --query "
SELECT 'damaged pack', reason FROM system.detached_parts WHERE database = 'uk' AND table = 't' AND name LIKE '%${part}';
SELECT 'active', count() FROM system.parts WHERE database = 'uk' AND table = 't' AND active AND name = '${part}'" < /dev/null

rm -rf "${work}"
