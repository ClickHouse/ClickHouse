#!/usr/bin/env bash
# Tags: no-fasttest
# UNIQUE KEY: a power loss after an INSERT has written its part and before it commits; the part fails to load and is removed.
# Red if it is detached (`detached 1`) or its directory is left.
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
CREATE TABLE uk.t (id UInt32, v UInt32) ENGINE = MergeTree ORDER BY id UNIQUE KEY (id) SETTINGS merge_selector_algorithm = 'Manual';
INSERT INTO uk.t SELECT number, 1 FROM numbers(10);
INSERT INTO uk.t SELECT 10 + number, 1 FROM numbers(10);
" < /dev/null

# Replaces a key of each part, and is held once its part is in the part set, before the commit.
$LOCAL --query "
SYSTEM STOP MERGES uk.t;
SYSTEM ENABLE FAILPOINT unique_key_insert_pause_before_commit;
INSERT INTO uk.t SELECT 5 + 10 * number, 2 FROM numbers(2);
" < /dev/null > /dev/null 2>&1 &
pid=$!

written=""
for _ in $(seq 600); do
    written=$(ls -d "${work}"/db/store/*/*/all_3_3_0 2> /dev/null)
    [ -n "${written}" ] && break
    sleep 0.1
done
kill -9 "${pid}"
wait "${pid}" 2> /dev/null
[ -n "${written}" ] || { echo "the INSERT did not write its part"; exit 1; }

# What a power loss leaves of a file that was written and not synced.
bitmaps=("${written}"/delete_bitmap*)
echo "bitmaps ${#bitmaps[@]}"
for bitmap in "${bitmaps[@]}"; do
    : > "${bitmap}"
done

$LOCAL --query "SELECT 'detached', count() FROM system.detached_parts WHERE database = 'uk' AND table = 't'" < /dev/null
echo "directory $([ -e "${written}" ] && echo left || echo gone)"

$LOCAL --query "INSERT INTO uk.t SELECT 5 + 10 * number, 3 FROM numbers(2)" < /dev/null
pack=("${work}"/db/store/*/*/all_*/delete_bitmaps.packed)
part=$(basename "$(dirname "${pack[0]}")")
# `0_all_1_1_0`, the first name in the index, becomes `0_all_1_2_0`.
printf '2' | dd of="${pack[0]}" bs=1 seek=18 count=1 conv=notrunc status=none
$LOCAL --query "
SELECT 'damaged pack', reason FROM system.detached_parts WHERE database = 'uk' AND table = 't' AND name LIKE '%${part}';
SELECT 'active', count() FROM system.parts WHERE database = 'uk' AND table = 't' AND active AND name = '${part}'" < /dev/null

rm -rf "${work}"
