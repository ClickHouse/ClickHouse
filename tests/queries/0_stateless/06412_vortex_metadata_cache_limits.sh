#!/usr/bin/env bash
# Tags: no-fasttest
# ^ the Vortex format is not included in the fast test build

# With room for one footer in the Vortex metadata cache, by `vortex_metadata_cache_max_entries` or by
# `vortex_metadata_cache_size`, a file read again after another file is a miss.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

if [ "$(${CLICKHOUSE_LOCAL} --query "SELECT value FROM system.build_options WHERE name = 'USE_VORTEX'")" != "1" ]; then
    echo "@@SKIP@@: the build has no Vortex format"
    exit 0
fi

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_vortex"
rm -rf "${dir}"
mkdir -p "${dir}"

# The hashes do not compress, so the files are over the 64 KiB that Vortex reads to find its footer.
for name in a b; do
    ${CLICKHOUSE_LOCAL} --query "SELECT number AS x, cityHash64(number, '${name}') AS h FROM numbers(20000) FORMAT Vortex" > "${dir}/${name}.vortex"
done
# The version of a file modified long ago identifies its content.
touch -m -d '2020-01-01 00:00:01' "${dir}/a.vortex" "${dir}/b.vortex"

read_file() {
    echo "SELECT sum(x) FROM file('${dir}/$1.vortex', 'Vortex', 'x UInt64, h UInt64') FORMAT Null;"
}

footer_bytes=$(${CLICKHOUSE_LOCAL} --query "$(read_file a) SELECT value FROM system.metrics WHERE metric = 'VortexMetadataCacheBytes'")

run() {
    ${CLICKHOUSE_LOCAL} --query "$(read_file a)$(read_file b)$(read_file a)$(read_file a)
        SELECT '$1', sumIf(value, event = 'VortexMetadataCacheHits'), sumIf(value, event = 'VortexMetadataCacheMisses'),
            sumIf(value, event = 'VortexMetadataCacheWeightLost') > 0
        FROM system.events" -- "${@:2}"
}

run 'no limit'
run 'max_entries = 1' --vortex_metadata_cache_max_entries=1
run 'size = 1.5 footers' --vortex_metadata_cache_size=$((footer_bytes * 3 / 2))

rm -rf "${dir}"
