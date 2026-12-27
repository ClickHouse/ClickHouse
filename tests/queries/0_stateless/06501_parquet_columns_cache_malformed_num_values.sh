#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: Parquet support is not built in fast-test images

# A `Parquet` file whose metadata claims a value count beyond `size_t` or a negative one: the columns cache
# estimates the size of a chunk from it, which must not be converted to `size_t` out of range (undefined behavior).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# One required `Int64` row containing 7, whose footer claims 2^62 values.
HUGE_HEX='504152311500151015102c1502150015061506000007000000000000001502192c4806736368656d6115020015042500180178001602191c191c26081c150419250006191801781500168080808080808080800116321632260800001632160200004500000050415231'
# The same with -1 values.
NEGATIVE_HEX='504152311500151015102c1502150015061506000007000000000000001502192c4806736368656d6115020015042500180178001602191c191c26081c150419250006191801781500160116321632260800001632160200003c00000050415231'

for kind in huge negative; do
    file="${CLICKHOUSE_TEST_UNIQUE_NAME}_${kind}.parquet"
    if [ "$kind" = huge ]; then hex=$HUGE_HEX; else hex=$NEGATIVE_HEX; fi
    python3 -c "import sys; open(sys.argv[1], 'wb').write(bytes.fromhex(sys.argv[2]))" "${USER_FILES_PATH}/${file}" "$hex"
    # Old enough to be cached.
    touch -d '2020-01-01' "${USER_FILES_PATH}/${file}"
    for _ in 1 2; do
        $CLICKHOUSE_CLIENT -q "
            SELECT x FROM file('${file}', Parquet, 'x Int64')
            SETTINGS use_columns_cache = 1, max_threads = 1, input_format_parquet_filter_push_down = 0" 2>&1 \
            | grep -o -m1 -E '^[0-9]+$|negative value count'
    done
    rm -f "${USER_FILES_PATH}/${file}"
done
