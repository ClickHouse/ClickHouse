#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -euo pipefail

dir=$(mktemp -d "${CLICKHOUSE_TMP}/parquet_sample_XXXXXX")
trap 'rm -rf "$dir"' EXIT

# One block split into 64 row groups of 1024 rows each.
${CLICKHOUSE_LOCAL} --query "
    SELECT number AS n, toString(number) AS s FROM numbers(65536)
    SETTINGS max_threads = 1, max_block_size = 65536, output_format_parquet_row_group_size = 1024
    FORMAT Parquet" > "$dir/data.parquet"
cp "$dir/data.parquet" "$dir/other.parquet"

file="file('$dir/data.parquet', Parquet)"
for by_group in 0 1; do
    # Populate the whole-file count cache first. The metadata path and the reader
    # must agree on the sample, even with different filters and parallelism.
    ${CLICKHOUSE_LOCAL} --use_parquet_row_group_sampling="$by_group" --query "
        SELECT count() FROM $file;
        SELECT count() > 0 AND count() < 65536,
               count() = (SELECT count() FROM $file SAMPLE 0.5),
               groupBitXor(cityHash64(n)) = (SELECT groupBitXor(cityHash64(n)) FROM $file SAMPLE 1/2 SETTINGS max_threads = 1),
               sumIf(n, n % 7 = 1) = (SELECT sum(n) FROM $file SAMPLE 1/2 PREWHERE n % 7 = 1),
               countIf(n != _row_number OR s != toString(n)) = 0,
               max(n) = (SELECT max(n) FROM $file SAMPLE 1/2)
        FROM $file SAMPLE 1/2
        SETTINGS max_threads = 4, input_format_parquet_preserve_order = 0;
        SELECT (min(c) = 1024 AND max(c) = 1024) = $by_group
        FROM (SELECT count() AS c FROM $file SAMPLE 1/2 GROUP BY intDiv(n, 1024));
        SELECT uniqExact(digest) = 2 FROM
            (SELECT _path, groupBitXor(cityHash64(n)) AS digest FROM file('$dir/*.parquet') SAMPLE 1/2 GROUP BY _path);
        SELECT count() FROM $file SAMPLE 0 WHERE n % 7 = 1;
        SELECT count() FROM $file WHERE n % 7 = 1;
        SELECT count() FROM $file SAMPLE 0;
        SELECT count() FROM $file SAMPLE 1;
    "

    # A standalone sampled count needs the footer but no column pages.
    ${CLICKHOUSE_LOCAL} --use_parquet_row_group_sampling="$by_group" --print-profile-events --query "
        SELECT count() FROM $file SAMPLE 1/2
    " 2>&1 | awk '/^[0-9]+$/ { rows = $1 } /ParquetReadPages:/ { pages += $(NF - 1) } END { print (rows > 0 && rows < 65536 && pages == 0) }'
done

# Group sampling must skip physical reads. A filter applied after decoding would
# return the same rows but still charge all 64 groups to ParquetReadRowGroups.
${CLICKHOUSE_LOCAL} --print-profile-events --query "
    SELECT sum(n) FROM $file SAMPLE 1/2 SETTINGS use_parquet_row_group_sampling = 1, max_threads = 1
" 2>&1 | awk '/ParquetReadRowGroups:/ { groups += $(NF - 1) } END { print (groups > 0 && groups < 64) }'

for query in "$file SAMPLE 2" "$file SAMPLE 1/2 OFFSET 1/2" "file('$dir/data.parquet', CSV, 'n UInt64') SAMPLE 1/2"; do
    if output=$(${CLICKHOUSE_LOCAL} --query "SELECT count() FROM $query" 2>&1); then
        echo "Unexpectedly accepted $query"
        exit 1
    fi
    grep -o 'SAMPLING_NOT_SUPPORTED' <<< "$output"
done
