#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: Parquet is not available in the fast test build.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Parquet files with data pages that have no values, https://github.com/ClickHouse/ClickHouse/issues/128300

# x Array(Int32) = [1], [2], [3] written by pyarrow with data_page_size=1, write_batch_size=1, data page v1 and v2:
# pages with 1, 1, 0, 1 values, the offset index gives the empty page and the next one the same first row.
SIMPLE_V1='UEFSMRUEFRgVHEwVBhUAEgAADCwBAAAAAgAAAAMAAAAVABUeFSIsFQIVEBUGFQYAAA84AgAAAAIAAgAAAAIDAQIAFQAVHhUiLBUCFRAVBhUGAAAPOAIAAAACAAIAAAACAwECARUAFRIVFiwVABUQFQYVBgAACSAAAAAAAAAAAAEVABUeFSIsFQIVEBUGFQYAAA84AgAAAAIAAgAAAAIDAgICGUwWQBVEFgAAFoQBFUQWAgAWyAEVOBYEABaAAhVEFgQAABUEGUw1ABgGc2NoZW1hFQIANQIYAXgVAhUGTDwAAAA1BBgEbGlzdBUCABUCJQIYB2VsZW1lbnQAFgYZHBkcJgAcFQIZNQAGEBk4AXgEbGlzdAdlbGVtZW50FQIWBhaoAha8AiZAJggpLBUEFQAVAgAVABUQFQgAPCkmBgAZRgAAAAYAABbEAhVEABaoAhYGJggWvAIAKCBwYXJxdWV0LWNwcC1hcnJvdyB2ZXJzaW9uIDI0LjAuMBkcHAAAAL0AAABQQVIx'
SIMPLE_V2='UEFSMRUEFRgVHEwVBhUAEgAADCwBAAAAAgAAAAMAAAAVBhUOFQ5cFQIVABUCFRAVBBUEEgAAAgACAwECABUGFQ4VDlwVAhUAFQIVEBUEFQQSAAACAAIDAQIBFQYVAhUCXBUAFQAVABUQFQAVABIAAAEVBhUOFQ5cFQIVABUCFRAVBBUEEgAAAgACAwICAhlMFkAVOhYAABZ6FToWAgAWtAEVLhYEABbiARU6FgQAABUEGUw1ABgGc2NoZW1hFQIANQIYAXgVAhUGTDwAAAA1BBgEbGlzdBUCABUCJQIYB2VsZW1lbnQAFgYZHBkcJgAcFQIZNQAGEBk4AXgEbGlzdAdlbGVtZW50FQIWBhaQAhaUAiZAJggpLBUEFQAVAgAVABUQFQgAPCkmBgAZRgAAAAYAABacAhVCABaQAhYGJggWlAIAKCBwYXJxdWV0LWNwcC1hcnJvdyB2ZXJzaW9uIDI0LjAuMBkcHAAAAL0AAABQQVIx'
# m Map(String, Int32), aa Array(Array(Int32)), 5 rows, data page v2, data_page_size=64: an empty page in every leaf.
NESTED_V2='UEFSMRUEFTIVNEwVChUAEgAAGRABAAAAMAEFPDEBAAAAMgEAAAAzAQAAADQVBhUQFRBcFQgVABUIFRAVBBUEEgAACAAIAgID5AAVBhUCFQJcFQAVABUAFRAVABUAEgAAAhUGFQ4VDlwVAhUAFQIVEBUEFQQSAAACAAICAwIEFQQVKBUsTBUKFQASAAAUTAAAAAABAAAAAgAAAAMAAAAEAAAAFQYVEBUQXBUIFQAVCBUQFQQVBBIAAAgACAMCA+QAFQYVAhUCXBUAFQAVABUQFQAVABIAAAIVBhUOFQ5cFQIVABUCFRAVBBUEEgAAAgACAwMCBBUEFTAVNEwVDBUAEgAAGFwAAAAAAQAAAAIAAAADAAAABAAAAAUAAAAVBhUSFRJcFQgVABUEFRAVBBUGEgAAA0QACAUCA5QAFQYVFBUUXBUIFQAVBBUQFQQVBhIAAANEAAgFAwPaCAAVBhUCFQJcFQAVABUAFRAVABUAEgAAAxUGFRQVFFwVBBUAFQIVEBUEFQYSAAADBAAEBQMDLAAAGTwWWBU8FgAAFpQBFS4WCAAWwgEVOhYIABk2CAACABk8FsQCFTwWAAAWgAMVLhYIABauAxU6FggAABlMFrgEFT4WAAAW9gQVQBYEABa2BRUuFggAFuQFFUAWCAAAFQQZrDUAGAZzY2hlbWEVBAA1AhgBbRUCFQJMLAAAADUEGAlrZXlfdmFsdWUVBAAVDCUAGANrZXklAEwcAAAAFQIlAhgFdmFsdWUANQIYAmFhFQIVBkw8AAAANQQYBGxpc3QVAgA1AhgHZWxlbWVudBUCFQZMPAAAADUEGARsaXN0FQIAFQIlAhgHZWxlbWVudAAWChkcGTwmABwVDBk1AAYQGTgBbQlrZXlfdmFsdWUDa2V5FQIWChbyARb0ASZYJggpLBUEFQAVAgAVABUQFQYAPBYKGSYKABk2AAAKAAAWpAYVPgAmABwVAhk1AAYQGTgBbQlrZXlfdmFsdWUFdmFsdWUVAhYKFugBFuwBJsQCJvwBKSwVBBUAFQIAFQAVEBUGADwpJgoAGUYAAAAKAAAW4gYVNgAmABwVAhk1AAYQGVgCYWEEbGlzdAdlbGVtZW50BGxpc3QHZWxlbWVudBUCFhQWuAIWvAImuAQm6AMpLBUEFQAVAgAVABUQFQgAPCk2CgoAGWYAAAAAABQAABaYBxVGABaSBhYKJggWnAYAKCBwYXJxdWV0LWNwcC1hcnJvdyB2ZXJzaW9uIDI0LjAuMBk8HAAAHAAAHAAAAM8BAABQQVIx'
# x Nullable(Int32) = 0, 1, 4, 5, 6, 7 in four v1 pages with 2, 0, 2, 2 values, offset index first rows 0, 2, 2, 4,
# column index min/max per page [0, 1], [2, 3], [4, 5], [6, 7].
FLAT='UEFSMRUAFRwVHCwVBBUAFQYVBgAAAgAAAAQBAAAAAAEAAAAVABUcFRwsFQAVABUGFQYAAAIAAAAEAQIAAAADAAAAFQAVHBUcLBUEFQAVBhUGAAACAAAABAEEAAAABQAAABUAFRwVHCwVBBUAFQYVBgAAAgAAAAQBBgAAAAcAAAAZQQICAgIZSAQAAAAABAIAAAAEBAAAAAQGAAAAGUgEAQAAAAQDAAAABAUAAAAEBwAAABUCGUYAAAAAKYYABAAEAAQABAAZTBYIFT4WAAAWRhU+FgQAFoQBFT4WBAAWwgEVPhYIAAAVBBksNQAYBnNjaGVtYRUCABUCJQIYAXgAFgwZHBkcJgAcFQIZJQYAGRgBeBUAFgwW+AEW+AEmCDwYBAcAAAAYBAAAAAAWACgEBwAAABgEAAAAABERABkcFQAVABUIADwpBhkmABAAABaKAxVCFoACFYoBABb4ARYMJggW+AEAKCBwYXJxdWV0LWNwcC1hcnJvdyB2ZXJzaW9uIDI0LjAuMBkcHAAAAKcAAABQQVIx'
# SIMPLE_V2 changed to x = [1, 2], [3]: the second page continues row 0 (num_rows 0), and the offset index
# gives it, the empty page and the last page the same first row.
CONTINUED_V2='UEFSMRUEFRgVHEwVBhUAEgAADCwBAAAAAgAAAAMAAAAVBhUOFQ5cFQIVABUCFRAVBBUEEgAAAgACAwECABUGFQ4VDlwVAhUAFQAVEBUEFQQSAAACAQIDAQIBFQYVAhUCXBUAFQAVABUQFQAVABIAAAEVBhUOFQ5cFQIVABUCFRAVBBUEEgAAAgACAwICAhlMFkAVOhYAABZ6FToWAgAWtAEVLhYCABbiARU6FgIAABUEGUw1ABgGc2NoZW1hFQIANQIYAXgVAhUGTDwAAAA1BBgEbGlzdBUCABUCJQIYB2VsZW1lbnQAFgQZHBkcJgAcFQIZNQAGEBk4AXgEbGlzdAdlbGVtZW50FQIWBhaQAhaUAiZAJggpLBUEFQAVAgAVABUQFQgAPCkmBgAZRgAAAAYAABacAhVCABaQAhYEJggWlAIAKCBwYXJxdWV0LWNwcC1hcnJvdyB2ZXJzaW9uIDI0LjAuMBkcHAAAAL0AAABQQVIx'
# FLAT written as non-repeated data page v2 (pyarrow, uncompressed): the second page has num_values = num_rows = 0.
FLAT_V2='UEFSMRUGFRQVFFwVBBUAFQQVABUEFQASAAAEAQAAAAABAAAAFQYVFBUUXBUAFQAVABUAFQQVABIAAAQBAgAAAAMAAAAVBhUUFRRcFQQVABUEFQAVBBUAEgAABAEEAAAABQAAABUGFRQVFFwVBBUAFQQVABUEFQASAAAEAQYAAAAHAAAAGUECAgICGUgEAAAAAAQCAAAABAQAAAAEBgAAABlIBAEAAAAEAwAAAAQFAAAABAcAAAAVAhlGAAAAACmGAAQAAAAEAAQAGUwWCBVAFgAAFkgVQBYEABaIARVAFgQAFsgBFUAWCAAAFQQZLDUAGAZzY2hlbWEVAgAVAiUCGAF4ABYMGRwZHCYAHBUCGSUGABkYAXgVABYMFoACFoACJgg8GAQHAAAAGAQAAAAAFgAoBAcAAAAYBAAAAAAREQAZHBUAFQAVCAA8KQYZJgAMAAAWkgMVQhaIAhWKAQAWgAIWDCYIFoACACggcGFycXVldC1jcHAtYXJyb3cgdmVyc2lvbiAyMy4wLjEZHBwAAACnAAAAUEFSMQ=='

D=$(cd "$CLICKHOUSE_TMP" && pwd)
echo "$SIMPLE_V1" | base64 --decode > "$D/simple_v1.parquet"
echo "$SIMPLE_V2" | base64 --decode > "$D/simple_v2.parquet"
echo "$NESTED_V2" | base64 --decode > "$D/nested_v2.parquet"
echo "$FLAT" | base64 --decode > "$D/flat.parquet"
echo "$CONTINUED_V2" | base64 --decode > "$D/continued_v2.parquet"
# The same, but the second page has its 2 values (2, 3) while the offset index still gives it no rows.
${CLICKHOUSE_LOCAL} -q "SELECT overlay(base64Decode('$FLAT'), '\\x04', 44) FORMAT RawBLOB" > "$D/flat_hidden.parquet"

for file in simple_v1 simple_v2; do
    for use_offset_index in 1 0; do
        for max_block_size in 1000 1; do
            ${CLICKHOUSE_LOCAL} -q "SELECT '$file', $use_offset_index, $max_block_size, groupArray(x) FROM (SELECT x FROM file('$D/$file.parquet') ORDER BY x)
                SETTINGS input_format_parquet_use_offset_index = $use_offset_index, input_format_parquet_max_block_size = $max_block_size"
        done
    done
done

${CLICKHOUSE_LOCAL} -q "SELECT 'simple_v2 has(x, 3)', groupArray(x) FROM (SELECT x FROM file('$D/simple_v2.parquet') WHERE has(x, 3) ORDER BY x)
    SETTINGS input_format_parquet_use_offset_index = 1"

for use_offset_index in 1 0; do
    ${CLICKHOUSE_LOCAL} -q "SELECT 'nested_v2', $use_offset_index, m, aa FROM file('$D/nested_v2.parquet') ORDER BY aa
        SETTINGS input_format_parquet_use_offset_index = $use_offset_index"
done

for use_offset_index in 1 0; do
    ${CLICKHOUSE_LOCAL} -q "SELECT 'flat', $use_offset_index, groupArray(x) FROM (SELECT x FROM file('$D/flat.parquet') ORDER BY x)
        SETTINGS input_format_parquet_use_offset_index = $use_offset_index"
done

${CLICKHOUSE_LOCAL} -q "SELECT 'flat filtered', groupArray(x) FROM (SELECT x FROM file('$D/flat.parquet') WHERE x < 2 OR (x > 3 AND x < 6) ORDER BY x)
    SETTINGS input_format_parquet_page_filter_push_down = 1, input_format_parquet_use_offset_index = 1"

${CLICKHOUSE_LOCAL} -q "SELECT 'flat_hidden', groupArray(x) FROM (SELECT x FROM file('$D/flat_hidden.parquet') ORDER BY x)
    SETTINGS input_format_parquet_use_offset_index = 1"
${CLICKHOUSE_LOCAL} -q "SELECT 'flat_hidden x = 2', groupArray(x) FROM (SELECT x FROM file('$D/flat_hidden.parquet') WHERE x = 2 ORDER BY x)
    SETTINGS input_format_parquet_page_filter_push_down = 1, input_format_parquet_use_offset_index = 1"

# FLAT with the column index giving the last page [100, 100] instead of [6, 7]: the page is pruned for x = 6 only if
# the column index is used. It is, because the header of the second page confirms that it has no values,
# https://github.com/ClickHouse/ClickHouse/issues/133700
${CLICKHOUSE_LOCAL} -q "SELECT overlay(overlay(base64Decode('$FLAT'), '\\x64', 153), '\\x64', 175) FORMAT RawBLOB" > "$D/flat_stats.parquet"
for page_filter_push_down in 1 0; do
    ${CLICKHOUSE_LOCAL} -q "SELECT 'flat_stats x = 6', $page_filter_push_down, groupArray(x) FROM (SELECT x FROM file('$D/flat_stats.parquet') WHERE x = 6)
        SETTINGS input_format_parquet_page_filter_push_down = $page_filter_push_down, input_format_parquet_use_offset_index = 1"
done
${CLICKHOUSE_LOCAL} -q "SELECT 'flat_stats', groupArray(x) FROM (SELECT x FROM file('$D/flat_stats.parquet') WHERE x < 2 OR x = 5 ORDER BY x)
    SETTINGS input_format_parquet_page_filter_push_down = 1, input_format_parquet_use_offset_index = 1"

for use_offset_index in 1 0; do
    for max_block_size in 1000 1; do
        ${CLICKHOUSE_LOCAL} -q "SELECT 'continued_v2', $use_offset_index, $max_block_size, groupArray(x) FROM (SELECT x FROM file('$D/continued_v2.parquet') ORDER BY x)
            SETTINGS input_format_parquet_use_offset_index = $use_offset_index, input_format_parquet_max_block_size = $max_block_size"
    done
done

# arrow-go continues rows in data pages v2 with num_rows 0.
CORPUS="$CUR_DIR/data_lake_corpus"
${CLICKHOUSE_LOCAL} -q "
    CREATE TABLE t ENGINE = Memory AS SELECT * FROM file('$CORPUS/parquet/arrow-go-v18.4.1/nested.dpv2.small_pages.parquet')
        SETTINGS input_format_parquet_use_offset_index = 0, input_format_parquet_max_block_size = 7, max_block_size = 7;
    CREATE TABLE e AS t ENGINE = Memory;
    INSERT INTO e SELECT * FROM file('$CORPUS/expected/deb4df4c21b50dfc.jsonl.zst', JSONEachRow);
    SELECT 'arrow-go small pages', (SELECT count(), sum(cityHash64(tuple(*))) FROM t) = (SELECT count(), sum(cityHash64(tuple(*))) FROM e)"

# Required x Int32 = 0, 1, 4, 5, 6, 7 in four pages with 2, 0, 2, 2 values, offset index first rows 0, 2, 2, 4:
# the column index gives the empty page `null_pages` and empty min/max, which must not be decoded.
REQUIRED='UEFSMRUAFRAVECwVBBUAFQYVBgAAAAAAAAEAAAAVABUAFQAsFQAVABUGFQYAABUAFRAVECwVBBUAFQYVBgAABAAAAAUAAAAVABUQFRAsFQQVABUGFQYAAAYAAAAHAAAAGUECAQICGUgEAAAAAAAEBAAAAAQGAAAAGUgEAQAAAAAEBQAAAAQHAAAAFQIZRgAAAAAAGUwWCBUyFgAAFjoVIhYEABZcFTIWBAAWjgEVMhYIAAAVBBksNQAYBnNjaGVtYRUCABUCJQAYAXgAFgwZHBkcJgAcFQIZJQYAGRgBeBUAFgwWuAEWuAEmCDwYBAcAAAAYBAAAAAAWACgEBwAAABgEAAAAABERABkcFQAVABUIAAAWpgIVQBbAARVmABa4ARYMJggWuAEAKCBwYXJxdWV0LWNwcC1hcnJvdyB2ZXJzaW9uIDI0LjAuMBkcHAAAAJ4AAABQQVIx'
echo "$REQUIRED" | base64 --decode > "$D/required.parquet"
for x in 0 5 6; do
    ${CLICKHOUSE_LOCAL} -q "SELECT 'required x = $x', groupArray(x) FROM (SELECT x FROM file('$D/required.parquet') WHERE x = $x)
        SETTINGS input_format_parquet_page_filter_push_down = 1, input_format_parquet_use_offset_index = 1"
done

# Non-repeated data page v2: the second page has no values and no rows in its header, so both indexes stay usable,
# which is visible with the column index giving the last page [100, 100] instead of [6, 7].
echo "$FLAT_V2" | base64 --decode > "$D/flat_v2.parquet"
${CLICKHOUSE_LOCAL} -q "SELECT overlay(overlay(base64Decode('$FLAT_V2'), '\\x64', 157), '\\x64', 179) FORMAT RawBLOB" > "$D/flat_v2_stats.parquet"
# The same, but the second page header has 2 values and 2 rows (2, 3) while the offset index still gives it no rows.
${CLICKHOUSE_LOCAL} -q "SELECT overlay(overlay(base64Decode('$FLAT_V2'), '\\x04', 45), '\\x04', 49) FORMAT RawBLOB" > "$D/flat_v2_hidden.parquet"
for use_offset_index in 1 0; do
    ${CLICKHOUSE_LOCAL} -q "SELECT 'flat_v2', $use_offset_index, groupArray(x) FROM (SELECT x FROM file('$D/flat_v2.parquet') ORDER BY x)
        SETTINGS input_format_parquet_use_offset_index = $use_offset_index"
done
for page_filter_push_down in 1 0; do
    ${CLICKHOUSE_LOCAL} -q "SELECT 'flat_v2_stats x = 6', $page_filter_push_down, groupArray(x) FROM (SELECT x FROM file('$D/flat_v2_stats.parquet') WHERE x = 6)
        SETTINGS input_format_parquet_page_filter_push_down = $page_filter_push_down, input_format_parquet_use_offset_index = 1"
done
${CLICKHOUSE_LOCAL} -q "SELECT 'flat_v2_stats', groupArray(x) FROM (SELECT x FROM file('$D/flat_v2_stats.parquet') WHERE x < 2 OR x = 5 ORDER BY x)
    SETTINGS input_format_parquet_page_filter_push_down = 1, input_format_parquet_use_offset_index = 1"
${CLICKHOUSE_LOCAL} -q "SELECT 'flat_v2_hidden x = 2', groupArray(x) FROM (SELECT x FROM file('$D/flat_v2_hidden.parquet') WHERE x = 2 ORDER BY x)
    SETTINGS input_format_parquet_page_filter_push_down = 1, input_format_parquet_use_offset_index = 1"
