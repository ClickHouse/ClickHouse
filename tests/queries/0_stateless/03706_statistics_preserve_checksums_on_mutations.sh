#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest - CountMinSketch is not compiled

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Disable force_primary_key_reverse_order: creates MergeTree with ORDER BY, tests mutations and checksums
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --force_primary_key_reverse_order=0"

$CLICKHOUSE_CLIENT -nm -q "
drop table if exists mt;
create table mt (key Int, value String) engine=MergeTree() order by key settings
  index_granularity=100,
  index_granularity_bytes=10e6,
  min_bytes_for_wide_part=0,
  -- otherwise sparse info will be different, since for INSERTs the sparse ratio is calculated for the whole block, while for mutations for each granula (FIXME?)
  ratio_of_defaults_for_sparse_serialization=1,
  map_serialization_version='basic',
  map_serialization_version_for_zero_level_parts='basic',
  -- adaptive codec selection picks a codec per part, so INSERT and mutation parts compress differently
  enable_adaptive_codec_selection=0,
  -- Pin serialization_info_version to 'basic': with 'with_types', the INSERT and mutation
  -- paths may produce different serialization.json content (different type version metadata),
  -- causing checksum mismatches that are not actual data corruption.
  serialization_info_version='basic',
  -- This uncovers the bug
  auto_statistics_types='uniq,basic,countmin,tdigest',
  enable_block_number_column=0,
  enable_block_offset_column=0,
  enable_adaptive_codec_selection=0
;
SET materialize_statistics_on_insert = 1;
insert into mt select number, repeat('a', number) from numbers(10e3) settings max_block_size=1e6;
-- { echo }
select count() from mt;
"

hashes="$($CLICKHOUSE_CLIENT -q "select (hash_of_all_files, hash_of_uncompressed_files, uncompressed_hash_of_compressed_files) from system.parts where database = currentDatabase() and table = 'mt'")"
$CLICKHOUSE_CLIENT -nm -q "
-- { echo }
alter table mt rewrite parts settings mutations_sync=2;
select count() from mt;
detach table mt;
attach table mt;
select count() from mt;
"

new_hashes="$($CLICKHOUSE_CLIENT -q "select (hash_of_all_files, hash_of_uncompressed_files, uncompressed_hash_of_compressed_files) from system.parts where database = currentDatabase() and table = 'mt' and active")"
if [ "$hashes" != "$new_hashes" ]; then
  echo "Hashes does not matches: '$hashes' vs '$new_hashes'"
else
  echo "Hashes are the same"
fi
