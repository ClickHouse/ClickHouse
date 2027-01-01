#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# clickhouse-local with a relative `--path` and a filesystem cache with a relative `path` failed with LOGICAL_ERROR.

WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${WORK_DIR}"
mkdir -p "${WORK_DIR}"
trap 'rm -rf "${WORK_DIR}"' EXIT
cd "${WORK_DIR}" || exit 1

cat > config.yaml <<EOF
filesystem_caches:
    cache:
        path: 'relative_cache'
        max_size: '1G'
EOF

$CLICKHOUSE_LOCAL --config-file config.yaml --path data --query "
    SELECT cache_name, match(path, '^/.+/data/cache/relative_cache/?$') FROM system.filesystem_cache_settings ORDER BY cache_name
"

cat > config_empty_caches_path.yaml <<EOF
filesystem_caches_path: ''
filesystem_caches:
    cache:
        path: 'relative_cache'
        max_size: '1G'
EOF

$CLICKHOUSE_LOCAL --config-file config_empty_caches_path.yaml --path data --query "
    SELECT cache_name, match(path, '^/.+/data/caches/relative_cache/?$') FROM system.filesystem_cache_settings ORDER BY cache_name
"

cat > config_external_cache_disk.yaml <<EOF
filesystem_caches_path: ''
storage_configuration:
    disks:
        a_local:
            type: object_storage
            object_storage_type: local
            path: '${WORK_DIR}/blobs/'
        b_cache:
            type: cache
            disk: a_local
            path: '${WORK_DIR}/external_cache/'
            max_size: '1G'
EOF

$CLICKHOUSE_LOCAL --config-file config_external_cache_disk.yaml --path data --query "
    SELECT name FROM system.disks WHERE name = 'b_cache'
"

# An explicit relative `filesystem_caches_path` is resolved against the working directory, not against `--path`.
cat > config_relative_caches_path.yaml <<EOF
filesystem_caches_path: 'cache/'
filesystem_caches:
    cache:
        path: 'relative_cache'
        max_size: '1G'
storage_configuration:
    disks:
        a_local:
            type: object_storage
            object_storage_type: local
            path: '${WORK_DIR}/blobs/'
        b_cache:
            type: cache
            disk: a_local
            path: '${WORK_DIR}/cache/external/'
            max_size: '1G'
EOF

$CLICKHOUSE_LOCAL --config-file config_relative_caches_path.yaml --path data --query "
    SELECT name FROM system.disks WHERE name = 'b_cache';
    SELECT cache_name, match(path, '^/.+/cache/relative_cache/?$') AND path NOT LIKE '%/data/cache/%'
    FROM system.filesystem_cache_settings WHERE cache_name = 'cache'
"

# A relative `custom_cached_disks_base_directory` is resolved against the working directory.
cat > config_relative_custom_cached_disks.yaml <<EOF
custom_cached_disks_base_directory: 'rel_custom/'
custom_local_disks_base_directory: '${WORK_DIR}/'
EOF

$CLICKHOUSE_LOCAL --config-file config_relative_custom_cached_disks.yaml --path "${WORK_DIR}/data_custom" --query "
    CREATE TABLE t (a Int32) ENGINE = MergeTree ORDER BY a
    SETTINGS disk = disk(type = cache, path = 'c1/', max_size = '1Gi',
        disk = disk(type = object_storage, object_storage_type = local, metadata_type = local, path = '${WORK_DIR}/blobs_custom/'));
    INSERT INTO t VALUES (1);
    SELECT a FROM t;
    SELECT match(path, '^/.+/rel_custom/c1/?$') FROM system.filesystem_cache_settings WHERE path LIKE '%rel_custom%';
"
