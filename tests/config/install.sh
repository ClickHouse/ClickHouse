#!/bin/bash

# script allows to install configs for clickhouse server and clients required
# for testing (stateless and stateful tests)

set -x -e

DEST_SERVER_PATH="${1:-/etc/clickhouse-server}"
DEST_CLIENT_PATH="${2:-/etc/clickhouse-client}"
SRC_PATH="$( cd "$(dirname "$0")" >/dev/null 2>&1 ; pwd -P )"

# Below we rm -rf config.d and write into config.d, users.d and the client config directory; refuse if any of them
# is the same directory as the source tree or one of its subdirectories, since that would destroy or pollute the tracked test configs.
# Compare directory identity (device + inode) with -ef, so that bind mounts are detected as well as symlinks.
function refuse_if_dest_aliases_source()
{
    for dest_dir in "$@"; do
        for src_dir in "$SRC_PATH" "$SRC_PATH/config.d" "$SRC_PATH/users.d" "$SRC_PATH/top_level_domains"; do
            if [ "$dest_dir" -ef "$src_dir" ]; then
                echo "Refusing to install: destination directory $dest_dir is the same directory as source directory $src_dir. This script deletes and repopulates the destination configs, which would destroy or pollute the tracked test configs." >&2
                exit 1
            fi
        done
    done
}

refuse_if_dest_aliases_source "$DEST_SERVER_PATH" "$DEST_SERVER_PATH/config.d" "$DEST_SERVER_PATH/users.d" "$DEST_CLIENT_PATH"

if [ $# -ge 2 ]; then
    shift 2
fi

FAST_TEST=0
EXPORT_S3_STORAGE_POLICIES=1
USE_AZURE_STORAGE_FOR_MERGE_TREE=${USE_AZURE_STORAGE_FOR_MERGE_TREE:0}
USE_ASYNC_INSERT=${USE_ASYNC_INSERT:0}
BUGFIX_VALIDATE_CHECK=0
PREVIOUS_RELEASE_CONFIG=0
NO_AZURE=0
KEEPER_INJECT_AUTH=1
REMOTE_DATABASE_DISK=0
LLVM_COVERAGE=0
BUILD_TYPE_CONFIGS_ONLY=0
DEFAULT_COMPRESSION_CODEC=""
USE_PARALLEL_REPLICAS_PLAN_BASED=0

while [[ "$#" -gt 0 ]]; do
    case $1 in
        --fast-test) FAST_TEST=1 && EXPORT_S3_STORAGE_POLICIES=0 ;;
        --s3-storage) EXPORT_S3_STORAGE_POLICIES=1 && USE_S3_STORAGE_FOR_MERGE_TREE=1 && RANDOMIZE_OBJECT_KEY_TYPE=1 ;;
        --parallel-rep) USE_PARALLEL_REPLICAS=1 ;;
        --parallel-rep-plan-based) USE_PARALLEL_REPLICAS_PLAN_BASED=1 ;;
        --autopr) USE_AUTOMATIC_PARALLEL_REPLICAS=1 ;;
        --db-replicated) USE_DATABASE_REPLICATED=1 ;;
        --distributed-plan) USE_DISTRIBUTED_PLAN=1 ;;
        --make-distributed-plan) USE_MAKE_DISTRIBUTED_PLAN=1 ;;
        --distributed-cache) USE_DISTRIBUTED_CACHE=1 ;;

        --wide-parts) USE_POLYMORPHIC_PARTS=1 ;;
        --db-ordinary) USE_DATABASE_ORDINARY=1 ;;

        --azure) USE_AZURE_STORAGE_FOR_MERGE_TREE=1 ;;
        --no-azure) NO_AZURE=1 ;;

        --async-insert) USE_ASYNC_INSERT=1 ;;
        --bugfix-validation) BUGFIX_VALIDATE_CHECK=1 ;;
        --previous-release) PREVIOUS_RELEASE_CONFIG=1 ;;

        --no-keeper-inject-auth) KEEPER_INJECT_AUTH=0 ;;
        --remote-database-disk) REMOTE_DATABASE_DISK=1 ;;
        --no-remote-database-disk) REMOTE_DATABASE_DISK=0 ;;

        --encrypted-storage) USE_ENCRYPTED_STORAGE=1 ;;
        --llvm-coverage) LLVM_COVERAGE=1 ;;
        --build-type-configs-only) BUILD_TYPE_CONFIGS_ONLY=1 ;;
        --default-compression-codec)
            [ -n "${2:-}" ] || { echo "Option $1 requires a value" ; exit 1 ; }
            DEFAULT_COMPRESSION_CODEC="$2" && shift ;;
        *) echo "Unknown option: $1" ; exit 1 ;;
    esac
    shift
done

# The helper queries below only read `system.build_options`, so they must not touch the persistent
# default data directory of `clickhouse-local` in the home: a table persisted there by an unrelated
# invocation, or a concurrent instance holding the directory, would make the probe fail instead of
# answering. The `--tmp` option asks for a throwaway directory, but the previous-release binary of
# the upgrade check does not know it (and defaults to a temporary directory anyway), so ask the
# binary at hand whether it supports the option.
LOCAL_TMP_OPTION=""
if clickhouse local --tmp --query "SELECT 1" > /dev/null 2>&1; then
    LOCAL_TMP_OPTION="--tmp"
fi

function check_clickhouse_version()
{
    local required_version=$1 && shift
    # ClickHouse local version 25.4.1.1.
    # ClickHouse local version 25.4.1.1 (official build).
    current_version=$(clickhouse --version | awk '{print $4}')

    if [ "$(printf '%s\n' "$required_version" "$current_version" | sort -V | head -n1)" = "$required_version" ]; then
        echo "ClickHouse version $current_version is OK (>= $required_version)"
    else
        echo "ClickHouse version $current_version is too old. Required >= $required_version"
        return 1
    fi
}

function is_fast_build()
{
    # Tests with MinIO/azure can be slow
    if [[ "$USE_S3_STORAGE_FOR_MERGE_TREE" == "1" ]] || [[ "$USE_AZURE_STORAGE_FOR_MERGE_TREE" == "1" ]]; then
        return 1
    fi
    # Encrypted storage is slow (but it is enabled only for object storages)
    if [[ "$USE_ENCRYPTED_STORAGE" == "1" ]]; then
        return 1
    fi
    # Coverage instrumentation is ~2-3x slower. WITH_COVERAGE has a dedicated row in
    # system.build_options; the coverage flags are applied per-directory, so they never
    # reach CXX_FLAGS and cannot be probed from there. An unanswerable probe declines,
    # because CXX_FLAGS cannot distinguish a coverage build.
    if [[ "$(clickhouse local $LOCAL_TMP_OPTION --query "SELECT upper(value) NOT IN ('ON', '1') FROM system.build_options WHERE name = 'WITH_COVERAGE'")" != "1" ]]; then
        return 1
    fi
    # sanitizers and debug builds are slow
    [ "$(clickhouse local $LOCAL_TMP_OPTION --query "SELECT value NOT LIKE '%-DSANITIZER%' AND value LIKE '%-DNDEBUG%' FROM system.build_options WHERE name = 'CXX_FLAGS'")" == "1" ]
}

# Print 1 or 0 for a CXX_FLAGS pattern in the installed binary, or fail. An unanswered probe
# must not read as false: the false arm below installs the config an msan server refuses to
# start on. `countIf` keeps the query total, since restricting it to the row yields no output.
function build_option_flag()
{
    local description=$1 pattern=$2 value rc=0
    value=$(clickhouse local $LOCAL_TMP_OPTION --query \
        "SELECT countIf(name = 'CXX_FLAGS' AND value LIKE '$pattern') > 0 FROM system.build_options") || rc=$?
    if [ "$rc" != "0" ] || { [ "$value" != "0" ] && [ "$value" != "1" ]; }; then
        echo "install.sh: cannot determine whether this is a $description (exit $rc, output '$value')" >&2
        return 1
    fi
    echo "$value"
}

# Print 1 or 0 for whether a named system.build_options row is enabled, or fail. Flags that cmake
# applies per-directory never reach CXX_FLAGS, so build_option_flag cannot probe them. A missing
# row aborts the install instead of reading as false, so a renamed option cannot go unnoticed.
function build_option_enabled()
{
    local description=$1 name=$2 value rc=0
    value=$(clickhouse local $LOCAL_TMP_OPTION --query \
        "SELECT multiIf(count() = 0, 'missing', countIf(upper(value) IN ('ON', '1')) > 0, '1', '0') \
         FROM system.build_options WHERE name = '$name'") || rc=$?
    if [ "$rc" != "0" ] || { [ "$value" != "0" ] && [ "$value" != "1" ]; }; then
        echo "install.sh: cannot determine whether this is a $description (exit $rc, output '$value')" >&2
        return 1
    fi
    echo "$value"
}

# Install the configs whose presence depends on the build flavour of the binary installed right
# now. Idempotent in both directions, so a tree installed for one build type can be re-decided
# for another (see --build-type-configs-only).
function install_build_type_configs()
{
    local is_memory_sanitizer is_sanitizer is_coverage
    # Resolve every probe before touching any file, so a failing probe cannot leave a
    # half-adjusted tree.
    is_memory_sanitizer=$(build_option_flag "MemorySanitizer build" '%-fsanitize=memory%')
    # A runtime sanitizer build is marked with -DSANITIZER (cmake/sanitize.cmake). Do not test
    # for -fsanitize=, which also matches CFI (cfi-vcall, cfi-derived-cast): its checks trap on
    # a bad vcall or cast without a sanitizer runtime, so symbolization runs at full speed.
    is_sanitizer=$(build_option_flag "sanitizer build" '%-DSANITIZER%')
    # Coverage instrumentation slows in-flush symbolization as much as a sanitizer runtime does,
    # and carries no -DSANITIZER, so the flavour is read from its own build_options row. That row
    # exists from 26.2 on; the upgrade check installs these configs for an older released server.
    if check_clickhouse_version 26.2; then
        is_coverage=$(build_option_enabled "coverage build" 'WITH_COVERAGE')
    else
        is_coverage=0
    fi

    # A non-zero global_profiler_* period is rejected by an msan server while it parses its own
    # settings, so the config must be absent rather than merely unused there.
    if [ "$is_memory_sanitizer" = "1" ]; then
        rm -f $DEST_SERVER_PATH/config.d/serverwide_trace_collector.xml
    else
        ln -sf $SRC_PATH/config.d/serverwide_trace_collector.xml $DEST_SERVER_PATH/config.d/
    fi

    if [ "$is_sanitizer" = "1" ] || [ "$is_coverage" = "1" ]; then
        ln -sf $SRC_PATH/config.d/trace_log_no_symbolize.xml $DEST_SERVER_PATH/config.d/
    else
        rm -f $DEST_SERVER_PATH/config.d/trace_log_no_symbolize.xml
    fi
}

# Re-decide the build-flavour-dependent configs of an already installed tree, leaving the rest
# of it as it is, for callers that replace the binary underneath it. Must return before the
# `rm -rf config.d` below, which would otherwise wipe the tree this mode was asked to adjust.
if [ "$BUILD_TYPE_CONFIGS_ONLY" = "1" ]; then
    echo "Going to install build-type-dependent test configs into $DEST_SERVER_PATH"
    install_build_type_configs
    exit 0
fi

echo "Going to install test configs from $SRC_PATH into $DEST_SERVER_PATH"

mkdir -p $DEST_SERVER_PATH/users.d/
mkdir -p $DEST_CLIENT_PATH

# When adding a new config or changing the existing one,
# you should check clickhouse version so that you won't
# break validations using previous ClickHouse version (like bugfix validation).

# Patching configs which are symbolic links can affect source files,
# need to delete links created by previous script versions
# Also this is generally good (least astonishment principle) not to retain any old configs
# `system_logs_export.yaml` is the exception: it is not a config of the test suite. The
# `Distributed` tables of the log export stay in the server metadata, and restoring a queued
# insert of one resolves the cluster, so a start without the definition aborts (`Code: 701`).
LOG_EXPORT_CONFIG=system_logs_export.yaml
if [ -f "$DEST_SERVER_PATH/config.d/$LOG_EXPORT_CONFIG" ]; then
    mv "$DEST_SERVER_PATH/config.d/$LOG_EXPORT_CONFIG" "$DEST_SERVER_PATH/$LOG_EXPORT_CONFIG"
fi
rm -rf "$DEST_SERVER_PATH"/config.d
mkdir -p $DEST_SERVER_PATH/config.d/
if [ -f "$DEST_SERVER_PATH/$LOG_EXPORT_CONFIG" ]; then
    mv "$DEST_SERVER_PATH/$LOG_EXPORT_CONFIG" "$DEST_SERVER_PATH/config.d/$LOG_EXPORT_CONFIG"
fi

ln -sf $SRC_PATH/config.d/tmp.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/core_dump.yaml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/zookeeper_write.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/max_num_to_warn.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/listen.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/text_log.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/blob_storage_log.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/disk_transaction_wait_for_blob_removal.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/predicate_statistics_log.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/custom_settings_prefixes.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/collect_connection_metrics.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/database_catalog_drop_table_concurrency.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/enable_access_control_improvements.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/macros.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/secure_ports.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/clusters.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/graphite.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/graphite_alternative.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/grpc_protocol.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/arrowflight.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/database_atomic.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/max_concurrent_queries.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/merge_tree_settings.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/backoff_policy.xml $DEST_SERVER_PATH/config.d/
if check_clickhouse_version 25.4; then
    ln -sf $SRC_PATH/config.d/backoff_policy_25_4.xml $DEST_SERVER_PATH/config.d/
fi
ln -sf $SRC_PATH/config.d/merge_tree_old_dirs_cleanup.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/test_cluster_with_incorrect_pw.xml $DEST_SERVER_PATH/config.d/

if check_clickhouse_version 25.10; then
    ln -sf $SRC_PATH/config.d/keeper_max_request_size.xml $DEST_SERVER_PATH/config.d/
fi
ln -sf $SRC_PATH/config.d/logging_no_rotate.xml $DEST_SERVER_PATH/config.d/
# The server isolates its filesystem in new PID and mount namespaces with a new `/proc` if it has `CAP_SYS_ADMIN`, and
# in new user and mount namespaces otherwise. A container that is not privileged, such as the one of the fast test,
# does not allow that, and the setting stays at its default, `disabled`, there. The supervisor outside of the PID
# namespace has a seccomp filter only on x86_64 and AArch64.
if check_clickhouse_version 26.11 && command -v unshare >/dev/null \
    && if unshare --mount --pid --fork --mount-proc true 2>/dev/null; then
            [[ "$(uname -m)" =~ ^(x86_64|aarch64)$ ]]
        else
            unshare --user --map-root-user --mount true 2>/dev/null
        fi; then
    ln -sf $SRC_PATH/config.d/filesystem_isolation.xml $DEST_SERVER_PATH/config.d/
    # Many tests make files in the directory of the tests and in `CLICKHOUSE_TMP` inside it visible to the server,
    # with symbolic links from `user_files` or by passing their paths, so the directory is kept visible.
    if [ -d "$SRC_PATH/../queries" ]; then
        QUERIES_PATH="$(cd "$SRC_PATH/../queries" && pwd -P)"
        cat > $DEST_SERVER_PATH/config.d/filesystem_isolation_queries_path.xml <<EOF
<clickhouse>
    <filesystem_isolation_paths>
        <read_write>$QUERIES_PATH</read_write>
    </filesystem_isolation_paths>
</clickhouse>
EOF
    fi
fi
ln -sf $SRC_PATH/config.d/merge_tree.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/lost_forever_check.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/tcp_with_proxy.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/prometheus.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/top_level_domains_lists.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/top_level_domains_path.xml $DEST_SERVER_PATH/config.d/

ln -sf $SRC_PATH/config.d/transactions_info_log.xml $DEST_SERVER_PATH/config.d/
if [[ "$BUGFIX_VALIDATE_CHECK" -eq 0 && "$PREVIOUS_RELEASE_CONFIG" -eq 0 ]]; then
    ln -sf $SRC_PATH/config.d/columns_cache.xml $DEST_SERVER_PATH/config.d/
fi
ln -sf $SRC_PATH/config.d/transactions.xml $DEST_SERVER_PATH/config.d/
# `enable_silk_runtime` and the `silk` section first exist in 26.9, so an older server rejects
# them as unknown config elements and refuses to start. Gate the drop-in on the installed
# server's version to keep the upgrade check's previous-release server bootable.
if check_clickhouse_version 26.9; then
    ln -sf $SRC_PATH/config.d/silk.xml $DEST_SERVER_PATH/config.d/
fi

ln -sf $SRC_PATH/config.d/encryption.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/zookeeper_log.xml $DEST_SERVER_PATH/config.d/

# Lower all caches size to 128MB
ln -sf $SRC_PATH/config.d/small_caches.xml $DEST_SERVER_PATH/config.d/

# Randomize which logger is used (until sync logger is removed, if that ever happens)
value=$((RANDOM % 2))
echo "Async logging: $value"
sed "s|<async>[01]</async>|<async>$value</async>|" $SRC_PATH/config.d/logger_trace.xml >$DEST_SERVER_PATH/config.d/logger_trace.xml

# Randomize the default compression codec (used for columns without an explicit CODEC)
# across LZ4, ZSTD(1) and ZSTD(3) to exercise all of them across CI runs. It is set through
# the `default_compression_codec` MergeTree setting in the <merge_tree> config section, NOT
# the top-level <compression> codec selector: clickhouse-client/local read <compression> as
# a connection-level boolean (ConnectionParameters), so a codec selector there makes them
# fail with "Cannot convert to boolean" (e.g. the system-table scraping step). It applies to
# .sql and .sh tests alike; a test that needs a specific codec pins it with
# `SETTINGS default_compression_codec = '...'`, which overrides this server default.
default_compression_codec_options=("LZ4" "ZSTD(1)" "ZSTD(3)")
# The codec is baked into a part's mark offsets and statistics.packed bytes, so two servers
# writing into one data directory must be given the same one via --default-compression-codec.
if [ -n "$DEFAULT_COMPRESSION_CODEC" ]; then
    case " ${default_compression_codec_options[*]} " in
        *" $DEFAULT_COMPRESSION_CODEC "*) default_compression_codec="$DEFAULT_COMPRESSION_CODEC" ;;
        *) echo "Unknown default compression codec: $DEFAULT_COMPRESSION_CODEC" ; exit 1 ;;
    esac
else
    default_compression_codec="${default_compression_codec_options[$((RANDOM % ${#default_compression_codec_options[@]}))]}"
fi
echo "Default compression codec: $default_compression_codec"
{
    echo "<clickhouse>"
    echo "    <merge_tree>"
    echo "        <default_compression_codec>${default_compression_codec}</default_compression_codec>"
    echo "    </merge_tree>"
    echo "</clickhouse>"
} > $DEST_SERVER_PATH/config.d/default_compression_codec.xml

# Randomize the per-step overcommit eviction budget so the multi-step retry path
# in `OvercommitFileCachePriority::collectCandidatesForEviction` gets exercised
# across runs. Picked from values spanning single-step and many-step regimes.
#
# The outer retry loop has a fixed `max_tries = 1000` cap, so the smallest step
# must keep `step * max_tries` above the largest expected single-reservation
# deficit. With `max_file_segment_size = 5Mi` in the cache config, that means
# step >= ~5243 bytes; we use 8Ki as a safe lower bound that still forces ~640
# outer iterations per 5 MiB reservation.
overcommit_evict_step_values=(8192 65536 1048576 10485760)
OVERCOMMIT_EVICT_STEP=${overcommit_evict_step_values[$((RANDOM % ${#overcommit_evict_step_values[@]}))]}
echo "Overcommit eviction evict step: $OVERCOMMIT_EVICT_STEP"
export OVERCOMMIT_EVICT_STEP
ln -sf $SRC_PATH/config.d/named_collection.xml $DEST_SERVER_PATH/config.d/
cp $SRC_PATH/config.d/ssl_certs.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/filesystem_cache_log.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/filesystem_read_prefetches_log.yaml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/session_log.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/background_schedule_pool_log.yaml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/system_unfreeze.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/forbidden_headers.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/enable_keeper_map.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/custom_disks_base_path.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/display_name.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/compressed_marks_and_index.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/disable_s3_env_credentials.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/enable_wait_for_shutdown_replicated_tables.xml $DEST_SERVER_PATH/config.d/
cp $SRC_PATH/config.d/storage_conf_backups.xml $DEST_SERVER_PATH/config.d/
cp $SRC_PATH/config.d/backups.xml $DEST_SERVER_PATH/config.d/
cp $SRC_PATH/config.d/filesystem_caches_path.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/query_result_cache_on_disk.xml $DEST_SERVER_PATH/config.d/
# distributed_query.xml sets distributed_query.streaming_exchange_port, which the server rejects on
# platforms without the streaming exchange (only Linux and macOS support it); install it there only.
case "$(uname -s)" in
    Linux|Darwin)
        ln -sf $SRC_PATH/config.d/distributed_query.xml $DEST_SERVER_PATH/config.d/
        ;;
esac

ln -sf $SRC_PATH/config.d/zero_copy_destructive_operations.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/handlers.yaml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/threadpool_writer_pool_size.yaml $DEST_SERVER_PATH/config.d/
install_build_type_configs
ln -sf $SRC_PATH/config.d/memory_profiler.yaml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/rocksdb.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/cache_policy.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/process_query_plan_packet.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/storage_conf_03008.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/storage_conf_05212.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/storage_conf_move_factor_1.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/storage_conf_05104.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/memory_access.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/jemalloc_enable_global_profiler.yaml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/jemalloc_flush_profile.yaml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/wait_remaining_connections.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/kafka.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/keeper_multiread_batch_size.xml $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/config.d/zookeeper_enforce_component_name.yaml $DEST_SERVER_PATH/config.d/

if [ "$FAST_TEST" != "1" ]; then
    ln -sf $SRC_PATH/config.d/abort_on_logical_error.yaml $DEST_SERVER_PATH/config.d/
fi

if [[ -n "$USE_DATABASE_REPLICATED" ]] && [[ "$USE_DATABASE_REPLICATED" -eq 1 ]]; then
    ln -sf $SRC_PATH/config.d/replicated_access_storage.xml $DEST_SERVER_PATH/config.d/
fi

# SSH protocol support (not supported with fasttest or OpenSSL FIPS).
function is_openssl_fips_build()
{
    [ "$(clickhouse local $LOCAL_TMP_OPTION --query "SELECT value FROM system.build_options where name = 'USE_OPENSSL_FIPS' LIMIT 1")" -eq 1 ]
}
if [ "$FAST_TEST" != "1" ] && ! is_openssl_fips_build; then
    ln -sf $SRC_PATH/config.d/ssh.xml $DEST_SERVER_PATH/config.d/
    ln -sf $SRC_PATH/ssh_host_rsa_key $DEST_SERVER_PATH/config.d/
fi

# Not supported with fasttest.
if [ "$FAST_TEST" != "1" ]; then
   ln -sf "$SRC_PATH/config.d/legacy_geobase.xml" "$DEST_SERVER_PATH/config.d/"
fi

ln -sf $SRC_PATH/config.d/named_collections_storage.xml $DEST_SERVER_PATH/config.d/

ln -sf $SRC_PATH/users.d/log_queries.xml $DEST_SERVER_PATH/users.d/
ln -sf $SRC_PATH/users.d/readonly.xml $DEST_SERVER_PATH/users.d/
ln -sf $SRC_PATH/users.d/ci_logs_sender.yaml $DEST_SERVER_PATH/users.d/
ln -sf $SRC_PATH/users.d/access_management.xml $DEST_SERVER_PATH/users.d/
ln -sf $SRC_PATH/users.d/database_atomic_drop_detach_sync.xml $DEST_SERVER_PATH/users.d/
ln -sf $SRC_PATH/users.d/opentelemetry.xml $DEST_SERVER_PATH/users.d/
ln -sf $SRC_PATH/users.d/remote_queries.xml $DEST_SERVER_PATH/users.d/
ln -sf $SRC_PATH/users.d/session_log_test.xml $DEST_SERVER_PATH/users.d/
ln -sf $SRC_PATH/users.d/memory_profiler.xml $DEST_SERVER_PATH/users.d/
ln -sf $SRC_PATH/users.d/no_fsync_metadata.xml $DEST_SERVER_PATH/users.d/
ln -sf $SRC_PATH/users.d/filelog.xml $DEST_SERVER_PATH/users.d/
ln -sf $SRC_PATH/users.d/allow_delta_lake_writes.xml $DEST_SERVER_PATH/users.d/
ln -sf $SRC_PATH/users.d/enable_blobs_check.xml $DEST_SERVER_PATH/users.d/
ln -sf $SRC_PATH/users.d/marks.xml $DEST_SERVER_PATH/users.d/
ln -sf $SRC_PATH/users.d/insert_keeper_retries.xml $DEST_SERVER_PATH/users.d/
ln -sf $SRC_PATH/users.d/prefetch_settings.xml $DEST_SERVER_PATH/users.d/
ln -sf $SRC_PATH/users.d/nonconst_timezone.xml $DEST_SERVER_PATH/users.d/
ln -sf $SRC_PATH/users.d/allow_introspection_functions.yaml $DEST_SERVER_PATH/users.d/
ln -sf $SRC_PATH/users.d/replicated_ddl_entry.xml $DEST_SERVER_PATH/users.d/
# A marker setting for merges and mutations, which take their settings from the background profile.
ln -sf $SRC_PATH/users.d/background_profile.xml $DEST_SERVER_PATH/users.d/
ln -sf $SRC_PATH/users.d/limits.yaml $DEST_SERVER_PATH/users.d/
# The setting appeared in 26.11, and the previous-release server of the upgrade check must stay bootable.
if check_clickhouse_version 26.11; then
    ln -sf $SRC_PATH/users.d/automatic_parallel_replicas_ignore_thresholds.xml $DEST_SERVER_PATH/users.d/
fi
# The `host` and `host_regexp` handler options appeared in 27.1, and the previous-release server
# of the upgrade check must stay bootable.
if check_clickhouse_version 27.1; then
    ln -sf $SRC_PATH/config.d/http_host_handlers.xml $DEST_SERVER_PATH/config.d/
fi
# The `url_prefix` handler option is introduced by this feature and is not present in any
# released version before 26.8, so gate on 26.8 (the first version that can contain it) to
# keep the previous-release server of the upgrade check bootable.
if check_clickhouse_version 26.8; then
    ln -sf $SRC_PATH/config.d/http_url_prefix.xml $DEST_SERVER_PATH/config.d/
    # The path-as-URL features are enabled by default since 26.10. An older server - the
    # previous-release one of the upgrade check - still needs them turned on explicitly,
    # because that release's tests expect the feature to work. On 26.10 and newer the tests
    # must exercise the defaults, so these files are deliberately not installed there.
    if ! check_clickhouse_version 26.10; then
        ln -sf $SRC_PATH/config.d/http_allow_path_requests.xml $DEST_SERVER_PATH/config.d/
        ln -sf $SRC_PATH/users.d/http_paths.xml $DEST_SERVER_PATH/users.d/
    fi
fi
if check_clickhouse_version 26.1; then
    ln -sf $SRC_PATH/users.d/distributed_index_analysis.yaml $DEST_SERVER_PATH/users.d/
fi
# Only the Fast test job, whose runner already gives each test file a 60 second wall-clock
# budget, so a 60 second per-query limit cannot be the first thing to fire on a healthy
# test there. Other jobs that satisfy is_fast_build run the long tests that Fast test skips.
if [ "$FAST_TEST" == "1" ] && is_fast_build; then
    ln -sf $SRC_PATH/users.d/limits_fast.yaml $DEST_SERVER_PATH/users.d/
fi

if [[ -n "$USE_DISTRIBUTED_PLAN" ]] && [[ "$USE_DISTRIBUTED_PLAN" -eq 1 ]]; then
    ln -sf $SRC_PATH/users.d/distributed_plan.xml $DEST_SERVER_PATH/users.d/
fi

if [[ -n "$USE_MAKE_DISTRIBUTED_PLAN" ]] && [[ "$USE_MAKE_DISTRIBUTED_PLAN" -eq 1 ]]; then
    # Merged after `limits.yaml`, whose `max_rows_to_group_by` stops every distributed aggregation.
    ln -sf $SRC_PATH/users.d/make_distributed_plan.xml $DEST_SERVER_PATH/users.d/zz_make_distributed_plan.xml
fi

echo $USE_DISTRIBUTED_CACHE
if [[ -n "$USE_DISTRIBUTED_CACHE" ]] && [[ "$USE_DISTRIBUTED_CACHE" -eq 1 ]]; then
    ln -sf $SRC_PATH/users.d/enable_distributed_cache_for_reads.xml $DEST_SERVER_PATH/users.d/
    ln -sf $SRC_PATH/config.d/enable_distributed_cache_for_tmp_files.xml $DEST_SERVER_PATH/config.d/

fi

if [[ -n "$LLVM_COVERAGE" ]] && [[ "$LLVM_COVERAGE" -eq 1 ]]; then
    # Pin random-by-default fault injection seeds in the default profile so coverage
    # is deterministic without injecting per-query settings (which break readonly tests).
    ln -sf $SRC_PATH/users.d/coverage_fault_injection_seeds.xml $DEST_SERVER_PATH/users.d/
fi

# FIXME DataPartsExchange may hang for http_send_timeout seconds
# when nobody is going to read from the other side of socket (due to "Fetching of part was cancelled"),
# but socket is owned by HTTPSessionPool, so it's not closed.
ln -sf $SRC_PATH/users.d/timeouts.xml $DEST_SERVER_PATH/users.d/
# The setting appeared in 26.12, and the previous-release server of the upgrade check must stay bootable.
if check_clickhouse_version 26.12; then
    ln -sf $SRC_PATH/users.d/distributed_plan_worker_query_lease.xml $DEST_SERVER_PATH/users.d/
fi

ln -sf $SRC_PATH/ints_dictionary.xml $DEST_SERVER_PATH/
ln -sf $SRC_PATH/strings_dictionary.xml $DEST_SERVER_PATH/
ln -sf $SRC_PATH/decimals_dictionary.xml $DEST_SERVER_PATH/
ln -sf $SRC_PATH/executable_dictionary.xml $DEST_SERVER_PATH/
ln -sf $SRC_PATH/executable_pool_dictionary.xml $DEST_SERVER_PATH/
ln -sf $SRC_PATH/test_function.xml $DEST_SERVER_PATH/

ln -sf $SRC_PATH/top_level_domains $DEST_SERVER_PATH/
ln -sf $SRC_PATH/regions_hierarchy.txt $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/regions_names_en.txt $DEST_SERVER_PATH/config.d/
ln -sf $SRC_PATH/regions_names_es.txt $DEST_SERVER_PATH/config.d/


ln -sf $SRC_PATH/server.key $DEST_SERVER_PATH/
ln -sf $SRC_PATH/server.crt $DEST_SERVER_PATH/
ln -sf $SRC_PATH/dhparam.pem $DEST_SERVER_PATH/

ln -sf \
   $SRC_PATH/config.d/query_masking_rules.xml $DEST_SERVER_PATH/config.d/

# Always install zookeeper.xml as the base config
ln -sf $SRC_PATH/config.d/zookeeper.xml $DEST_SERVER_PATH/config.d/

# Additionally install fault injection settings as an override when enabled
if [[ -n "$ZOOKEEPER_FAULT_INJECTION" ]] && [[ "$ZOOKEEPER_FAULT_INJECTION" -eq 1 ]]; then
    ln -sf $SRC_PATH/config.d/zookeeper_fault_injection.xml $DEST_SERVER_PATH/config.d/
else
    rm -f $DEST_SERVER_PATH/config.d/zookeeper_fault_injection.xml ||:
fi

if [[ -n "$THREAD_POOL_FAULT_INJECTION" ]] && [[ "$THREAD_POOL_FAULT_INJECTION" -eq 1 ]]; then
    ln -sf $SRC_PATH/config.d/cannot_allocate_thread_injection.xml $DEST_SERVER_PATH/config.d/
else
    rm -f $DEST_SERVER_PATH/config.d/cannot_allocate_thread_injection.xml ||:
fi

if [[ -n "$CLICKHOUSE_FAILPOINTS_INJECTION" ]] && [[ "$CLICKHOUSE_FAILPOINTS_INJECTION" -eq 1 ]]; then
    ln -sf $SRC_PATH/config.d/fail_points_active.xml $DEST_SERVER_PATH/config.d/
else
    rm -f $DEST_SERVER_PATH/config.d/fail_points_active.xml ||:
fi

# We randomize creating the snapshot on exit for Keeper to test out using older snapshots
value_create_snapshot_on_exit=$((RANDOM % 2))
echo "Replacing create_snapshot_on_exit with $value_create_snapshot_on_exit"

value_latest_logs_cache_size_threshold=$(((RANDOM + 100) * 2048))
echo "Replacing latest_logs_cache_size_threshold with $value_latest_logs_cache_size_threshold"

value_log_readahead_commit_window_bytes=$(((RANDOM + 100) * 2048))
echo "Replacing log_readahead_commit_window_bytes with $value_log_readahead_commit_window_bytes"

value=$((RANDOM % 2))
echo "Replacing digest_enabled_on_commit with $value"

value_nuraft_use_bg_thread_for_snapshot_io=$((RANDOM % 2))
echo "Replacing nuraft_use_bg_thread_for_snapshot_io with $value_nuraft_use_bg_thread_for_snapshot_io"

sed -E "s|<create_snapshot_on_exit>[01]</create_snapshot_on_exit>|<create_snapshot_on_exit>$value_create_snapshot_on_exit</create_snapshot_on_exit>|; \
    s|<latest_logs_cache_size_threshold>[[:digit:]]+</latest_logs_cache_size_threshold>|<latest_logs_cache_size_threshold>$value_latest_logs_cache_size_threshold</latest_logs_cache_size_threshold>|; \
    s|<log_readahead_commit_window_bytes>[[:digit:]]+</log_readahead_commit_window_bytes>|<log_readahead_commit_window_bytes>$value_log_readahead_commit_window_bytes</log_readahead_commit_window_bytes>|; \
    s|<digest_enabled_on_commit>[01]</digest_enabled_on_commit>|<digest_enabled_on_commit>$value</digest_enabled_on_commit>|; \
    s|<nuraft_use_bg_thread_for_snapshot_io>[01]</nuraft_use_bg_thread_for_snapshot_io>|<nuraft_use_bg_thread_for_snapshot_io>$value_nuraft_use_bg_thread_for_snapshot_io</nuraft_use_bg_thread_for_snapshot_io>|" \
    $SRC_PATH/config.d/keeper_port.xml > $DEST_SERVER_PATH/config.d/keeper_port.xml

inject_auth=$((RANDOM % 2))
if [[ $KEEPER_INJECT_AUTH -eq 0 ]]; then
    inject_auth=0
fi

if [[ $inject_auth -eq 1 ]]; then
    echo "Keeper connection will use auth"
    ln -sf $SRC_PATH/config.d/zookeeper_auth.xml $DEST_SERVER_PATH/config.d/
else
    echo "Keeper connection will not use auth"
    rm -f $DEST_SERVER_PATH/config.d/zookeeper_auth.xml ||:
fi

if [[ -n "$USE_POLYMORPHIC_PARTS" ]] && [[ "$USE_POLYMORPHIC_PARTS" -eq 1 ]]; then
    ln -sf $SRC_PATH/config.d/polymorphic_parts.xml $DEST_SERVER_PATH/config.d/
fi
if [[ -n "$USE_DATABASE_ORDINARY" ]] && [[ "$USE_DATABASE_ORDINARY" -eq 1 ]]; then
    ln -sf $SRC_PATH/users.d/database_ordinary.xml $DEST_SERVER_PATH/users.d/
fi

object_key_types_options=("generate-full-key" "generate-template-key")
object_key_type="${object_key_types_options[0]}"

if [[ -n "$RANDOMIZE_OBJECT_KEY_TYPE" ]] && [[ "$RANDOMIZE_OBJECT_KEY_TYPE" -eq 1 ]]; then
    object_key_type="${object_key_types_options[$(($RANDOM % ${#object_key_types_options[@]}))]}"
fi

function setup_storage_policy()
{
    case $object_key_type in
        "generate-full-key")
            ln -sf $SRC_PATH/config.d/s3_storage_policy_by_default.xml $DEST_SERVER_PATH/config.d/
            ;;
        "generate-template-key")
            ln -sf $SRC_PATH/config.d/s3_storage_policy_with_template_object_key.xml $DEST_SERVER_PATH/config.d/s3_storage_policy_by_default.xml
            ;;
    esac
}

if [[ "$USE_S3_STORAGE_FOR_MERGE_TREE" == "1" ]]; then
    setup_storage_policy

    if [[ -n "$USE_ENCRYPTED_STORAGE" ]] && [[ "$USE_ENCRYPTED_STORAGE" -eq 1 ]]; then
        ln -sf $SRC_PATH/config.d/s3_encrypted_storage_policy_for_merge_tree_by_default.xml $DEST_SERVER_PATH/config.d/
    else
        ln -sf $SRC_PATH/config.d/s3_storage_policy_for_merge_tree_by_default.xml $DEST_SERVER_PATH/config.d/
    fi
elif [[ "$USE_AZURE_STORAGE_FOR_MERGE_TREE" == "1" ]]; then
    if [[ -n "$USE_ENCRYPTED_STORAGE" ]] && [[ "$USE_ENCRYPTED_STORAGE" -eq 1 ]]; then
        ln -sf $SRC_PATH/config.d/azure_encrypted_storage_policy_by_default.xml $DEST_SERVER_PATH/config.d/
    else
        ln -sf $SRC_PATH/config.d/azure_storage_policy_by_default.xml $DEST_SERVER_PATH/config.d/
    fi
    ln -sf $SRC_PATH/config.d/azure_storage_connection_limits.xml $DEST_SERVER_PATH/config.d/
fi

if [[ "$EXPORT_S3_STORAGE_POLICIES" == "1" ]]; then
    if [[ "$NO_AZURE" != "1" ]]; then
        ln -sf $SRC_PATH/config.d/azure_storage_conf.xml $DEST_SERVER_PATH/config.d/
    fi

    # Randomize the filesystem cache reserve_granularity to get coverage of the reserve-ahead path.
    reserve_granularity_options=("1Mi" "4Mi" "8Mi")
    reserve_granularity="${reserve_granularity_options[$((RANDOM % ${#reserve_granularity_options[@]}))]}"
    echo "Replacing s3_cache reserve_granularity with $reserve_granularity"
    # Scope the substitution to the <s3_cache> block so it does not touch other caches'
    # reserve_granularity (e.g. dynamically_resize_filesystem_cache intentionally sets it to 0).
    reserve_granularity_sed="/<s3_cache>/,/<\/s3_cache>/s|<reserve_granularity>[^<]*</reserve_granularity>|<reserve_granularity>$reserve_granularity</reserve_granularity>|"

    if check_clickhouse_version 25.5; then
      ln -sf $SRC_PATH/config.d/storage_conf_02944.xml $DEST_SERVER_PATH/config.d/
    else
      sed "s|<allow_dynamic_cache_resize>1</allow_dynamic_cache_resize>||" $SRC_PATH/config.d/storage_conf_02944.xml >$DEST_SERVER_PATH/config.d/storage_conf_02944.xml
    fi
    # storage_conf.xml may carry settings unknown to the previous-release server: strip them by version.
    # allow_dynamic_cache_resize was added in 25.5; keep_free_space_eviction_threads and
    # reserve_granularity in 26.7. `use_real_disk_size` is introduced by this feature and is not
    # present in any released version yet: 26.8 was released without it, so gate on 26.9 (the first
    # version that can contain it) to keep the previous-release server of the upgrade check bootable.
    # This gate must always be bumped to master's current `VERSION_MINOR` while the feature is
    # unmerged: the upgrade check boots the previous release, which never has the setting.
    # --remove-destination: an earlier install may have left this path as a symlink to the
    # source; without it cp would follow the link and fail with "same file" under set -e.
    cp --remove-destination $SRC_PATH/config.d/storage_conf.xml $DEST_SERVER_PATH/config.d/storage_conf.xml
    check_clickhouse_version 25.5 || sed -i "s|<allow_dynamic_cache_resize>1</allow_dynamic_cache_resize>||" $DEST_SERVER_PATH/config.d/storage_conf.xml
    check_clickhouse_version 26.10 || sed -i "s|<use_real_disk_size>1</use_real_disk_size>||" $DEST_SERVER_PATH/config.d/storage_conf.xml
    check_clickhouse_version 26.7 || sed -i "s|<keep_free_space_eviction_threads>4</keep_free_space_eviction_threads>||" $DEST_SERVER_PATH/config.d/storage_conf.xml
    # reserve_granularity was added in 26.7: apply the randomized s3_cache value for new-enough
    # servers, strip it entirely (unknown setting) for older ones in the upgrade/bugfix checks.
    if check_clickhouse_version 26.7; then
        sed -i "$reserve_granularity_sed" $DEST_SERVER_PATH/config.d/storage_conf.xml
    else
        sed -i "s|<reserve_granularity>[^<]*</reserve_granularity>||g" $DEST_SERVER_PATH/config.d/storage_conf.xml
    fi

    # Apply `overcommit_eviction_evict_step` randomization only under
    # distributed cache — that is where the overcommit multi-step retry path
    # actually gets exercised in CI. `sed >tmp && mv` reads through the dest
    # (symlink or file) and atomically replaces it without touching the source.
    if [[ -n "$USE_DISTRIBUTED_CACHE" ]] && [[ "$USE_DISTRIBUTED_CACHE" -eq 1 ]]; then
        sed "s|<overcommit_eviction_evict_step>[0-9]*</overcommit_eviction_evict_step>|<overcommit_eviction_evict_step>$OVERCOMMIT_EVICT_STEP</overcommit_eviction_evict_step>|" \
            $DEST_SERVER_PATH/config.d/storage_conf.xml >$DEST_SERVER_PATH/config.d/storage_conf.xml.tmp
        mv $DEST_SERVER_PATH/config.d/storage_conf.xml.tmp $DEST_SERVER_PATH/config.d/storage_conf.xml
    fi
    ln -sf $SRC_PATH/config.d/storage_conf_02963.xml $DEST_SERVER_PATH/config.d/
    ln -sf $SRC_PATH/config.d/storage_conf_02961.xml $DEST_SERVER_PATH/config.d/
    ln -sf $SRC_PATH/config.d/storage_conf_03517.xml $DEST_SERVER_PATH/config.d/
    ln -sf $SRC_PATH/config.d/storage_conf_03755.xml $DEST_SERVER_PATH/config.d/
    ln -sf $SRC_PATH/config.d/storage_conf_04070.xml $DEST_SERVER_PATH/config.d/
    ln -sf $SRC_PATH/config.d/s3_settings_override.xml $DEST_SERVER_PATH/config.d/
    ln -sf $SRC_PATH/users.d/s3_cache.xml $DEST_SERVER_PATH/users.d/
    ln -sf $SRC_PATH/users.d/s3_cache_new.xml $DEST_SERVER_PATH/users.d/
fi

ln -sf $SRC_PATH/config.d/storage_conf_local.xml $DEST_SERVER_PATH/config.d/

if [[ "$USE_PARALLEL_REPLICAS" == "1" ]]; then
    ln -sf $SRC_PATH/users.d/enable_parallel_replicas.xml $DEST_SERVER_PATH/users.d/
    ln -sf $SRC_PATH/config.d/enable_parallel_replicas.xml $DEST_SERVER_PATH/config.d/
fi

# `users.d` is kept between installations into the same directory, so remove the profile of the other implementation:
# loaded after this one in filename order, it would override `parallel_replicas_plan_based`.
if [[ "$USE_PARALLEL_REPLICAS_PLAN_BASED" == "1" ]]; then
    rm -f $DEST_SERVER_PATH/users.d/parallel_replicas_query_based.xml
    ln -sf $SRC_PATH/users.d/enable_parallel_replicas_plan_based.xml $DEST_SERVER_PATH/users.d/
elif [[ "$USE_PARALLEL_REPLICAS" == "1" ]]; then
    # The query-based parallel replicas job covers query-based parallel replicas and applies its blacklist, also when
    # plan-based parallel replicas is the default. The automatic parallel replicas job runs with the default one.
    rm -f $DEST_SERVER_PATH/users.d/enable_parallel_replicas_plan_based.xml
    ln -sf $SRC_PATH/users.d/parallel_replicas_query_based.xml $DEST_SERVER_PATH/users.d/
else
    rm -f $DEST_SERVER_PATH/users.d/parallel_replicas_query_based.xml
fi

# The `parallel_replicas` cluster this profile points at is defined in config.d/clusters.xml,
# which is always installed, so no extra cluster config is linked here.
if [[ "$USE_AUTOMATIC_PARALLEL_REPLICAS" == "1" ]]; then
    ln -sf $SRC_PATH/users.d/enable_automatic_parallel_replicas.xml $DEST_SERVER_PATH/users.d/
fi

if [[ "$USE_ASYNC_INSERT" == "1" ]]; then
    ln -sf $SRC_PATH/users.d/enable_async_inserts.xml $DEST_SERVER_PATH/users.d/
else
    ln -sf $SRC_PATH/users.d/disable_async_inserts.xml $DEST_SERVER_PATH/users.d/
fi

if [[ "$USE_DATABASE_REPLICATED" == "1" ]]; then
    ln -sf $SRC_PATH/users.d/database_replicated.xml $DEST_SERVER_PATH/users.d/
    ln -sf $SRC_PATH/config.d/database_replicated.xml $DEST_SERVER_PATH/config.d/
    rm $DEST_SERVER_PATH/config.d/zookeeper.xml
    rm $DEST_SERVER_PATH/config.d/keeper_port.xml
    rm $DEST_SERVER_PATH/config.d/keeper_max_request_size.xml

    # There is a bug in config reloading, so we cannot override macros using --macros.replica r2
    # And we have to copy configs...
    ch_server_1_path=$DEST_SERVER_PATH/../clickhouse-server1
    ch_server_2_path=$DEST_SERVER_PATH/../clickhouse-server2
    mkdir -p $ch_server_1_path
    mkdir -p $ch_server_2_path
    # The configs are copied into and edited in these sibling directories; check them only now, when they exist,
    # so that `..` is resolved the same way as by the commands below.
    refuse_if_dest_aliases_source "$ch_server_1_path" "$ch_server_1_path/config.d" "$ch_server_1_path/users.d" \
        "$ch_server_2_path" "$ch_server_2_path/config.d" "$ch_server_2_path/users.d"
    cp -r $DEST_SERVER_PATH/* $ch_server_1_path
    cp -r $DEST_SERVER_PATH/* $ch_server_2_path

    rm $ch_server_1_path/config.d/macros.xml $ch_server_2_path/config.d/macros.xml
    cat $DEST_SERVER_PATH/config.d/macros.xml | sed "s|<replica>r1</replica>|<replica>r2</replica>|" > $ch_server_1_path/config.d/macros.xml
    cat $DEST_SERVER_PATH/config.d/macros.xml | sed "s|<shard>s1</shard>|<shard>s2</shard>|" > $ch_server_2_path/config.d/macros.xml

    rm $ch_server_1_path/config.d/transactions.xml
    rm $ch_server_2_path/config.d/transactions.xml
    cat $DEST_SERVER_PATH/config.d/transactions.xml | sed "s|/test/clickhouse/txn|/test/clickhouse/txn1|" > $ch_server_1_path/config.d/transactions.xml
    cat $DEST_SERVER_PATH/config.d/transactions.xml | sed "s|/test/clickhouse/txn|/test/clickhouse/txn2|" > $ch_server_2_path/config.d/transactions.xml

    sed -i "s|<filesystem_caches_path>/var/lib/clickhouse/filesystem_caches/</filesystem_caches_path>|<filesystem_caches_path>/var/lib/clickhouse/filesystem_caches_1/</filesystem_caches_path>|" $ch_server_1_path/config.d/filesystem_caches_path.xml
    sed -i "s|<filesystem_caches_path>/var/lib/clickhouse/filesystem_caches/</filesystem_caches_path>|<filesystem_caches_path>/var/lib/clickhouse/filesystem_caches_2/</filesystem_caches_path>|" $ch_server_2_path/config.d/filesystem_caches_path.xml
    sed -i "s|<custom_cached_disks_base_directory replace=\"replace\">/var/lib/clickhouse/filesystem_caches/</custom_cached_disks_base_directory>|<custom_cached_disks_base_directory replace=\"replace\">/var/lib/clickhouse/filesystem_caches_1/</custom_cached_disks_base_directory>|" $ch_server_1_path/config.d/filesystem_caches_path.xml
    sed -i "s|<custom_cached_disks_base_directory replace=\"replace\">/var/lib/clickhouse/filesystem_caches/</custom_cached_disks_base_directory>|<custom_cached_disks_base_directory replace=\"replace\">/var/lib/clickhouse/filesystem_caches_2/</custom_cached_disks_base_directory>|" $ch_server_2_path/config.d/filesystem_caches_path.xml

    # Remove SSH config from replicas to avoid port conflicts on tcp_ssh_port.
    rm -f $ch_server_1_path/config.d/ssh.xml $ch_server_1_path/config.d/ssh_host_rsa_key
    rm -f $ch_server_2_path/config.d/ssh.xml $ch_server_2_path/config.d/ssh_host_rsa_key
    # Same for the Arrow Flight port.
    rm -f $ch_server_1_path/config.d/arrowflight.xml $ch_server_2_path/config.d/arrowflight.xml
    # Same for the gRPC port: gRPC binds it with SO_REUSEPORT, so all servers would share it and a connection would reach any of them.
    rm -f $ch_server_1_path/config.d/grpc_protocol.xml $ch_server_2_path/config.d/grpc_protocol.xml
fi

ln -sf $SRC_PATH/config.d/wasm_udf.xml $DEST_SERVER_PATH/config.d/

if [[ "$BUGFIX_VALIDATE_CHECK" -eq 1 || "$PREVIOUS_RELEASE_CONFIG" -eq 1 ]]; then
    function remove_keeper_config()
    {
        sed -i "/<$1>$2<\/$1>/d" $DEST_SERVER_PATH/config.d/keeper_port.xml
    }

    remove_keeper_config "nuraft_use_bg_thread_for_snapshot_io" "[[:digit:]]\+"
    remove_keeper_config "log_readahead_commit_window_bytes" "[[:digit:]]\+"
    remove_keeper_config "changelog_prefill_next_file" "[01]"
    remove_keeper_config "write_log_entry_version" "[[:digit:]]\+"
    # The `increment` feature flag appeared in 27.1, and an older server does not start with a feature flag that it does not know.
    remove_keeper_config "increment" "[01]"
fi

if [[ $REMOTE_DATABASE_DISK -eq 1 ]]; then
    ln -sf $SRC_PATH/config.d/remote_database_disk.xml $DEST_SERVER_PATH/config.d/
    echo "Installed remote_database_disk.xml config"
fi

ln -sf $SRC_PATH/client_config.xml $DEST_CLIENT_PATH/config.xml
