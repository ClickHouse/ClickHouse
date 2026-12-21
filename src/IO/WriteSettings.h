#pragma once

#include <Common/IThrottler.h>
#include <Common/Scheduler/ResourceLink.h>
#include <Core/Types.h>
#if ENABLE_DISTRIBUTED_CACHE
#include <IO/DistributedCacheSettings.h>
#endif

namespace DB
{

/// Settings to be passed to IDisk::writeFile()
struct WriteSettings
{
    /// Bandwidth throttler to use during writing
    ThrottlerPtr remote_throttler;
    ThrottlerPtr local_throttler;

    IOSchedulingSettings io_scheduling;

    /// Filesystem cache settings
    bool enable_filesystem_cache_on_write_operations = false;
    bool enable_filesystem_cache_log = false;
    bool throw_on_error_from_cache = false;
    size_t filesystem_cache_reserve_space_wait_lock_timeout_milliseconds = 1000;

    bool s3_allow_parallel_part_upload = true;
    bool azure_allow_parallel_part_upload = true;

    bool use_adaptive_write_buffer = false;
    size_t adaptive_write_buffer_initial_size = 16 * 1024;
    /// Whether a `MergeTree` writer may also activate adaptive write buffers by the share of the server memory limit
    /// (`max_memory_ratio_to_activate_adaptive_write_buffer`). Turned off for merges and mutations of replicated tables.
    bool allow_adaptive_write_buffer_by_memory_ratio = true;

    bool write_through_distributed_cache = false;
#if ENABLE_DISTRIBUTED_CACHE
    DistributedCacheSettings distributed_cache_settings;
#endif

    bool is_initial_access_check = false;

    /// A requested compare-and-swap. Honoured only by S3-like object storages; a storage that cannot
    /// express the condition must refuse the write, never perform it unconditionally, unless
    /// `object_storage_write_if_none_match_best_effort` is set.
    std::string object_storage_write_if_none_match;
    std::string object_storage_write_if_match;
    /// `object_storage_write_if_none_match` may be dropped where the storage cannot express it (a multipart upload to GCS).
    bool object_storage_write_if_none_match_best_effort = false;

    /// The write is sent to the storage at most once: nothing on the way (the client library, the write buffer)
    /// sends the request again after a failure, so every failure gets to the caller, also one after which the
    /// storage still applies the request. It is for a conditional write whose condition can hold again later (it
    /// names an object that another writer may put back, or the absence of the object): a copy of such a request
    /// that is still in flight would be applied once more then, and the object of this write would come back over
    /// a newer one. The caller makes another attempt with other content instead. A storage that cannot guarantee
    /// it must refuse the write.
    bool object_storage_write_single_request = false;

    /// A reader must never see a partially written object: it has to see either the previous version or the new one.
    /// Object storages like S3 and Azure always publish an object at once; a local object storage writes to a
    /// temporary file and renames it over the target.
    bool object_storage_write_atomically = false;

    /// Store a file of at most this many bytes inline in its metadata instead of uploading a blob.
    /// 0 disables. Honored only by metadata storages that support inline data.
    size_t inline_file_max_bytes = 0;

    bool operator==(const WriteSettings & other) const = default;
};

WriteSettings getWriteSettings();

WriteSettings getWriteSettingsForMetadata();
}
