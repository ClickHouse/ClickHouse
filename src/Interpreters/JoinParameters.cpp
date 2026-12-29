#include <Interpreters/JoinParameters.h>

namespace CurrentMetrics
{
    extern const Metric TemporaryFilesForJoin;
}

namespace ProfileEvents
{
    extern const Event ExternalJoinCompressedBytes;
    extern const Event ExternalJoinUncompressedBytes;
    extern const Event ExternalJoinWritePart;
}

namespace DB
{

SizeLimits JoinParameters::getSizeLimits() const
{
    return {settings.max_rows_in_join, settings.max_bytes_in_join, settings.join_overflow_mode};
}

TemporaryDataOnDiskScopePtr JoinParameters::getTempDataOnDisk() const
{
    if (!tmp_data)
        return nullptr;
    return tmp_data->childScope({
        .current_metric = CurrentMetrics::TemporaryFilesForJoin,
        .bytes_compressed = ProfileEvents::ExternalJoinCompressedBytes,
        .bytes_uncompressed = ProfileEvents::ExternalJoinUncompressedBytes,
        .num_files = ProfileEvents::ExternalJoinWritePart,
        .spilled_to_disk_operator = "join"}, settings.temporary_files_buffer_size, settings.temporary_files_codec);
}

}
