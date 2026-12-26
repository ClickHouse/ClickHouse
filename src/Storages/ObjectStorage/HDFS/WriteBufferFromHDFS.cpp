#include "config.h"

#if USE_HDFS

#include <Storages/ObjectStorage/HDFS/WriteBufferFromHDFS.h>
#include <Common/Scheduler/ResourceGuard.h>
#include <Common/Stopwatch.h>
#include <Common/Throttler.h>
#include <Common/logger_useful.h>
#include <Interpreters/BlobStorageLog.h>


namespace DB
{

namespace ErrorCodes
{
extern const int CANNOT_OPEN_FILE;
}

struct WriteBufferFromHDFS::WriteBufferFromHDFSImpl
{
    HDFS::ClientPtr client;
    std::string hdfs_uri;
    std::string hdfs_file_path;
    std::unique_ptr<HDFS::OutputStream> stream;
    WriteSettings write_settings;
    bool created_file;

    WriteBufferFromHDFSImpl(
            HDFS::ClientPtr client_,
            const std::string & hdfs_uri_,
            const std::string & hdfs_file_path_,
            int replication_,
            const WriteSettings & write_settings_,
            bool append)
        : client(std::move(client_))
        , hdfs_uri(hdfs_uri_)
        , hdfs_file_path(hdfs_file_path_)
        , write_settings(write_settings_)
        , created_file(!append)
    {
        try
        {
            stream = append
                ? client->append(hdfs_file_path)
                : client->create(hdfs_file_path, /* overwrite= */ true, static_cast<UInt32>(std::max(replication_, 0)));
        }
        catch (const Exception & e)
        {
            throw Exception(ErrorCodes::CANNOT_OPEN_FILE, "Unable to open HDFS file: {} ({}) error: {}", hdfs_file_path, hdfs_uri, e.message());
        }
    }

    void removeFileOnCancel() noexcept
    {
        /// The same as before with libhdfs3: the file is closed, so the namenode does not wait for the lease to expire.
        try
        {
            if (stream)
                stream->close();
        }
        catch (...)
        {
            tryLogCurrentException(getLogger("WriteBufferFromHDFS"), fmt::format("Cannot close the file of a canceled write: {} ({})", hdfs_file_path, hdfs_uri));
        }
        stream.reset();

        /// Unlike blob storages, which create the object only at finalize, HDFS creates
        /// the file already at open, so a canceled write has to remove it explicitly.
        /// Appends do not create the file, and removing it would lose the previous content.
        if (!created_file)
            return;

        try
        {
            client->remove(hdfs_file_path, /* recursive= */ false);
        }
        catch (...)
        {
            tryLogCurrentException(getLogger("WriteBufferFromHDFS"), fmt::format("Cannot remove the file of a canceled write: {} ({})", hdfs_file_path, hdfs_uri));
        }
    }

    void write(const char * start, size_t size) const
    {
        ResourceGuard rlock(ResourceGuard::Metrics::getIOWrite(), write_settings.io_scheduling.write_resource_link, size);
        stream->write(start, size);
        rlock.unlock(size);

        if (write_settings.remote_throttler)
            write_settings.remote_throttler->throttle(size);
    }

    void sync() const
    {
        stream->sync();
    }

    void close() const
    {
        stream->close();
    }
};

WriteBufferFromHDFS::WriteBufferFromHDFS(
        HDFS::ClientPtr client_,
        const std::string & hdfs_uri_,
        const std::string & hdfs_file_path_,
        int replication_,
        const WriteSettings & write_settings_,
        size_t buf_size_,
        bool append,
        BlobStorageLogWriterPtr blob_log_)
    : WriteBufferFromFileBase(
        adaptiveBufferInitialSize(write_settings_.use_adaptive_write_buffer, write_settings_.adaptive_write_buffer_initial_size, buf_size_),
        nullptr,
        0)
    , impl(std::make_unique<WriteBufferFromHDFSImpl>(std::move(client_), hdfs_uri_, hdfs_file_path_, replication_, write_settings_, append))
    , hdfs_uri(hdfs_uri_)
    , filename(hdfs_file_path_)
    , blob_log(std::move(blob_log_))
{
    /// Honor the adaptive buffer sizing like a local file writer does: a merge writes one such buffer per
    /// column stream of a wide part and reserves memory for them up front at the adaptive initial size.
    enableAdaptiveBufferGrowth(write_settings_.use_adaptive_write_buffer, buf_size_);
}


void WriteBufferFromHDFS::nextImpl()
{
    if (!offset())
        return;

    Stopwatch stopwatch;

    impl->write(working_buffer.begin(), offset());
    total_bytes_written += offset();
    total_time_microseconds += stopwatch.elapsedMicroseconds();

    growAdaptiveBufferAfterFlush();
}


void WriteBufferFromHDFS::sync()
{
    Stopwatch stopwatch;
    impl->sync();
    total_time_microseconds += stopwatch.elapsedMicroseconds();
}

void WriteBufferFromHDFS::finalizeImpl()
{
    use_adaptive_buffer_size = false;
    WriteBufferFromFileBase::finalizeImpl();

    Stopwatch stopwatch;
    impl->close();
    total_time_microseconds += stopwatch.elapsedMicroseconds();

    if (blob_log)
    {
        blob_log->addEvent(
            BlobStorageLogElement::EventType::Upload,
            /* bucket */ hdfs_uri,
            /* remote_path */ filename,
            /* local_path */ {},
            /* data_size */ total_bytes_written,
            /* elapsed_microseconds */ total_time_microseconds,
            /* error_code */ 0,
            /* error_message */ {});
    }
}

void WriteBufferFromHDFS::cancelImpl() noexcept
{
    WriteBufferFromFileBase::cancelImpl();
    impl->removeFileOnCancel();
}

WriteBufferFromHDFS::~WriteBufferFromHDFS()
{
    try
    {
        if (!canceled)
            finalize();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

}
#endif
