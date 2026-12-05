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

    /// `hdfsWrite` and `hdfsFlush` may keep incomplete chunks and packets buffered in the client, and the data becomes
    /// complete only when the file is closed. So the file is closed at finalize, with the error propagated,
    /// and not at destruction, where the error would be lost and the data would not be complete yet for a reader.
    void close()
    {
        if (fout == nullptr)
            return;

        /// Not through `wrapErr`: the handle is freed by `hdfsCloseFile` even if it fails, so it cannot be retried.
        int result = hdfsCloseFile(fs.get(), fout);
        fout = nullptr;
        if (result != 0)
            throw Exception(ErrorCodes::NETWORK_ERROR, "Fail to close HDFS file: {}, hdfs_uri: {}, {}",
                hdfs_file_path, hdfs_uri, std::string(hdfsGetLastError()));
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
    : WriteBufferFromFileBase(buf_size_, nullptr, 0)
    , impl(std::make_unique<WriteBufferFromHDFSImpl>(std::move(client_), hdfs_uri_, hdfs_file_path_, replication_, write_settings_, append))
    , hdfs_uri(hdfs_uri_)
    , filename(hdfs_file_path_)
    , blob_log(std::move(blob_log_))
{
}


void WriteBufferFromHDFS::nextImpl()
{
    if (!offset())
        return;

    Stopwatch stopwatch;

    impl->write(working_buffer.begin(), offset());
    total_bytes_written += offset();
    total_time_microseconds += stopwatch.elapsedMicroseconds();
}


void WriteBufferFromHDFS::sync()
{
    Stopwatch stopwatch;
    impl->sync();
    total_time_microseconds += stopwatch.elapsedMicroseconds();
}

void WriteBufferFromHDFS::finalizeImpl()
{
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
