#include <IO/Archives/ArchiveUtils.h>
#include <IO/Archives/LibArchiveReader.h>
#include <IO/ReadBufferFromFileBase.h>
#include <Common/quoteString.h>
#include <Common/scope_guard_safe.h>


namespace DB
{

#if USE_LIBARCHIVE

namespace ErrorCodes
{
extern const int CANNOT_UNPACK_ARCHIVE;
extern const int LOGICAL_ERROR;
extern const int NOT_IMPLEMENTED;
extern const int CANNOT_READ_ALL_DATA;
extern const int UNSUPPORTED_METHOD;
}

namespace
{

/// `archive_error_string` returns nullptr if libarchive failed without setting a message.
const char * getArchiveErrorMessage(struct archive * archive)
{
    const char * message = archive_error_string(archive);
    return message ? message : "unknown error";
}

/// `archive_entry_pathname` returns nullptr for an entry without a name, e.g. in a 7z archive without file names.
const char * getEntryPathname(struct archive_entry * entry)
{
    const char * pathname = archive_entry_pathname(entry);
    return pathname ? pathname : "";
}

}

/// C++ exceptions must not propagate through the libarchive C library (undefined behavior).
/// The callback catches exceptions and stores them for later re-throwing in C++ code.
class LibArchiveReader::StreamInfo
{
public:
    /// `buf` is intentionally left uninitialized — it is filled by `read` before use.
    explicit StreamInfo(std::unique_ptr<SeekableReadBuffer> read_buffer_, size_t archive_size_ = 0) // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
        : read_buffer(std::move(read_buffer_)), archive_size(archive_size_) { }

    static ssize_t read(struct archive *, void * client_data, const void ** buff)
    {
        auto * read_stream = reinterpret_cast<StreamInfo *>(client_data);
        try
        {
            *buff = reinterpret_cast<void *>(read_stream->buf);
            return read_stream->read_buffer->read(read_stream->buf, DBMS_DEFAULT_BUFFER_SIZE);
        }
        catch (...)
        {
            if (!read_stream->stored_exception)
                read_stream->stored_exception = std::current_exception();
            return -1;
        }
    }

    static la_int64_t seek(struct archive *, void * client_data, la_int64_t offset, int whence)
    {
        auto * read_stream = reinterpret_cast<StreamInfo *>(client_data);
        try
        {
            if (whence == SEEK_END)
            {
                /// Convert SEEK_END to SEEK_SET because not all SeekableReadBuffer
                /// implementations support SEEK_END (e.g. ReadBufferFromMemory).
                /// When archive_size is known, compute the absolute position;
                /// otherwise fall back to the buffer's native SEEK_END support.
                if (read_stream->archive_size > 0)
                    return read_stream->read_buffer->seek(static_cast<la_int64_t>(read_stream->archive_size) + offset, SEEK_SET);
                return read_stream->read_buffer->seek(offset, SEEK_END);
            }
            return read_stream->read_buffer->seek(offset, whence);
        }
        catch (...)
        {
            if (!read_stream->stored_exception)
                read_stream->stored_exception = std::current_exception();
            return ARCHIVE_FATAL;
        }
    }

    void rethrowIfNeeded()
    {
        if (stored_exception)
        {
            auto ex = stored_exception;
            stored_exception = nullptr;
            std::rethrow_exception(ex);
        }
    }

    std::unique_ptr<SeekableReadBuffer> read_buffer;
    size_t archive_size;
    char buf[DBMS_DEFAULT_BUFFER_SIZE]; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - filled by `read` before use
    std::exception_ptr stored_exception;
};

class LibArchiveReader::Handle
{
public:
    explicit Handle(std::string path_to_archive_, bool lock_on_reading_)
        : path_to_archive(std::move(path_to_archive_)), lock_on_reading(lock_on_reading_)
    {
        current_archive = openWithPath(path_to_archive);
    }

    explicit Handle(std::string path_to_archive_, bool lock_on_reading_, const ReadArchiveFunction & archive_read_function_, size_t archive_size_)
        : path_to_archive(std::move(path_to_archive_)), archive_read_function(archive_read_function_), archive_size(archive_size_), lock_on_reading(lock_on_reading_)
    {
        read_stream = std::make_unique<StreamInfo>(archive_read_function(), archive_size);
        current_archive = openWithReader(read_stream.get());
    }

    Handle(const Handle &) = delete;
    Handle(Handle && other) noexcept
        : read_stream(std::move(other.read_stream))
        , current_archive(other.current_archive)
        , current_entry(other.current_entry)
        , archive_read_function(std::move(other.archive_read_function))
        , archive_size(other.archive_size)
        , lock_on_reading(other.lock_on_reading)

    {
        other.current_archive = nullptr;
        other.current_entry = nullptr;
    }

    ~Handle() { close(current_archive); }

    bool locateFile(const std::string & filename)
    {
        return locateFile([&](const std::string & file) { return file == filename; });
    }

    bool locateFile(NameFilter filter)
    {
        resetFileInfo();
        int err = ARCHIVE_OK;
        while (true)
        {
            err = readNextHeader(current_archive, &current_entry);

            if (err == ARCHIVE_RETRY)
                continue;

            if (err != ARCHIVE_OK)
                break;

            if (filter(getEntryPathname(current_entry)))
            {
                valid = true;
                return true;
            }
        }

        checkError(err, current_archive);
        valid = false;
        return false;
    }

    bool nextFile()
    {
        resetFileInfo();
        int err = ARCHIVE_OK;
        do
        {
            err = readNextHeader(current_archive, &current_entry);
        } while (err == ARCHIVE_RETRY);

        checkError(err, current_archive);
        valid = err == ARCHIVE_OK;
        return valid;
    }

    Strings getAllFiles(NameFilter filter)
    {
        std::unique_ptr<LibArchiveReader::StreamInfo> rs
            = archive_read_function ? std::make_unique<StreamInfo>(archive_read_function(), archive_size) : nullptr;
        auto * archive = rs ? openWithReader(rs.get()) : openWithPath(path_to_archive);

        SCOPE_EXIT(close(archive););

        Entry entry = nullptr;

        Strings files;
        int error = readNextHeader(archive, &entry, rs.get());
        while (error == ARCHIVE_OK || error == ARCHIVE_RETRY)
        {
            chassert(entry != nullptr);
            std::string name = getEntryPathname(entry);
            if (!filter || filter(name))
                files.push_back(std::move(name));

            error = readNextHeader(archive, &entry, rs.get());
        }

        checkError(error, archive);
        return files;
    }

    const String & getFileName() const
    {
        chassert(current_entry);
        if (!valid)
            throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "No current file");
        if (!file_name)
            file_name.emplace(getEntryPathname(current_entry));

        return *file_name;
    }

    const FileInfo & getFileInfo() const
    {
        chassert(current_entry);
        if (!valid)
            throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "No current file");
        if (!file_info)
        {
            file_info.emplace();
            file_info->uncompressed_size = archive_entry_size(current_entry);
            file_info->compressed_size = archive_entry_size(current_entry);
            file_info->last_modified = archive_entry_mtime(current_entry);
            file_info->is_encrypted = false;
        }

        return *file_info;
    }

    la_ssize_t readData(void * buf, size_t len)
    {
        auto result = archive_read_data(current_archive, buf, len);
        rethrowStreamException();
        return result;
    }

    const char * getArchiveError() { return getArchiveErrorMessage(current_archive); }

    /// Re-throws a stored exception from the stream's C callback, if any.
    void rethrowStreamException()
    {
        if (read_stream)
            read_stream->rethrowIfNeeded();
    }

private:
    using Archive = struct archive *;
    using Entry = struct archive_entry *;

    static void checkError(int error, Archive archive)
    {
        if (error == ARCHIVE_FATAL)
            throw Exception(
                ErrorCodes::CANNOT_UNPACK_ARCHIVE,
                "Failed to read archive while fetching all files: {}",
                getArchiveErrorMessage(archive));
    }

    void resetFileInfo()
    {
        file_name.reset();
        file_info.reset();
    }

    Archive openWithReader(StreamInfo * read_stream_)
    {
        auto * archive = archive_read_new();
        if (!archive)
            throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "Couldn't create archive reader");
        try
        {
            // Support for bzip2, gzip, lzip, xz, zstd and lz4
            archive_read_support_filter_bzip2(archive);
            archive_read_support_filter_gzip(archive);
            archive_read_support_filter_xz(archive);
            archive_read_support_filter_lz4(archive);
            archive_read_support_filter_zstd(archive);
            archive_read_support_filter_lzma(archive);
            // Support tar and 7zip. Zip archives are read by `ZipArchiveReader`, and the zip format of libarchive is not linked.
            archive_read_support_format_tar(archive);
            archive_read_support_format_7zip(archive);

            archive_read_set_seek_callback(archive, StreamInfo::seek);
            if (archive_read_open(archive, read_stream_, nullptr, StreamInfo::read, nullptr) != ARCHIVE_OK)
            {
                read_stream_->rethrowIfNeeded();
                throw Exception(
                    ErrorCodes::CANNOT_UNPACK_ARCHIVE,
                    "Couldn't open archive {}: {}",
                    quoteString(path_to_archive),
                    getArchiveErrorMessage(archive));
            }
        }
        catch (...)
        {
            close(archive);
            throw;
        }

        return archive;
    }

    Archive openWithPath(const String & path_to_archive_)
    {
        auto * archive = archive_read_new();
        if (!archive)
            throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "Couldn't create archive reader");
        try
        {
            // Support for bzip2, gzip, lzip, xz, zstd and lz4
            archive_read_support_filter_bzip2(archive);
            archive_read_support_filter_gzip(archive);
            archive_read_support_filter_xz(archive);
            archive_read_support_filter_lz4(archive);
            archive_read_support_filter_zstd(archive);
            archive_read_support_filter_lzma(archive);
            // Support tar and 7zip. Zip archives are read by `ZipArchiveReader`, and the zip format of libarchive is not linked.
            archive_read_support_format_tar(archive);
            archive_read_support_format_7zip(archive);
            if (archive_read_open_filename(archive, path_to_archive_.c_str(), 10240) != ARCHIVE_OK)
                throw Exception(
                    ErrorCodes::CANNOT_UNPACK_ARCHIVE,
                    "Couldn't open archive {}: {}",
                    quoteString(path_to_archive),
                    getArchiveErrorMessage(archive));
        }
        catch (...)
        {
            close(archive);
            throw;
        }

        return archive;
    }

    static void close(Archive archive)
    {
        if (archive)
        {
            archive_read_close(archive);
            archive_read_free(archive);
        }
    }

    int readNextHeader(struct archive * archive, struct archive_entry ** entry, StreamInfo * stream_to_check = nullptr)
    {
        std::unique_lock lock(Handle::read_lock, std::defer_lock);
        if (lock_on_reading)
            lock.lock();

        int result = archive_read_next_header(archive, entry);
        if (stream_to_check)
            stream_to_check->rethrowIfNeeded();
        else
            rethrowStreamException();
        return result;
    }

    String path_to_archive;
    std::unique_ptr<StreamInfo> read_stream;
    Archive current_archive;
    Entry current_entry = nullptr;
    bool valid = true;
    IArchiveReader::ReadArchiveFunction archive_read_function;
    size_t archive_size = 0;

    /// for some archive types when we are reading headers static variables are used
    /// which are not thread-safe
    const bool lock_on_reading;
    static inline std::mutex read_lock;

    mutable std::optional<String> file_name;
    mutable std::optional<FileInfo> file_info;
};

class LibArchiveReader::FileEnumeratorImpl : public FileEnumerator
{
public:
    explicit FileEnumeratorImpl(Handle handle_) : handle(std::move(handle_)) { }

    const String & getFileName() const override { return handle.getFileName(); }
    const FileInfo & getFileInfo() const override { return handle.getFileInfo(); }
    bool nextFile() override { return handle.nextFile(); }

    /// Releases owned handle to pass it to a read buffer.
    Handle releaseHandle() && { return std::move(handle); }

private:
    Handle handle;
};

class LibArchiveReader::ReadBufferFromLibArchive : public ReadBufferFromFileBase
{
public:
    explicit ReadBufferFromLibArchive(Handle handle_, std::string path_to_archive_)
        : ReadBufferFromFileBase(DBMS_DEFAULT_BUFFER_SIZE, nullptr, 0)
        , handle(std::move(handle_))
        , path_to_archive(std::move(path_to_archive_))
    {
    }

    /// Only a seek to the current position, which `ConcatReadBufferFromFile` does before it reads a buffer.
    off_t seek(off_t off, int whence) override
    {
        if (whence == SEEK_SET && off == getPosition())
            return off;
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Seek is not supported when reading from archive");
    }
    bool checkIfActuallySeekable() override { return false; }

    off_t getPosition() override { return static_cast<off_t>(count()); }
    String getFileName() const override { return handle.getFileName(); }

    std::optional<size_t> tryGetFileSize() override { return handle.getFileInfo().uncompressed_size; }

    Handle releaseHandle() && { return std::move(handle); }

private:
    bool nextImpl() override
    {
        auto bytes_read = handle.readData(internal_buffer.begin(), internal_buffer.size());
        if (bytes_read < 0)
            throw Exception(
                ErrorCodes::CANNOT_READ_ALL_DATA,
                "Failed to read file {} from {}: {}",
                handle.getFileName(),
                path_to_archive,
                handle.getArchiveError());

        if (!bytes_read)
            return false;

        setWorkingBufferFromInternal();
        working_buffer.resize(bytes_read);
        return true;
    }

    Handle handle;
    const String path_to_archive;
};

LibArchiveReader::LibArchiveReader(std::string archive_name_, bool lock_on_reading_, std::string path_to_archive_)
    : archive_name(std::move(archive_name_)), lock_on_reading(lock_on_reading_), path_to_archive(std::move(path_to_archive_)), archive_size(0)
{
}

LibArchiveReader::LibArchiveReader(
    std::string archive_name_, bool lock_on_reading_, std::string path_to_archive_,
    const ReadArchiveFunction & archive_read_function_, size_t archive_size_)
    : archive_name(std::move(archive_name_))
    , lock_on_reading(lock_on_reading_)
    , path_to_archive(std::move(path_to_archive_))
    , archive_read_function(archive_read_function_)
    , archive_size(archive_size_)
{
}

LibArchiveReader::~LibArchiveReader() = default;

const std::string & LibArchiveReader::getPath() const
{
    return path_to_archive;
}

bool LibArchiveReader::fileExists(const String & filename)
{
    Handle handle = acquireHandle();
    return handle.locateFile(filename);
}

LibArchiveReader::FileInfo LibArchiveReader::getFileInfo(const String & filename)
{
    Handle handle = acquireHandle();
    if (!handle.locateFile(filename))
        throw Exception(
            ErrorCodes::CANNOT_UNPACK_ARCHIVE,
            "Couldn't unpack archive {}: File {} was not found in archive",
            path_to_archive,
            quoteString(filename));
    return handle.getFileInfo();
}

std::unique_ptr<LibArchiveReader::FileEnumerator> LibArchiveReader::firstFile()
{
    Handle handle = acquireHandle();
    if (!handle.nextFile())
        return nullptr;

    return std::make_unique<FileEnumeratorImpl>(std::move(handle));
}

std::unique_ptr<ReadBufferFromFileBase> LibArchiveReader::readFile(const String & filename, bool throw_on_not_found)
{
    Handle handle = acquireHandle();
    if (!handle.locateFile(filename))
    {
        if (throw_on_not_found)
            throw Exception(
                ErrorCodes::CANNOT_UNPACK_ARCHIVE,
                "Couldn't unpack archive {}: File {} was not found in archive",
                path_to_archive,
                quoteString(filename));
        return nullptr;
    }
    return std::make_unique<ReadBufferFromLibArchive>(std::move(handle), path_to_archive);
}

std::unique_ptr<ReadBufferFromFileBase> LibArchiveReader::readFile(NameFilter filter, bool throw_on_not_found)
{
    Handle handle = acquireHandle();
    if (!handle.locateFile(filter))
    {
        if (throw_on_not_found)
            throw Exception(
                ErrorCodes::CANNOT_UNPACK_ARCHIVE, "Couldn't unpack archive {}: No file satisfying filter in archive", path_to_archive);
        return nullptr;
    }
    return std::make_unique<ReadBufferFromLibArchive>(std::move(handle), path_to_archive);
}

std::unique_ptr<ReadBufferFromFileBase> LibArchiveReader::readFile(std::unique_ptr<FileEnumerator> enumerator)
{
    if (!dynamic_cast<FileEnumeratorImpl *>(enumerator.get()))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong enumerator passed to readFile()");
    auto enumerator_impl = std::unique_ptr<FileEnumeratorImpl>(static_cast<FileEnumeratorImpl *>(enumerator.release()));
    auto handle = std::move(*enumerator_impl).releaseHandle();
    return std::make_unique<ReadBufferFromLibArchive>(std::move(handle), path_to_archive);
}

std::unique_ptr<LibArchiveReader::FileEnumerator> LibArchiveReader::nextFile(std::unique_ptr<ReadBuffer> read_buffer)
{
    if (!dynamic_cast<ReadBufferFromLibArchive *>(read_buffer.get()))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong ReadBuffer passed to nextFile()");
    auto read_buffer_from_libarchive
        = std::unique_ptr<ReadBufferFromLibArchive>(static_cast<ReadBufferFromLibArchive *>(read_buffer.release()));
    auto handle = std::move(*read_buffer_from_libarchive).releaseHandle();
    if (!handle.nextFile())
        return nullptr;
    return std::make_unique<FileEnumeratorImpl>(std::move(handle));
}

std::unique_ptr<LibArchiveReader::FileEnumerator> LibArchiveReader::currentFile(std::unique_ptr<ReadBuffer> read_buffer)
{
    if (!dynamic_cast<ReadBufferFromLibArchive *>(read_buffer.get()))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong ReadBuffer passed to nextFile()");
    auto read_buffer_from_libarchive
        = std::unique_ptr<ReadBufferFromLibArchive>(static_cast<ReadBufferFromLibArchive *>(read_buffer.release()));
    auto handle = std::move(*read_buffer_from_libarchive).releaseHandle();
    return std::make_unique<FileEnumeratorImpl>(std::move(handle));
}

Strings LibArchiveReader::getAllFiles()
{
    return getAllFiles({});
}

Strings LibArchiveReader::getAllFiles(NameFilter filter)
{
    Handle handle = acquireHandle();
    return handle.getAllFiles(filter);
}

void LibArchiveReader::setPassword(const String & password_)
{
    if (password_.empty())
        return;
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot set password to {} archive", archive_name);
}

LibArchiveReader::Handle LibArchiveReader::acquireHandle()
{
    std::lock_guard lock{mutex};
    return archive_read_function ? Handle{path_to_archive, lock_on_reading, archive_read_function, archive_size}
                                 : Handle{path_to_archive, lock_on_reading};
}

#endif

}
