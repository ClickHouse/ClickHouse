#include <IO/Archives/ZipArchiveReader.h>

#include "config.h"

#include <IO/Archives/ZipCompression.h>
#include <IO/Archives/ZipEncryption.h>
#include <IO/Archives/ZipFormat.h>
#include <IO/Deflate/Checksums.h>
#include <IO/LimitSeekableReadBuffer.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/WithFileSize.h>
#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/assert_cast.h>
#include <Common/iota.h>
#include <Common/quoteString.h>
#include <base/unaligned.h>

#include <algorithm>
#include <limits>


namespace DB
{

namespace ErrorCodes
{
    extern const int BZIP2_STREAM_DECODER_FAILED;
    extern const int CANNOT_SEEK_THROUGH_FILE;
    extern const int CANNOT_UNPACK_ARCHIVE;
    extern const int LOGICAL_ERROR;
    extern const int LZMA_STREAM_DECODER_FAILED;
    extern const int SEEK_POSITION_OUT_OF_BOUND;
    extern const int SUPPORT_IS_DISABLED;
    extern const int UNEXPECTED_END_OF_FILE;
    extern const int ZSTD_DECODER_FAILED;
}

using namespace ZipFormat;

namespace
{

/// A small central directory usually fits in the first read together with the end record.
/// Search further back for long archive comments (up to 65535 bytes) and archives with trailing garbage.
constexpr size_t INITIAL_TAIL_SIZE = 8 << 10;
constexpr size_t MAX_TAIL_SIZE = 1 << 20;

template <typename T>
T load(const char * data)
{
    return unalignedLoadLittleEndian<T>(data);
}

/// Find the last end of central directory record whose comment fits into the archive.
size_t findEndOfCentralDirectory(std::string_view tail)
{
    size_t pos = tail.size() - END_OF_CENTRAL_DIRECTORY_SIZE;
    while (true)
    {
        pos = tail.rfind("PK\x05\x06", pos);
        if (pos == std::string_view::npos)
            return pos;

        const size_t comment_size = load<UInt16>(tail.data() + pos + END_OF_CENTRAL_DIRECTORY_SIZE - 2);
        if (comment_size <= tail.size() - pos - END_OF_CENTRAL_DIRECTORY_SIZE)
            return pos;

        if (!pos)
            return std::string_view::npos;
        --pos;
    }
}

char normalizeSlash(char c)
{
    return c == '\\' ? '/' : c;
}

/// Compares the names of files so that a backslash is the same as a slash:
/// the archives made on Windows may have either of them as the separator of directories.
int compareNames(std::string_view lhs, std::string_view rhs)
{
    const size_t common_size = std::min(lhs.size(), rhs.size());
    for (size_t i = 0; i < common_size; ++i)
    {
        const auto left = static_cast<unsigned char>(normalizeSlash(lhs[i]));
        const auto right = static_cast<unsigned char>(normalizeSlash(rhs[i]));
        if (left != right)
            return left < right ? -1 : 1;
    }

    if (lhs.size() == rhs.size())
        return 0;
    return lhs.size() < rhs.size() ? -1 : 1;
}

/// The errors of the data of an archive, as opposed to the errors of reading it from where it is stored.
bool isDataError(int code)
{
    return code == ErrorCodes::CANNOT_UNPACK_ARCHIVE
        || code == ErrorCodes::BZIP2_STREAM_DECODER_FAILED
        || code == ErrorCodes::LZMA_STREAM_DECODER_FAILED
        || code == ErrorCodes::ZSTD_DECODER_FAILED
        || code == ErrorCodes::UNEXPECTED_END_OF_FILE;
}

}


bool ZipArchiveReader::ArchiveStream::readAt(UInt64 offset, char * to, size_t size) const
{
    buffer->seek(start_offset + offset, SEEK_SET);
    return buffer->read(to, size) == size;
}


/// This class represents a ReadBuffer actually returned by readFile().
class ZipArchiveReader::ReadBufferFromZipArchive : public ReadBufferFromFileBase
{
public:
    ReadBufferFromZipArchive(std::shared_ptr<ZipArchiveReader> reader_, size_t entry_index_)
        : reader(std::move(reader_))
        , entry_index(entry_index_)
        , entry(reader->entries[entry_index])
        , file_name(reader->getEntryName(entry_index))
        /// AE-2 has no CRC-32: the authentication code is what protects the data.
        , has_checksum(entry.aes_version != AES_VERSION_2)
    {
        const bool is_encrypted = entry.flags & FLAG_ENCRYPTED;

        if (entry.method == METHOD_BZIP2 && !ZipCompression::isMethodSupported(entry.method))
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "bzip2 compression method is disabled");

        String entry_password;
        if (is_encrypted)
        {
            entry_password = reader->getPassword();
            if (entry_password.empty())
                reader->showError("Password is required");
        }

        try
        {
            open(entry_password);
        }
        catch (...)
        {
            /// Ok: the exception is thrown further, with the name of the file.
            reader->rethrowWithFileName(file_name);
        }
    }

    ~ReadBufferFromZipArchive() override
    {
        /// The buffers of the chain refer to the stream.
        impl.reset();
        if (!is_broken)
            reader->releaseArchiveStream(std::move(stream));
    }

    off_t seek(off_t off, int whence) override
    {
        off_t current_pos = getPosition();
        off_t new_pos = 0;
        if (whence == SEEK_SET)
            new_pos = off;
        else if (whence == SEEK_CUR)
            new_pos = off + current_pos;
        else
            throw Exception(ErrorCodes::SEEK_POSITION_OUT_OF_BOUND, "Only SEEK_SET and SEEK_CUR seek modes allowed.");

        if (new_pos == current_pos)
            return current_pos; /// The position is the same.

        if (new_pos < 0)
            throw Exception(ErrorCodes::SEEK_POSITION_OUT_OF_BOUND, "Seek position is out of bound");

        off_t working_buffer_start_pos = current_pos - offset();
        off_t working_buffer_end_pos = current_pos + available();

        /// A seek to the beginning of a file that was read from the middle starts the reading anew, see below.
        const bool is_restart = new_pos == 0 && !is_sequential;

        if (!is_restart && (working_buffer_start_pos <= new_pos) && (new_pos <= working_buffer_end_pos))
        {
            /// The new position is still inside the buffer.
            position() += new_pos - current_pos;
            return new_pos;
        }

        /// Check that the new position is not beyond the end of the file.
        if (new_pos > static_cast<off_t>(entry.uncompressed_size))
            throw Exception(ErrorCodes::SEEK_POSITION_OUT_OF_BOUND, "Seek position is out of bound");

        /// Only the files that are stored as they are can be read from the middle.
        if (!seekable_data)
            throw Exception(ErrorCodes::CANNOT_SEEK_THROUGH_FILE, "Seek in compressed archive is not supported.");

        try
        {
            seekable_data->seek(new_pos, SEEK_SET);
        }
        catch (...)
        {
            /// Ok: the exception is thrown further, with the name of the file.
            is_broken = true;
            reader->rethrowWithFileName(file_name);
        }

        /// Discard the buffered bytes of the previous position.
        resetWorkingBuffer();
        end_position = new_pos;
        is_finished = false;

        /** The checksum is of the whole file, so it is verified when the file is read from the beginning to the end.
          * What is read after a seek to the middle of the file cannot be verified without reading the rest of the file,
          * which is what the seek is there to avoid. A seek to the beginning starts the reading
          * and the verification anew. (The size of such a file is checked when it is opened.)
          */
        is_sequential = new_pos == 0;
        num_bytes_read = 0;
        checksum = 0;

        return new_pos;
    }

    bool checkIfActuallySeekable() override { return seekable_data != nullptr; }

    off_t getPosition() override { return static_cast<off_t>(end_position - available()); }

    String getFileName() const override { return file_name; }

    std::optional<size_t> tryGetFileSize() override { return entry.uncompressed_size; }

    [[nodiscard]] size_t getEntryIndex() const { return entry_index; }

private:
    void open(const String & entry_password)
    {
        const bool is_encrypted = entry.flags & FLAG_ENCRYPTED;

        if (entry.flags & (FLAG_STRONG_ENCRYPTION | FLAG_MASKED_LOCAL_HEADERS))
            throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "The strong encryption of PKWARE is not supported");

        /// The method of an entry with a valid description of the AES encryption was replaced by the real one.
        if (entry.method == METHOD_AES || (entry.aes_version && !is_encrypted))
            throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "The description of the AES encryption is missing or invalid");

        if (!ZipCompression::isMethodSupported(entry.method))
            throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "The compression method {} is not supported", entry.method);

#if !USE_SSL
        if (entry.aes_version)
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Encryption in zip archive is disabled");
#endif

        /// The data of a file that is stored as it is has the size of the file. It is checked here, not while reading:
        /// such a file can be read from the middle, and then it is not known how much of it is read.
        if (entry.method == METHOD_STORE && !is_encrypted && entry.compressed_size != entry.uncompressed_size)
            throwWrongSize(entry.compressed_size, /* is_final= */ true);

        if (entry.local_header_offset > reader->archive_size || reader->archive_size - entry.local_header_offset < LOCAL_FILE_HEADER_SIZE)
            throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "The local header is outside of the archive");

        stream = reader->acquireArchiveStream();

        /// The local header repeats the record of the central directory, but its name and extra field
        /// may be of other lengths, and the data is right after them.
        char local_header[LOCAL_FILE_HEADER_SIZE];
        if (!stream.readAt(entry.local_header_offset, local_header, sizeof(local_header))
            || load<UInt32>(local_header) != LOCAL_FILE_HEADER_SIGNATURE)
            throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "The local header is not found at the offset {}", entry.local_header_offset);

        const UInt64 data_offset = entry.local_header_offset + LOCAL_FILE_HEADER_SIZE
            + load<UInt16>(local_header + LOCAL_FILE_HEADER_NAME_LENGTH_OFFSET)
            + load<UInt16>(local_header + LOCAL_FILE_HEADER_EXTRA_LENGTH_OFFSET);

        if (data_offset > reader->archive_size || entry.compressed_size > reader->archive_size - data_offset)
            throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE,
                "The data of {} bytes at the offset {} does not fit into the archive of {} bytes",
                entry.compressed_size, data_offset, reader->archive_size);

        /// An empty file, such as a directory: some writers set a method of compression and write no data.
        /// There is nothing to read, but its local header is checked above as the one of any other file,
        /// and its checksum must be the checksum of no data.
        if (!is_encrypted && !entry.compressed_size && !entry.uncompressed_size)
        {
            reader->releaseArchiveStream(std::move(stream));
            finish();
            return;
        }

        std::unique_ptr<ReadBuffer> in = std::make_unique<LimitSeekableReadBuffer>(
            *stream.buffer, stream.start_offset + data_offset, entry.compressed_size);

        if (entry.aes_version)
        {
#if USE_SSL
            in = ZipEncryption::createAESDecryptingReadBuffer(std::move(in), entry.compressed_size, entry.aes_strength, entry_password);
#endif
        }
        else if (is_encrypted)
        {
            /// An entry with a data descriptor is written before its CRC-32 is known, so the time is checked instead.
            const UInt8 check_byte = (entry.flags & FLAG_DATA_DESCRIPTOR)
                ? static_cast<UInt8>(entry.modification_time >> 8)
                : static_cast<UInt8>(entry.crc32 >> 24);
            in = ZipEncryption::createPKWAREDecryptingReadBuffer(std::move(in), entry_password, check_byte);
        }

        impl = ZipCompression::createDecompressingReadBuffer(std::move(in), entry.method, entry.flags, entry.uncompressed_size);

        /// A file that is stored as it is can be read from the middle: `impl` is the buffer of its data then.
        if (entry.method == METHOD_STORE && !is_encrypted)
            seekable_data = assert_cast<LimitSeekableReadBuffer *>(impl.get());
    }

    bool nextImpl() override
    {
        if (is_finished)
            return false;

        try
        {
            return readNext();
        }
        catch (...)
        {
            /// Ok: the exception is thrown further, with the name of the file.
            is_broken = true;
            reader->rethrowWithFileName(file_name);
        }
    }

    /// The data is not copied: the working buffer is the one of the last buffer of the chain.
    bool readNext()
    {
        /// `impl` has pending data after a seek inside its buffer, and when the last byte of the file was held back.
        if (!impl->hasPendingData() && !impl->next())
        {
            finish();
            return false;
        }

        char * data = impl->position();
        size_t size = impl->available();
        const size_t offset_in_buffer = impl->offset();

        if (!is_sequential)
        {
            impl->position() = data + size;
            end_position += size;
            working_buffer = impl->buffer();
            nextimpl_working_buffer_offset = offset_in_buffer;
            return true;
        }

        const UInt64 remaining_size = entry.uncompressed_size - num_bytes_read;
        if (size > remaining_size)
            throwWrongSize(num_bytes_read + size, /* is_final= */ false);

        /** The end of the file is verified before the caller gets the last byte of it: a caller that reads exactly
          * the size of the file never asks for more. So the last byte is held back and given out by the next call,
          * after the verification, and what is before it is given out without copying (it can be the whole file,
          * if the archive is in memory).
          */
        if (size == remaining_size && size > 1)
            --size;

        impl->position() = data + size;
        end_position += size;
        checksum = Deflate::crc32(checksum, data, size);
        num_bytes_read += size;

        if (num_bytes_read < entry.uncompressed_size)
        {
            working_buffer = Buffer(impl->buffer().begin(), data + size);
            nextimpl_working_buffer_offset = offset_in_buffer;
            return true;
        }

        /** It is the last byte of the file. Read the chain up to its end, which also makes it verify
          * what is at the end of the data: the authentication code of the encryption, the checksum
          * of the compressed stream. The byte is copied, because reading further overwrites the buffer.
          */
        chassert(size == 1);
        memory.resize(size);
        memcpy(memory.data(), data, size);

        if (impl->next())
            throwWrongSize(num_bytes_read + impl->available(), /* is_final= */ false);

        finish();

        working_buffer = WorkingBuffer::fromPaddedStorage(memory, 0, size);
        return true;
    }

    void finish()
    {
        if (is_sequential)
        {
            if (num_bytes_read != entry.uncompressed_size)
                throwWrongSize(num_bytes_read, /* is_final= */ true);

            if (has_checksum && checksum != entry.crc32)
                throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE,
                    "Checksum mismatch: the CRC-32 of the data is {:08x}, and the archive has {:08x}", checksum, entry.crc32);
        }

        is_finished = true;
    }

    [[noreturn]] void throwWrongSize(UInt64 actual_size, bool is_final) const
    {
        throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE,
            "Size mismatch: the data is {}{} bytes, and the size of the file in the archive is {}",
            is_final ? "" : "at least ", actual_size, entry.uncompressed_size);
    }

    const std::shared_ptr<ZipArchiveReader> reader;
    const size_t entry_index;
    const Entry entry;
    const String file_name;
    const bool has_checksum;

    /// It is declared before `impl`, which refers to it.
    ArchiveStream stream;
    /// The chain of buffers: a range of the archive, decryption, decompression. Empty if the file is empty.
    std::unique_ptr<ReadBuffer> impl;
    /// The first buffer of the chain, if nothing is after it in the chain.
    SeekableReadBuffer * seekable_data = nullptr;

    /// The position in the file that corresponds to the end of the working buffer.
    UInt64 end_position = 0;
    /// The size and the checksum of what is read, while the file is read from the beginning without seeks to the middle.
    UInt64 num_bytes_read = 0;
    UInt32 checksum = 0;
    bool is_sequential = true;
    bool is_finished = false;
    /// Reading has failed: the state of the stream is unknown, so it will not be used again.
    bool is_broken = false;
};


class ZipArchiveReader::FileEnumeratorImpl : public FileEnumerator
{
public:
    FileEnumeratorImpl(std::shared_ptr<ZipArchiveReader> reader_, size_t entry_index_)
        : reader(std::move(reader_)), entry_index(entry_index_)
    {
        loadCurrentFile();
    }

    [[nodiscard]] const String & getFileName() const override
    {
        checkCurrentFile();
        return file_name;
    }

    [[nodiscard]] const FileInfo & getFileInfo() const override
    {
        checkCurrentFile();
        return file_info;
    }

    bool nextFile() override
    {
        if (entry_index < reader->entries.size())
            ++entry_index;
        loadCurrentFile();
        return entry_index < reader->entries.size();
    }

    [[nodiscard]] size_t getEntryIndex() const
    {
        checkCurrentFile();
        return entry_index;
    }

private:
    void loadCurrentFile()
    {
        if (entry_index >= reader->entries.size())
            return;
        file_name = reader->getEntryName(entry_index);
        file_info = reader->getEntryInfo(entry_index);
    }

    void checkCurrentFile() const
    {
        if (entry_index >= reader->entries.size())
            reader->showError("No current file");
    }

    const std::shared_ptr<ZipArchiveReader> reader;
    size_t entry_index;
    String file_name;
    FileInfo file_info;
};


ZipArchiveReader::ZipArchiveReader(const String & path_to_archive_)
    : path_to_archive(path_to_archive_)
{
    readCentralDirectory();
}

ZipArchiveReader::ZipArchiveReader(
    const String & path_to_archive_, const ReadArchiveFunction & archive_read_function_, UInt64 archive_size_)
    : path_to_archive(path_to_archive_), archive_read_function(archive_read_function_), archive_size(archive_size_)
{
    readCentralDirectory();
}

ZipArchiveReader::~ZipArchiveReader() = default;

ZipArchiveReader::ArchiveStream ZipArchiveReader::openArchiveStream()
{
    ArchiveStream stream;

    if (archive_read_function)
    {
        stream.buffer = archive_read_function();
        stream.start_offset = stream.buffer->getPosition();
        return stream;
    }

    try
    {
        stream.buffer = std::make_unique<ReadBufferFromFile>(path_to_archive);
    }
    catch (const ErrnoException & e)
    {
        throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "Couldn't open zip archive {}: {}", quoteString(path_to_archive), e.message());
    }

    return stream;
}

ZipArchiveReader::ArchiveStream ZipArchiveReader::acquireArchiveStream()
{
    {
        std::lock_guard lock{mutex};
        if (!free_streams.empty())
        {
            auto stream = std::move(free_streams.back());
            free_streams.pop_back();
            return stream;
        }
    }

    return openArchiveStream();
}

void ZipArchiveReader::releaseArchiveStream(ArchiveStream && stream) noexcept
{
    /// If a read has failed, `ReadBuffer::next` has canceled the buffer, and it cannot be read anymore:
    /// the next reader will open a new one.
    if (!stream.buffer || stream.buffer->isCanceled())
        return;

    try
    {
        /// It is called from destructors, so growing the pool must not throw `MEMORY_LIMIT_EXCEEDED`.
        LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);
        std::lock_guard lock{mutex};
        free_streams.push_back(std::move(stream));
    }
    catch (...)
    {
        tryLogCurrentException("ZipArchiveReader");
    }
}

void ZipArchiveReader::readCentralDirectory()
{
    ArchiveStream stream = openArchiveStream();

    try
    {
        if (!archive_read_function)
            archive_size = getFileSizeFromReadBuffer(*stream.buffer);

        if (archive_size < END_OF_CENTRAL_DIRECTORY_SIZE)
            showError("The file is too short to be a zip archive");

        PODArray<char> tail;
        auto read_tail = [&](size_t size)
        {
            tail.resize(size);
            if (!stream.readAt(archive_size - size, tail.data(), size))
                showError(fmt::format("Cannot read the last {} bytes: the archive is shorter than {} bytes", size, archive_size));
            return findEndOfCentralDirectory({tail.data(), size});
        };

        const size_t max_tail_size = std::min<UInt64>(archive_size, MAX_TAIL_SIZE);
        size_t record_pos = read_tail(std::min(max_tail_size, INITIAL_TAIL_SIZE));
        if (record_pos == std::string_view::npos && tail.size() < max_tail_size)
            record_pos = read_tail(max_tail_size);
        if (record_pos == std::string_view::npos)
            showError("The end of central directory record is not found: the file is not a zip archive");
        const UInt64 tail_offset = archive_size - tail.size();

        /// Reads a part of the archive that is most probably in the tail.
        auto read_at = [&](UInt64 offset, char * to, size_t size)
        {
            if (offset > archive_size || size > archive_size - offset)
                return false;
            if (offset < tail_offset)
                return stream.readAt(offset, to, size);
            memcpy(to, tail.data() + (offset - tail_offset), size);
            return true;
        };

        const char * record = tail.data() + record_pos;
        UInt64 disk_number = load<UInt16>(record + 4);
        UInt64 central_directory_disk_number = load<UInt16>(record + 6);
        UInt64 num_entries_on_disk = load<UInt16>(record + 8);
        UInt64 num_entries = load<UInt16>(record + 10);
        UInt64 central_directory_size = load<UInt32>(record + 12);
        UInt64 central_directory_offset = load<UInt32>(record + 16);

        /// The central directory is right before this record.
        UInt64 end_record_offset = tail_offset + record_pos;
        bool is_zip64 = false;

        /// The values that do not fit are in the Zip64 end of central directory record, which is found by its locator.
        /// Without the locator the values are what they are: a plain archive can have exactly 65535 files.
        const bool has_saturated_field = disk_number == SATURATED_16 || central_directory_disk_number == SATURATED_16
            || num_entries_on_disk == SATURATED_16 || num_entries == SATURATED_16
            || central_directory_size == SATURATED_32 || central_directory_offset == SATURATED_32;

        char locator[ZIP64_END_OF_CENTRAL_DIRECTORY_LOCATOR_SIZE];
        if (has_saturated_field
            && end_record_offset >= sizeof(locator)
            && read_at(end_record_offset - sizeof(locator), locator, sizeof(locator))
            && load<UInt32>(locator) == ZIP64_END_OF_CENTRAL_DIRECTORY_LOCATOR_SIGNATURE)
        {
            const UInt64 locator_offset = end_record_offset - sizeof(locator);
            char zip64_record[ZIP64_END_OF_CENTRAL_DIRECTORY_SIZE];
            auto read_zip64_record = [&](UInt64 offset)
            {
                return read_at(offset, zip64_record, sizeof(zip64_record))
                    && load<UInt32>(zip64_record) == ZIP64_END_OF_CENTRAL_DIRECTORY_SIGNATURE;
            };

            /// If there is data before the archive, the offset in the locator is less than the real one:
            /// then the record is looked for right before the locator.
            UInt64 zip64_record_offset = load<UInt64>(locator + 8);
            if (!read_zip64_record(zip64_record_offset))
            {
                if (locator_offset < sizeof(zip64_record))
                    showError("The Zip64 end of central directory record is not found");
                zip64_record_offset = locator_offset - sizeof(zip64_record);
                if (!read_zip64_record(zip64_record_offset))
                    showError("The Zip64 end of central directory record is not found");
            }

            disk_number = load<UInt32>(zip64_record + 16);
            central_directory_disk_number = load<UInt32>(zip64_record + 20);
            num_entries_on_disk = load<UInt64>(zip64_record + 24);
            num_entries = load<UInt64>(zip64_record + 32);
            central_directory_size = load<UInt64>(zip64_record + 40);
            central_directory_offset = load<UInt64>(zip64_record + 48);
            end_record_offset = zip64_record_offset;
            is_zip64 = true;
        }

        if (disk_number != central_directory_disk_number || num_entries_on_disk != num_entries)
            showError("The archives that are split into several volumes are not supported");

        if (!central_directory_size)
        {
            if (num_entries)
                showError(fmt::format("The central directory is empty, but the archive is said to have {} files", num_entries));
        }
        else
        {
            auto is_central_directory_at = [&](UInt64 offset)
            {
                char header_signature[sizeof(UInt32)];
                return offset <= end_record_offset
                    && central_directory_size <= end_record_offset - offset
                    && read_at(offset, header_signature, sizeof(header_signature))
                    && load<UInt32>(header_signature) == CENTRAL_DIRECTORY_HEADER_SIGNATURE;
            };

            /// If there is data before the archive (a self-extracting archive), and the offsets were not adjusted,
            /// all of them are less than the real ones by the size of that data.
            UInt64 offset_shift = 0;
            if (!is_central_directory_at(central_directory_offset))
            {
                if (central_directory_size > end_record_offset
                    || central_directory_offset > end_record_offset - central_directory_size
                    || !is_central_directory_at(end_record_offset - central_directory_size))
                    showError("The central directory is not found");

                offset_shift = end_record_offset - central_directory_size - central_directory_offset;
                central_directory_offset += offset_shift;
            }

            if (central_directory_offset >= tail_offset)
            {
                ReadBufferFromMemory in(tail.data() + (central_directory_offset - tail_offset), central_directory_size);
                parseCentralDirectory(in, central_directory_size, num_entries, is_zip64, offset_shift);
            }
            else
            {
                stream.buffer->seek(stream.start_offset + central_directory_offset, SEEK_SET);
                parseCentralDirectory(*stream.buffer, central_directory_size, num_entries, is_zip64, offset_shift);
            }
        }
    }
    catch (Exception & e)
    {
        /// The errors of the format have the name of the archive already.
        if (e.code() != ErrorCodes::CANNOT_UNPACK_ARCHIVE)
            e.addMessage("While opening zip archive {}", quoteString(path_to_archive));
        throw;
    }

    releaseArchiveStream(std::move(stream));
}

void ZipArchiveReader::parseCentralDirectory(
    ReadBuffer & in, UInt64 central_directory_size, UInt64 expected_num_entries, bool is_zip64, UInt64 offset_shift)
{
    /// The number of files is not trusted before the central directory is read.
    entries.reserve(std::min<UInt64>(expected_num_entries, central_directory_size / CENTRAL_DIRECTORY_HEADER_SIZE));

    UInt64 remaining_size = central_directory_size;
    char header[CENTRAL_DIRECTORY_HEADER_SIZE];
    PODArray<char> extra;

    while (remaining_size)
    {
        if (remaining_size < sizeof(UInt32) || in.read(header, sizeof(UInt32)) != sizeof(UInt32))
            showError("The central directory is corrupted: unexpected end of it");

        /// The digital signature of the central directory, if any, is after the last header. It is not verified.
        const UInt32 signature = load<UInt32>(header);
        if (signature == DIGITAL_SIGNATURE_SIGNATURE)
            break;

        if (signature != CENTRAL_DIRECTORY_HEADER_SIGNATURE)
            showError(fmt::format("The central directory is corrupted: no header of a file after {} files", entries.size()));

        if (remaining_size < sizeof(header)
            || in.read(header + sizeof(UInt32), sizeof(header) - sizeof(UInt32)) != sizeof(header) - sizeof(UInt32))
            showError("The central directory is corrupted: unexpected end of it");
        remaining_size -= sizeof(header);

        Entry entry;
        entry.flags = load<UInt16>(header + 8);
        entry.method = load<UInt16>(header + 10);
        entry.modification_time = load<UInt16>(header + 12);
        entry.crc32 = load<UInt32>(header + 16);
        entry.compressed_size = load<UInt32>(header + 20);
        entry.uncompressed_size = load<UInt32>(header + 24);
        entry.name_size = load<UInt16>(header + 28);
        const size_t extra_size = load<UInt16>(header + 30);
        const size_t comment_size = load<UInt16>(header + 32);
        entry.local_header_offset = load<UInt32>(header + 42);

        if (remaining_size < entry.name_size + extra_size + comment_size)
            showError("The central directory is corrupted: unexpected end of it");
        remaining_size -= entry.name_size + extra_size + comment_size;

        entry.name_offset = names.size();
        names.resize(names.size() + entry.name_size);
        extra.resize(extra_size);
        if (in.read(names.data() + entry.name_offset, entry.name_size) != entry.name_size
            || in.read(extra.data(), extra_size) != extra_size
            || in.tryIgnore(comment_size) != comment_size)
            showError("The central directory is corrupted: unexpected end of it");

        /// The extra field is a sequence of records: an identifier (2 bytes), a size (2 bytes), data.
        /// What is after a record that does not fit is ignored, as other readers of zip do.
        size_t pos = 0;
        while (extra_size - pos >= EXTRA_FIELD_HEADER_SIZE)
        {
            const UInt16 id = load<UInt16>(extra.data() + pos);
            const size_t size = load<UInt16>(extra.data() + pos + 2);
            pos += EXTRA_FIELD_HEADER_SIZE;
            if (size > extra_size - pos)
                break;

            const char * data = extra.data() + pos;
            pos += size;

            if (id == EXTRA_FIELD_ZIP64)
            {
                /// It has only the values that do not fit into the header, in this order.
                const char * end = data + size;
                if (entry.uncompressed_size == SATURATED_32 && end - data >= 8)
                {
                    entry.uncompressed_size = load<UInt64>(data);
                    data += 8;
                }
                if (entry.compressed_size == SATURATED_32 && end - data >= 8)
                {
                    entry.compressed_size = load<UInt64>(data);
                    data += 8;
                }
                if (entry.local_header_offset == SATURATED_32 && end - data >= 8)
                    entry.local_header_offset = load<UInt64>(data);
            }
            else if (id == EXTRA_FIELD_AES && size >= EXTRA_FIELD_AES_DATA_SIZE && entry.method == METHOD_AES)
            {
                /// The version, the vendor ("AE"), the strength of the encryption, the real method of compression.
                const UInt16 version = load<UInt16>(data);
                const UInt8 strength = static_cast<UInt8>(data[4]);
                if ((version == AES_VERSION_1 || version == AES_VERSION_2) && data[2] == 'A' && data[3] == 'E' && strength >= 1 && strength <= 3)
                {
                    entry.aes_version = static_cast<UInt8>(version);
                    entry.aes_strength = strength;
                    entry.method = load<UInt16>(data + 5);
                }
            }
        }

        /// An offset outside of the archive is an error when that file is read: the other files are still readable.
        if (entry.local_header_offset <= archive_size && offset_shift <= archive_size - entry.local_header_offset)
            entry.local_header_offset += offset_shift;
        else
            entry.local_header_offset = std::numeric_limits<UInt64>::max();

        entries.push_back(entry);
    }

    /// The archives without Zip64 that have more than 65535 files keep the lower 16 bits of the number.
    if (entries.size() != expected_num_entries && (is_zip64 || (entries.size() & 0xFFFF) != expected_num_entries))
        showError(fmt::format("The central directory is corrupted: it has {} files instead of {}", entries.size(), expected_num_entries));
}

std::string_view ZipArchiveReader::getEntryName(size_t index) const
{
    const Entry & entry = entries[index];
    return {names.data() + entry.name_offset, entry.name_size};
}

ZipArchiveReader::FileInfo ZipArchiveReader::getEntryInfo(size_t index) const
{
    const Entry & entry = entries[index];
    FileInfo info;
    info.uncompressed_size = entry.uncompressed_size;
    info.compressed_size = entry.compressed_size;
    info.is_encrypted = entry.flags & FLAG_ENCRYPTED;
    return info;
}

std::optional<size_t> ZipArchiveReader::findEntry(std::string_view filename)
{
    std::lock_guard lock{mutex};

    if (!entries_by_name_built)
    {
        /// Of the files with the same name, the first one in the central directory is found.
        entries_by_name.resize(entries.size());
        iota(entries_by_name.data(), entries_by_name.size(), UInt64{0});
        std::sort(entries_by_name.begin(), entries_by_name.end(), [this](UInt64 lhs, UInt64 rhs)
        {
            const int res = compareNames(getEntryName(lhs), getEntryName(rhs));
            return res ? res < 0 : lhs < rhs;
        });
        entries_by_name_built = true;
    }

    auto it = std::lower_bound(entries_by_name.begin(), entries_by_name.end(), filename, [this](UInt64 index, std::string_view name)
    {
        return compareNames(getEntryName(index), name) < 0;
    });

    if (it == entries_by_name.end() || compareNames(getEntryName(*it), filename) != 0)
        return {};
    return *it;
}

const std::string & ZipArchiveReader::getPath() const
{
    return path_to_archive;
}

bool ZipArchiveReader::fileExists(const String & filename)
{
    return findEntry(filename).has_value();
}

ZipArchiveReader::FileInfo ZipArchiveReader::getFileInfo(const String & filename)
{
    auto index = findEntry(filename);
    if (!index)
        showError(fmt::format("File {} was not found in archive", quoteString(filename)));
    return getEntryInfo(*index);
}

std::unique_ptr<ZipArchiveReader::FileEnumerator> ZipArchiveReader::firstFile()
{
    if (entries.empty())
        return nullptr;
    return std::make_unique<FileEnumeratorImpl>(std::static_pointer_cast<ZipArchiveReader>(shared_from_this()), 0);
}

std::unique_ptr<ReadBufferFromFileBase> ZipArchiveReader::readFile(const String & filename, bool throw_on_not_found)
{
    auto index = findEntry(filename);
    if (!index)
    {
        if (throw_on_not_found)
            showError(fmt::format("File {} was not found in archive", quoteString(filename)));
        return nullptr;
    }

    return std::make_unique<ReadBufferFromZipArchive>(std::static_pointer_cast<ZipArchiveReader>(shared_from_this()), *index);
}

std::unique_ptr<ReadBufferFromFileBase> ZipArchiveReader::readFile(NameFilter filter, bool throw_on_not_found)
{
    for (size_t index = 0; index < entries.size(); ++index)
    {
        if (filter(String(getEntryName(index))))
            return std::make_unique<ReadBufferFromZipArchive>(std::static_pointer_cast<ZipArchiveReader>(shared_from_this()), index);
    }

    if (throw_on_not_found)
        showError("No file satisfying filter in archive");
    return nullptr;
}

std::unique_ptr<ReadBufferFromFileBase> ZipArchiveReader::readFile(std::unique_ptr<FileEnumerator> enumerator)
{
    const auto * enumerator_impl = dynamic_cast<const FileEnumeratorImpl *>(enumerator.get());
    if (!enumerator_impl)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong enumerator passed to readFile()");

    const size_t index = enumerator_impl->getEntryIndex();
    return std::make_unique<ReadBufferFromZipArchive>(std::static_pointer_cast<ZipArchiveReader>(shared_from_this()), index);
}

std::unique_ptr<ZipArchiveReader::FileEnumerator> ZipArchiveReader::nextFile(std::unique_ptr<ReadBuffer> read_buffer)
{
    const auto * read_buffer_from_zip = dynamic_cast<const ReadBufferFromZipArchive *>(read_buffer.get());
    if (!read_buffer_from_zip)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong ReadBuffer passed to nextFile()");

    const size_t index = read_buffer_from_zip->getEntryIndex() + 1;
    read_buffer.reset();

    if (index >= entries.size())
        return nullptr;
    return std::make_unique<FileEnumeratorImpl>(std::static_pointer_cast<ZipArchiveReader>(shared_from_this()), index);
}

std::unique_ptr<ZipArchiveReader::FileEnumerator> ZipArchiveReader::currentFile(std::unique_ptr<ReadBuffer> read_buffer)
{
    const auto * read_buffer_from_zip = dynamic_cast<const ReadBufferFromZipArchive *>(read_buffer.get());
    if (!read_buffer_from_zip)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong ReadBuffer passed to currentFile()");

    const size_t index = read_buffer_from_zip->getEntryIndex();
    read_buffer.reset();

    return std::make_unique<FileEnumeratorImpl>(std::static_pointer_cast<ZipArchiveReader>(shared_from_this()), index);
}

Strings ZipArchiveReader::getAllFiles()
{
    return getAllFiles({});
}

Strings ZipArchiveReader::getAllFiles(NameFilter filter)
{
    Strings files;
    for (size_t index = 0; index < entries.size(); ++index)
    {
        String name(getEntryName(index));
        if (!filter || filter(name))
            files.push_back(std::move(name));
    }
    return files;
}

void ZipArchiveReader::setPassword(const String & password_)
{
    std::lock_guard lock{mutex};
    password = password_;
}

String ZipArchiveReader::getPassword() const
{
    std::lock_guard lock{mutex};
    return password;
}

void ZipArchiveReader::showError(const String & message) const
{
    throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "Couldn't unpack zip archive {}: {}", quoteString(path_to_archive), message);
}

void ZipArchiveReader::rethrowWithFileName(std::string_view filename) const
{
    try
    {
        throw;
    }
    catch (Exception & e)
    {
        if (isDataError(e.code()))
            showError(fmt::format("Cannot read file {}: {}", quoteString(filename), e.message()));

        e.addMessage("While reading file {} from zip archive {}", quoteString(filename), quoteString(path_to_archive));
        throw;
    }
}

}
