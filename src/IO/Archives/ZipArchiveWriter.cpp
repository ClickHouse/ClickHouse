#include <IO/Archives/ZipArchiveWriter.h>

#include "config.h"

#include <IO/Archives/ZipCompression.h>
#include <IO/Archives/ZipEncryption.h>
#include <IO/Archives/ZipFormat.h>
#include <IO/BufferWithOwnMemory.h>
#include <IO/Deflate/Checksums.h>
#include <IO/SwapHelper.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteBufferFromFileDecorator.h>
#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/StackTrace.h>
#include <Common/StringUtils.h>
#include <Common/isValidUTF8.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <base/unaligned.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int CANNOT_PACK_ARCHIVE;
    extern const int SUPPORT_IS_DISABLED;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

using namespace ZipFormat;

namespace
{

/// The compressed data of a file goes to the buffer of the archive through a buffer of this size.
constexpr size_t SINK_BUFFER_SIZE = 65536;

/// The size of the Zip64 extra field of a local header: the uncompressed and the compressed sizes.
constexpr UInt16 ZIP64_SIZES_DATA_SIZE = 16;
/// The Zip64 end of central directory record has the size of what is after its first two fields.
constexpr UInt64 ZIP64_END_OF_CENTRAL_DIRECTORY_REMAINING_SIZE = ZIP64_END_OF_CENTRAL_DIRECTORY_SIZE - 12;

/// The attributes of a file as on Unix (it is the host system in `VERSION_MADE_BY`): a regular file, `rw-r--r--`.
/// The tools that extract the archive set the permissions of the files from it.
constexpr UInt32 EXTERNAL_ATTRIBUTES = 0100644U << 16;

/// Collects the fields of a record of the zip format: the numbers are little-endian.
class RecordBuilder
{
public:
    void addUInt8(UInt8 value) { add(value); }
    void addUInt16(UInt16 value) { add(value); }
    void addUInt32(UInt32 value) { add(value); }
    void addUInt64(UInt64 value) { add(value); }
    void addBytes(std::string_view bytes) { data.insert(bytes.begin(), bytes.end()); }

    [[nodiscard]] const PODArray<char> & getData() const { return data; }

    void writeTo(WriteBuffer & out) const { out.write(data.data(), data.size()); }

private:
    template <typename T>
    void add(T value)
    {
        const size_t offset = data.size();
        data.resize(offset + sizeof(T));
        unalignedStoreLittleEndian<T>(data.data() + offset, value);
    }

    PODArray<char> data;
};

/// The size of the extra fields of a file, in a local header and in the central directory.
UInt16 getExtraFieldsSize(UInt16 zip64_data_size, bool is_encrypted)
{
    size_t size = EXTRA_FIELD_HEADER_SIZE + zip64_data_size;
    if (is_encrypted)
        size += EXTRA_FIELD_HEADER_SIZE + EXTRA_FIELD_AES_DATA_SIZE;
    return static_cast<UInt16>(size);
}

/// The description of the AES encryption of WinZip. The real method of compression is here,
/// and the header has `METHOD_AES` instead of it.
void addAESExtraField(RecordBuilder & record, UInt16 method)
{
    record.addUInt16(EXTRA_FIELD_AES);
    record.addUInt16(static_cast<UInt16>(EXTRA_FIELD_AES_DATA_SIZE));
    /// AE-1: the CRC-32 of the data is kept in the archive along with the authentication code.
    record.addUInt16(AES_VERSION_1);
    record.addBytes("AE");
#if USE_SSL
    record.addUInt8(ZipEncryption::AES_STRENGTH_256);
#else
    record.addUInt8(0);
#endif
    record.addUInt16(method);
}

/** Passes the data of a file to the buffer of the archive. Unlike the other buffers that write to a nested one,
  * it neither finalizes nor cancels it at the end: the archive goes on after the file.
  */
class ArchiveSink : public BufferWithOwnMemory<WriteBuffer>
{
public:
    /// `owner_` owns `out_`.
    ArchiveSink(std::shared_ptr<const IArchiveWriter> owner_, WriteBuffer & out_)
        : BufferWithOwnMemory<WriteBuffer>(SINK_BUFFER_SIZE), owner(std::move(owner_)), out(out_)
    {
    }

private:
    void nextImpl() override
    {
        /// The archive is canceled while the file is being written: the buffers of the file flush what they have
        /// when they are canceled after that, and there is no place for it. Finalization of the file fails.
        if (out.isCanceled())
            return;

        out.write(working_buffer.begin(), offset());
    }

    const std::shared_ptr<const IArchiveWriter> owner;
    WriteBuffer & out;
};

}


/// This class represents a WriteBuffer actually returned by writeFile().
/// It has no memory of its own: the data is written right to the buffer that compresses it.
class ZipArchiveWriter::WriteBufferFromZipArchive : public WriteBufferFromFileDecorator
{
public:
    /// `impl_` is the chain of buffers: compression, encryption, `sink_`.
    WriteBufferFromZipArchive(
        std::shared_ptr<ZipArchiveWriter> archive_writer_, FileHeader && header_, std::unique_ptr<WriteBuffer> impl_, const WriteBuffer & sink_)
        : WriteBufferFromFileDecorator(std::move(impl_))
        , archive_writer(std::move(archive_writer_))
        , header(std::move(header_))
        , sink(sink_)
    {
    }

    ~WriteBufferFromZipArchive() override
    {
        /// Without finalization the file does not get to the archive.
        endWritingFile();
    }

    void sync() override { next(); }
    std::string getFileName() const override { return header.name; }

private:
    void nextImpl() override
    {
        checksum = Deflate::crc32(checksum, working_buffer.begin(), offset());
        uncompressed_size += offset();

        SwapHelper swap(*this, *impl);
        impl->next();
    }

    void finalizeImpl() override
    {
        /// Finalizes the chain, so all the data of the file is in the buffer of the archive after that.
        WriteBufferFromFileDecorator::finalizeImpl();

        archive_writer->finishWritingFile(header, checksum, sink.count(), uncompressed_size);
        endWritingFile();
    }

    void cancelImpl() noexcept override
    {
        WriteBufferFromFileDecorator::cancelImpl();
        endWritingFile();
    }

    void endWritingFile() noexcept
    {
        if (archive_writer)
        {
            archive_writer->endWritingFile();
            archive_writer.reset();
        }
    }

    std::shared_ptr<ZipArchiveWriter> archive_writer;
    const FileHeader header;
    /// The last buffer of the chain: what has passed through it is the compressed size.
    const WriteBuffer & sink;
    UInt32 checksum = 0;
    UInt64 uncompressed_size = 0;
};


ZipArchiveWriter::ZipArchiveWriter(const String & path_to_archive_)
    : ZipArchiveWriter(path_to_archive_, nullptr)
{
}

ZipArchiveWriter::ZipArchiveWriter(const String & path_to_archive_, std::unique_ptr<WriteBuffer> archive_write_buffer_)
    : path_to_archive(path_to_archive_), archive_write_buffer(std::move(archive_write_buffer_)), compression_method(METHOD_DEFLATE)
{
    if (!archive_write_buffer)
    {
        try
        {
            archive_write_buffer = std::make_unique<WriteBufferFromFile>(path_to_archive);
        }
        catch (const ErrnoException & e)
        {
            throw Exception(ErrorCodes::CANNOT_PACK_ARCHIVE, "Couldn't create zip archive {}: {}", quoteString(path_to_archive), e.message());
        }
    }

    start_offset = archive_write_buffer->count();
}

ZipArchiveWriter::~ZipArchiveWriter()
{
    if (!finalized)
    {
        /// It is totally OK to destroy instance without finalization when an exception occurs.
        /// However it is suspicious to destroy instance without finalization at the green path.
        if (!std::uncaught_exceptions() && std::current_exception() == nullptr)
        {
            LoggerPtr log = getLogger("ZipArchiveWriter");
            LOG_ERROR(log,
                       "ZipArchiveWriter is not finalized when destructor is called. "
                       "The zip archive might not be written at all or might be truncated. "
                       "Stack trace: {}", StackTrace().toString());
            chassert(false && "ZipArchiveWriter is not finalized in destructor.");
        }
    }

    /// Does nothing if the buffer is already canceled.
    if (archive_write_buffer)
        archive_write_buffer->cancel();
}

std::unique_ptr<WriteBufferFromFileBase> ZipArchiveWriter::writeFile(const String & filename)
{
    if (filename.size() > SATURATED_16)
        throw Exception(ErrorCodes::CANNOT_PACK_ARCHIVE, "The name of a file is too long for a zip archive: {} bytes", filename.size());

    int method = 0;
    int level = 0;
    String current_password;
    {
        std::lock_guard lock{mutex};
        method = compression_method;
        level = compression_level;
        current_password = password;
    }

    checkCompressionMethodIsEnabled(method);

    const bool is_encrypted = !current_password.empty();
    if (is_encrypted)
    {
        checkEncryptionIsEnabled();
#if USE_SSL
        if (current_password.size() > ZipEncryption::AES_MAX_PASSWORD_SIZE)
            throw Exception(ErrorCodes::CANNOT_PACK_ARCHIVE, "The password is too long for a zip archive: {} bytes, the maximum is {}",
                current_password.size(), ZipEncryption::AES_MAX_PASSWORD_SIZE);
#endif
    }

    if (level == 0)
    {
        /// It is not a level of any method.
        method = METHOD_STORE;
        level = ZipCompression::DEFAULT_LEVEL;
    }
    else if (!ZipCompression::isLevelValid(static_cast<UInt16>(method), level))
    {
        throw Exception(ErrorCodes::CANNOT_PACK_ARCHIVE, "Compression level {} is out of range for {}",
            level, intToCompressionMethod(method));
    }

    FileHeader header;
    header.name = filename;
    header.method = static_cast<UInt16>(method);
    header.is_encrypted = is_encrypted;

    /// The sizes and the checksum are after the data.
    header.flags = FLAG_DATA_DESCRIPTOR;
    if (is_encrypted)
        header.flags |= FLAG_ENCRYPTED;
    if (header.method == METHOD_DEFLATE)
    {
        if (level == 8 || level == 9)
            header.flags |= FLAG_DEFLATE_MAXIMUM;
        else if (level == 2)
            header.flags |= FLAG_DEFLATE_FAST;
        else if (level == 1)
            header.flags |= FLAG_DEFLATE_SUPER_FAST;
    }
    if (header.method == METHOD_LZMA)
        header.flags |= FLAG_LZMA_END_OF_STREAM_MARKER;

    const auto * name_data = reinterpret_cast<const UInt8 *>(filename.data());
    if (!isAllASCII(name_data, filename.size()) && UTF8::isValidUTF8(name_data, filename.size()))
        header.flags |= FLAG_UTF8;

    /// The later conditions win.
    header.version_needed = VERSION_ZIP64;
    if (header.method == METHOD_BZIP2)
        header.version_needed = VERSION_BZIP2;
    if (is_encrypted)
        header.version_needed = VERSION_AES;
    if (header.method == METHOD_LZMA || header.method == METHOD_XZ)
        header.version_needed = VERSION_LZMA;

    {
        std::lock_guard lock{mutex};
        if (finalized)
            throw Exception(ErrorCodes::CANNOT_PACK_ARCHIVE,
                "Cannot write file {} to zip archive {}: the archive is already finalized or canceled",
                quoteString(filename), quoteString(path_to_archive));
        if (is_writing_file)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot write two files to a zip archive in parallel");
        is_writing_file = true;
    }

    try
    {
        header.local_header_offset = archive_write_buffer->count() - start_offset;

        RecordBuilder local_header;
        local_header.addUInt32(LOCAL_FILE_HEADER_SIGNATURE);
        local_header.addUInt16(header.version_needed);
        local_header.addUInt16(header.flags);
        local_header.addUInt16(is_encrypted ? METHOD_AES : header.method);
        local_header.addUInt16(0); /// The modification time: not set.
        local_header.addUInt16(0); /// The modification date: not set.
        local_header.addUInt32(0); /// CRC-32: in the data descriptor.
        local_header.addUInt32(SATURATED_32); /// The compressed size: in the data descriptor.
        local_header.addUInt32(SATURATED_32); /// The uncompressed size: in the data descriptor.
        local_header.addUInt16(static_cast<UInt16>(filename.size()));
        local_header.addUInt16(getExtraFieldsSize(ZIP64_SIZES_DATA_SIZE, is_encrypted));
        local_header.addBytes(filename);
        /// The Zip64 extra field tells that the sizes in the data descriptor are of 8 bytes.
        local_header.addUInt16(EXTRA_FIELD_ZIP64);
        local_header.addUInt16(ZIP64_SIZES_DATA_SIZE);
        local_header.addUInt64(0);
        local_header.addUInt64(0);
        if (is_encrypted)
            addAESExtraField(local_header, header.method);
        local_header.writeTo(*archive_write_buffer);

        auto sink = std::make_unique<ArchiveSink>(shared_from_this(), *archive_write_buffer);
        const WriteBuffer & sink_ref = *sink;
        std::unique_ptr<WriteBuffer> out = std::move(sink);

#if USE_SSL
        if (is_encrypted)
            out = ZipEncryption::createAESEncryptingWriteBuffer(std::move(out), ZipEncryption::AES_STRENGTH_256, current_password);
#endif

        out = ZipCompression::createCompressingWriteBuffer(std::move(out), header.method, level);

        return std::make_unique<WriteBufferFromZipArchive>(
            std::static_pointer_cast<ZipArchiveWriter>(shared_from_this()), std::move(header), std::move(out), sink_ref);
    }
    catch (...)
    {
        endWritingFile();
        throw;
    }
}

std::unique_ptr<WriteBufferFromFileBase> ZipArchiveWriter::writeFile(const String & filename, [[maybe_unused]] size_t size)
{
    return ZipArchiveWriter::writeFile(filename);
}

void ZipArchiveWriter::finishWritingFile(const FileHeader & header, UInt32 checksum, UInt64 compressed_size, UInt64 uncompressed_size)
{
    std::lock_guard lock{mutex};

    /// It cannot be finalized while a file is being written.
    if (finalized)
        throw Exception(ErrorCodes::CANNOT_PACK_ARCHIVE,
            "Cannot write file {} to zip archive {}: the archive is canceled", quoteString(header.name), quoteString(path_to_archive));

    RecordBuilder data_descriptor;
    data_descriptor.addUInt32(DATA_DESCRIPTOR_SIGNATURE);
    data_descriptor.addUInt32(checksum);
    data_descriptor.addUInt64(compressed_size);
    data_descriptor.addUInt64(uncompressed_size);
    data_descriptor.writeTo(*archive_write_buffer);

    const bool has_large_offset = header.local_header_offset >= SATURATED_32;
    const UInt16 zip64_data_size = ZIP64_SIZES_DATA_SIZE + (has_large_offset ? sizeof(UInt64) : 0);

    RecordBuilder record;
    record.addUInt32(CENTRAL_DIRECTORY_HEADER_SIGNATURE);
    record.addUInt16(VERSION_MADE_BY);
    record.addUInt16(header.version_needed);
    record.addUInt16(header.flags);
    record.addUInt16(header.is_encrypted ? METHOD_AES : header.method);
    record.addUInt16(0); /// The modification time: not set.
    record.addUInt16(0); /// The modification date: not set.
    record.addUInt32(checksum);
    record.addUInt32(SATURATED_32); /// The compressed size: in the Zip64 extra field.
    record.addUInt32(SATURATED_32); /// The uncompressed size: in the Zip64 extra field.
    record.addUInt16(static_cast<UInt16>(header.name.size()));
    record.addUInt16(getExtraFieldsSize(zip64_data_size, header.is_encrypted));
    record.addUInt16(0); /// The size of the comment.
    record.addUInt16(0); /// The number of the disk.
    record.addUInt16(0); /// The internal attributes.
    record.addUInt32(EXTERNAL_ATTRIBUTES);
    record.addUInt32(has_large_offset ? SATURATED_32 : static_cast<UInt32>(header.local_header_offset));
    record.addBytes(header.name);
    record.addUInt16(EXTRA_FIELD_ZIP64);
    record.addUInt16(zip64_data_size);
    record.addUInt64(uncompressed_size);
    record.addUInt64(compressed_size);
    if (has_large_offset)
        record.addUInt64(header.local_header_offset);
    if (header.is_encrypted)
        addAESExtraField(record, header.method);

    /// The record is added as a whole, or not at all.
    central_directory.insert(record.getData().begin(), record.getData().end());
    ++num_files;
}

void ZipArchiveWriter::endWritingFile() noexcept
{
    std::lock_guard lock{mutex};
    is_writing_file = false;
}

bool ZipArchiveWriter::isWritingFile() const
{
    std::lock_guard lock{mutex};
    return is_writing_file;
}

void ZipArchiveWriter::finalize()
{
    std::lock_guard lock{mutex};
    if (finalized)
        return;

    if (is_writing_file)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "ZipArchiveWriter::finalize() is called in the middle of writing a file into the zip archive. That's not allowed");

    const UInt64 central_directory_offset = archive_write_buffer->count() - start_offset;
    const UInt64 central_directory_size = central_directory.size();
    archive_write_buffer->write(central_directory.data(), central_directory_size);

    RecordBuilder end;
    if (central_directory_offset >= SATURATED_32 || central_directory_size >= SATURATED_32 || num_files >= SATURATED_16)
    {
        end.addUInt32(ZIP64_END_OF_CENTRAL_DIRECTORY_SIGNATURE);
        end.addUInt64(ZIP64_END_OF_CENTRAL_DIRECTORY_REMAINING_SIZE);
        end.addUInt16(VERSION_MADE_BY);
        end.addUInt16(VERSION_ZIP64);
        end.addUInt32(0); /// The number of this disk.
        end.addUInt32(0); /// The number of the disk with the central directory.
        end.addUInt64(num_files); /// The number of files on this disk.
        end.addUInt64(num_files);
        end.addUInt64(central_directory_size);
        end.addUInt64(central_directory_offset);

        end.addUInt32(ZIP64_END_OF_CENTRAL_DIRECTORY_LOCATOR_SIGNATURE);
        end.addUInt32(0); /// The number of the disk with the Zip64 end of central directory record.
        end.addUInt64(central_directory_offset + central_directory_size); /// The offset of that record.
        end.addUInt32(1); /// The number of disks.
    }

    end.addUInt32(END_OF_CENTRAL_DIRECTORY_SIGNATURE);
    end.addUInt16(0); /// The number of this disk.
    end.addUInt16(0); /// The number of the disk with the central directory.
    end.addUInt16(static_cast<UInt16>(std::min<UInt64>(num_files, SATURATED_16))); /// The number of files on this disk.
    end.addUInt16(static_cast<UInt16>(std::min<UInt64>(num_files, SATURATED_16)));
    end.addUInt32(static_cast<UInt32>(std::min<UInt64>(central_directory_size, SATURATED_32)));
    end.addUInt32(static_cast<UInt32>(std::min<UInt64>(central_directory_offset, SATURATED_32)));
    end.addUInt16(0); /// The size of the comment.
    end.writeTo(*archive_write_buffer);

    archive_write_buffer->finalize();
    archive_write_buffer.reset();

    finalized = true;
}

void ZipArchiveWriter::cancel() noexcept
{
    std::lock_guard lock{mutex};
    if (finalized)
        return;

    archive_write_buffer->cancel();

    /// The buffer of a file that is being written refers to it.
    if (!is_writing_file)
        archive_write_buffer.reset();

    finalized = true;
}

void ZipArchiveWriter::setCompression(const String & compression_method_, int compression_level_)
{
    std::lock_guard lock{mutex};
    compression_method = compressionMethodToInt(compression_method_);
    compression_level = compression_level_;
}

void ZipArchiveWriter::setPassword(const String & password_)
{
    std::lock_guard lock{mutex};
    password = password_;
}

int ZipArchiveWriter::compressionMethodToInt(const String & compression_method_)
{
    if (compression_method_.empty())
        return METHOD_DEFLATE; /// By default the compression method is "deflate".
    if (compression_method_ == kStore)
        return METHOD_STORE;
    if (compression_method_ == kDeflate)
        return METHOD_DEFLATE;
    if (compression_method_ == kBzip2)
        return METHOD_BZIP2;
    if (compression_method_ == kLzma)
        return METHOD_LZMA;
    if (compression_method_ == kZstd)
        return METHOD_ZSTD;
    if (compression_method_ == kXz)
        return METHOD_XZ;
    throw Exception(ErrorCodes::CANNOT_PACK_ARCHIVE, "Unknown compression method specified for a zip archive: {}", compression_method_);
}

String ZipArchiveWriter::intToCompressionMethod(int compression_method_)
{
    switch (compression_method_)
    {
        case METHOD_STORE:   return kStore;
        case METHOD_DEFLATE: return kDeflate;
        case METHOD_BZIP2:   return kBzip2;
        case METHOD_LZMA:    return kLzma;
        case METHOD_ZSTD:    return kZstd;
        case METHOD_XZ:      return kXz;
        default:
            throw Exception(ErrorCodes::CANNOT_PACK_ARCHIVE, "Unknown compression method specified for a zip archive: {}", compression_method_);
    }
}

/// Checks that a passed compression method can be used.
void ZipArchiveWriter::checkCompressionMethodIsEnabled(int compression_method_)
{
    switch (compression_method_)
    {
        case METHOD_STORE: [[fallthrough]];
        case METHOD_DEFLATE: [[fallthrough]];
        case METHOD_LZMA: [[fallthrough]];
        case METHOD_ZSTD: [[fallthrough]];
        case METHOD_XZ:
            return;

        case METHOD_BZIP2:
        {
#if USE_BZIP2
            return;
#else
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "bzip2 compression method is disabled");
#endif
        }

        default:
            throw Exception(ErrorCodes::CANNOT_PACK_ARCHIVE, "Unknown compression method specified for a zip archive: {}", compression_method_);
    }
}

/// Checks that encryption is enabled.
void ZipArchiveWriter::checkEncryptionIsEnabled()
{
#if !USE_SSL
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Encryption in zip archive is disabled");
#endif
}

}
