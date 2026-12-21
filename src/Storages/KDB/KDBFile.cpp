#include <Storages/KDB/KDBFile.h>

#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <IO/DeflateOneShot.h>
#include <IO/PlatformFileIO.h>

#include <base/unaligned.h>

#include <lz4.h>
#include <lz4hc.h>
#include <zstd.h>

#include "config.h"

#if USE_SNAPPY
#    include <snappy.h>
#endif

#include <bit>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_CLOSE_FILE;
    extern const int CANNOT_COMPRESS;
    extern const int CANNOT_CREATE_FILE;
    extern const int CANNOT_DECOMPRESS;
    extern const int CANNOT_FSTAT;
    extern const int CANNOT_OPEN_FILE;
    extern const int CANNOT_READ_FROM_FILE_DESCRIPTOR;
    extern const int CANNOT_TRUNCATE_FILE;
    extern const int CANNOT_WRITE_TO_FILE_DESCRIPTOR;
    extern const int FILE_DOESNT_EXIST;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int SUPPORT_IS_DISABLED;
}

namespace KDB
{

namespace
{

constexpr std::string_view compressed_magic = "kxzipped";
/// The description of a compressed file without the list of blocks:
/// version, codec, level, the size of the content, the size of the blocks with the magic, the size of a block, the number of blocks.
constexpr size_t compressed_description_size = 40;
constexpr UInt32 algorithm_encrypted_flag = 16;

constexpr UInt64 min_block_size = 1ULL << 12;
constexpr UInt64 max_block_size = 1ULL << 20;

/// A plain file is read by pages of this size.
constexpr UInt64 plain_page_size = 1ULL << 18;

/// A message of the IPC protocol has a header of this size, and a message that is not longer than the threshold is never compressed.
constexpr size_t ipc_header_size = 8;
constexpr size_t ipc_compressed_header_size = 12;
constexpr size_t ipc_min_size_to_compress = 2000;

/// Opening a FIFO waits for the other side unless `O_NONBLOCK` is told. Windows has neither of them in a file system.
#if defined(OS_WINDOWS)
constexpr int open_without_waiting = 0;
#else
constexpr int open_without_waiting = O_NONBLOCK;
#endif

/// `pwrite`. Windows has no such call, so the position of the descriptor is moved there. It is fine:
/// a file is written by one thread, and the reads do not depend on the position (see `platformPRead`).
Int64 writeAtOffset(int fd, const char * from, size_t size, UInt64 offset)
{
#if defined(OS_WINDOWS)
    if (-1 == ::lseek(fd, static_cast<off_t>(offset), SEEK_SET))
        return -1;
    return platformWrite(fd, from, size);
#else
    return ::pwrite(fd, from, size, static_cast<off_t>(offset));
#endif
}

void readExact(int fd, const String & path, UInt64 offset, char * to, size_t size)
{
    while (size)
    {
        Int64 res = platformPRead(fd, to, size, offset);
        if (res < 0)
        {
            if (errno == EINTR)
                continue;
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR, path, "Cannot read from file {}", path);
        }
        if (res == 0)
            throw Exception(ErrorCodes::INCORRECT_DATA, "The file {} is shorter than expected: it was cut while it was read", path);
        to += res;
        offset += res;
        size -= res;
    }
}

void writeExact(int fd, const String & path, UInt64 offset, const char * from, size_t size)
{
    while (size)
    {
        Int64 res = writeAtOffset(fd, from, size, offset);
        if (res < 0)
        {
            if (errno == EINTR)
                continue;
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR, path, "Cannot write to file {}", path);
        }
        from += res;
        offset += res;
        size -= res;
    }
}

UInt64 getRegularFileSize(int fd, const String & path)
{
    struct stat st{};
    if (0 != ::fstat(fd, &st))
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_FSTAT, path, "Cannot stat file {}", path);
    if (!S_ISREG(st.st_mode))
        throw Exception(ErrorCodes::INCORRECT_DATA, "{} is not a regular file", path);
    return static_cast<UInt64>(st.st_size);
}

void closeNoThrow(int & fd)
{
    if (fd >= 0)
    {
        [[maybe_unused]] int res = ::close(fd);
        fd = -1;
    }
}

/// A file that was opened by what writes to it, for what reads a file through `IReadableFile`. The descriptor is not its own.
class DescriptorFile final : public IReadableFile
{
public:
    DescriptorFile(int fd_, const String & path_, UInt64 file_size_) : fd(fd_), path(path_), file_size(file_size_) {}

    [[nodiscard]] UInt64 size() const override { return file_size; }

    void read(UInt64 offset, char * to, size_t size) override
    {
        readExact(fd, path, offset, to, size);
    }

private:
    int fd;
    const String & path;
    UInt64 file_size;
};

/// Reads the description of a compressed file. Returns nothing for a file that is not compressed.
std::optional<CompressedFileInfo> readCompressedFileInfo(IReadableFile & file, const String & path)
{
    UInt64 file_size = file.size();
    if (file_size < compressed_magic.size())
        return {};

    char magic[8];
    file.read(0, magic, sizeof(magic));
    if (std::string_view(magic, sizeof(magic)) != compressed_magic)
        return {};

    if (file_size < compressed_magic.size() + compressed_description_size)
        throw Exception(ErrorCodes::INCORRECT_DATA, "The compressed file {} is too short", path);

    char num_blocks_buf[8];
    file.read(file_size - 8, num_blocks_buf, sizeof(num_blocks_buf));
    UInt64 num_blocks = unalignedLoadLittleEndian<UInt64>(num_blocks_buf);
    if (num_blocks > (file_size - compressed_magic.size() - compressed_description_size) / 8)
        throw Exception(ErrorCodes::INCORRECT_DATA, "The compressed file {} has an incorrect number of blocks: {}", path, num_blocks);

    /// The end of the file: the description, the size and the codec of every block, the number of the blocks.
    /// The number of the blocks is what the file tells, and a file can tell any number that fits in its size
    /// (a file with holes takes no place for that), so the description is read and checked by itself first,
    /// and the memory for the blocks is taken as they are read and found to be right.
    UInt64 tail_offset = file_size - compressed_description_size - 8 * num_blocks;
    char description[compressed_description_size - 8];
    file.read(tail_offset, description, sizeof(description));

    CompressedFileInfo info;
    info.version = unalignedLoadLittleEndian<Int32>(description);
    UInt8 algorithm = static_cast<UInt8>(description[4]);
    info.params.level = static_cast<UInt8>(description[5]);
    info.uncompressed_size = unalignedLoadLittleEndian<UInt64>(description + 8);
    UInt64 compressed_size = unalignedLoadLittleEndian<UInt64>(description + 16);
    info.params.block_size = unalignedLoadLittleEndian<UInt64>(description + 24);

    if (algorithm & algorithm_encrypted_flag)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The file {} is encrypted, which is not supported", path);
    if (algorithm > static_cast<UInt8>(CompressionAlgorithm::ZSTD))
        throw Exception(ErrorCodes::INCORRECT_DATA, "The compressed file {} has an unknown codec: {}", path, static_cast<UInt32>(algorithm));
    info.params.algorithm = static_cast<CompressionAlgorithm>(algorithm);

    /// A block is read and decompressed as a whole, so its size is the memory that a query takes for every file that it reads.
    /// kdb+ writes the blocks of these sizes only, and so does ClickHouse.
    UInt64 block_size = info.params.block_size;
    if (!std::has_single_bit(block_size) || block_size < min_block_size || block_size > max_block_size)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "The compressed file {} has an incorrect size of a block: {}. It is a power of two from {} to {} in the files of kdb+",
            path, block_size, min_block_size, max_block_size);

    UInt64 expected_blocks = info.uncompressed_size / block_size + (info.uncompressed_size % block_size ? 1 : 0);
    if (expected_blocks != num_blocks)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "The compressed file {} has {} blocks, while its content of {} bytes takes {} blocks of {} bytes",
            path, num_blocks, info.uncompressed_size, expected_blocks, block_size);

    /// The blocks take the file from its first bytes to its description.
    if (compressed_size != tail_offset)
        throw Exception(ErrorCodes::INCORRECT_DATA, "The sizes of blocks of the compressed file {} do not match the size of the file", path);

    constexpr UInt64 blocks_in_portion = 8192;
    PODArray<char> portion;
    UInt64 offset = compressed_magic.size();
    for (UInt64 first = 0; first < num_blocks; first += blocks_in_portion)
    {
        size_t blocks_to_read = std::min(blocks_in_portion, num_blocks - first);
        portion.resize(8 * blocks_to_read);
        file.read(tail_offset + sizeof(description) + 8 * first, portion.data(), portion.size());
        for (size_t i = 0; i < blocks_to_read; ++i)
        {
            const char * entry = portion.data() + 8 * i;
            CompressedBlock block;
            block.offset = offset;
            block.size = unalignedLoadLittleEndian<UInt32>(entry);
            block.algorithm = unalignedLoadLittleEndian<UInt32>(entry + 4);
            if (block.algorithm & algorithm_encrypted_flag)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The file {} is encrypted, which is not supported", path);
            /// Every block has content, and no codec keeps it in no bytes.
            if (!block.size)
                throw Exception(ErrorCodes::INCORRECT_DATA, "The block {} of the compressed file {} is empty", first + i, path);
            /// A block is read as a whole before it is decompressed, so its size is memory, and it is what the file tells.
            /// No codec makes a block twice as large as its content, and a block that a codec does not make smaller
            /// is stored as it is by kdb+ and by ClickHouse.
            if (block.size > 2 * block_size)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "The block {} of the compressed file {} has {} bytes, while the content of a block is {} bytes: "
                    "no codec makes a block that much larger",
                    first + i, path, block.size, block_size);
            offset += block.size;
            if (offset > tail_offset)
                throw Exception(ErrorCodes::INCORRECT_DATA, "The blocks of the compressed file {} do not fit in the file", path);
            info.blocks.push_back(block);
        }
    }

    if (offset != tail_offset)
        throw Exception(ErrorCodes::INCORRECT_DATA, "The sizes of blocks of the compressed file {} do not match the size of the file", path);

    return info;
}

String serializeCompressedFileInfo(const CompressedFileInfo & info, UInt64 blocks_end)
{
    String tail(compressed_description_size + 8 * info.blocks.size(), '\0');
    char * pos = tail.data();
    /// kdb+ stamps the files of its own codec with 2 and the other ones with 3.
    Int32 version = info.params.algorithm == CompressionAlgorithm::QIPC ? 2 : 3;
    unalignedStoreLittleEndian<Int32>(pos, version);
    pos[4] = static_cast<char>(info.params.algorithm);
    pos[5] = static_cast<char>(info.params.level);
    unalignedStoreLittleEndian<UInt64>(pos + 8, info.uncompressed_size);
    unalignedStoreLittleEndian<UInt64>(pos + 16, blocks_end);
    unalignedStoreLittleEndian<UInt64>(pos + 24, info.params.block_size);
    pos += 32;
    for (const auto & block : info.blocks)
    {
        unalignedStoreLittleEndian<UInt32>(pos, block.size);
        unalignedStoreLittleEndian<UInt32>(pos + 4, block.algorithm);
        pos += 8;
    }
    unalignedStoreLittleEndian<UInt64>(pos, info.blocks.size());
    return tail;
}

/// The compression of the kdb+ IPC protocol: a byte of flags for every eight items, where an item is
/// either a byte or a reference to a place where the same two bytes were seen, with the number of bytes that also repeat after them.
/// The positions are counted from the start of the message, and the content follows its header of 8 bytes.
void decompressQIPC(const char * src, size_t src_size, char * out, size_t out_size, const String & path)
{
    auto malformed = [&]()
    {
        return Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress a block of the file {}: the data is malformed", path);
    };

    const auto * in = reinterpret_cast<const UInt8 *>(src);
    auto * dst = reinterpret_cast<UInt8 *>(out);
    size_t total = out_size + ipc_header_size;

    size_t table[256] = {};
    size_t d = 0;
    size_t s = ipc_header_size;
    size_t p = s;
    UInt32 flags = 0;
    UInt32 bit = 0;

    while (s < total)
    {
        if (bit == 0)
        {
            if (d >= src_size)
                throw malformed();
            flags = in[d++];
            bit = 1;
        }

        size_t extra = 0;
        bool is_reference = flags & bit;
        if (is_reference)
        {
            if (d + 2 > src_size)
                throw malformed();
            size_t r = table[in[d++]];
            extra = in[d++];
            if (r < ipc_header_size || r + 1 >= s || extra + 2 > total - s)
                throw malformed();
            dst[s - ipc_header_size] = dst[r - ipc_header_size];
            dst[s + 1 - ipc_header_size] = dst[r + 1 - ipc_header_size];
            s += 2;
            r += 2;
            for (size_t m = 0; m < extra; ++m)
                dst[s + m - ipc_header_size] = dst[r + m - ipc_header_size];
        }
        else
        {
            if (d >= src_size)
                throw malformed();
            dst[s - ipc_header_size] = in[d++];
            ++s;
        }

        while (p + 1 < s)
        {
            table[dst[p - ipc_header_size] ^ dst[p + 1 - ipc_header_size]] = p;
            ++p;
        }

        if (is_reference)
        {
            s += extra;
            p = s;
        }

        bit <<= 1;
        if (bit == 256)
            bit = 0;
    }
}

/// Returns the size of the compressed message in `out`, or 0 if the message does not get twice as small:
/// kdb+ leaves such a message as it is.
size_t compressQIPC(const char * src, size_t src_size, PODArray<char> & out)
{
    size_t total = src_size + ipc_header_size;
    if (total <= ipc_min_size_to_compress)
        return 0;

    size_t capacity = total / 2;
    out.resize(capacity);
    auto * dst = reinterpret_cast<UInt8 *>(out.data());
    auto at = [&](size_t pos) { return static_cast<UInt8>(src[pos - ipc_header_size]); };

    /// The header: little endian, the flag of compression; the size of the compressed message is filled in the end.
    dst[0] = 1;
    dst[1] = 0;
    dst[2] = 1;
    dst[3] = 0;
    unalignedStoreLittleEndian<UInt32>(dst + 8, static_cast<UInt32>(total));

    size_t table[256] = {};
    size_t flags_pos = ipc_compressed_header_size;
    size_t d = ipc_compressed_header_size;
    size_t s = ipc_header_size;
    size_t p = 0;
    size_t pending_pos = 0;
    UInt32 pending_hash = 0;
    UInt32 hash = 0;
    UInt32 flags = 0;
    UInt32 bit = 0;

    for (; s < total; bit = (bit << 1) & 0xFF)
    {
        if (bit == 0)
        {
            if (d + 17 > capacity)
                return 0;
            bit = 1;
            dst[flags_pos] = static_cast<UInt8>(flags);
            flags_pos = d++;
            flags = 0;
        }

        bool literal = true;
        if (s + 3 <= total)
        {
            hash = at(s) ^ at(s + 1);
            p = table[hash];
            literal = p == 0 || at(s) != at(p);
        }

        /// The place of the previous byte is remembered only now: the other side does not know its pair of bytes earlier.
        if (pending_pos)
        {
            table[pending_hash] = pending_pos;
            pending_pos = 0;
        }

        if (literal)
        {
            pending_hash = hash;
            pending_pos = s;
            dst[d++] = at(s++);
        }
        else
        {
            table[hash] = s;
            flags |= bit;
            p += 2;
            s += 2;
            size_t start = s;
            size_t limit = std::min(s + 255, total);
            while (at(p) == at(s))
            {
                ++s;
                if (s >= limit)
                    break;
                ++p;
            }
            dst[d++] = static_cast<UInt8>(hash);
            dst[d++] = static_cast<UInt8>(s - start);
        }
    }

    dst[flags_pos] = static_cast<UInt8>(flags);
    unalignedStoreLittleEndian<UInt32>(dst + 4, static_cast<UInt32>(d));
    return d;
}

}


void readFileExact(int fd, const String & path, UInt64 offset, char * to, size_t size)
{
    readExact(fd, path, offset, to, size);
}

void writeFileExact(int fd, const String & path, UInt64 offset, const char * from, size_t size)
{
    writeExact(fd, path, offset, from, size);
}

UInt64 getSizeOfRegularFile(int fd, const String & path)
{
    return getRegularFileSize(fd, path);
}

bool hasCompressedFileMagic(std::string_view content)
{
    return content.starts_with(compressed_magic);
}

CompressionAlgorithm parseCompressionAlgorithm(const String & name)
{
    if (name == "none")
        return CompressionAlgorithm::None;
    if (name == "q")
        return CompressionAlgorithm::QIPC;
    if (name == "gzip")
        return CompressionAlgorithm::GZip;
    if (name == "snappy")
        return CompressionAlgorithm::Snappy;
    if (name == "lz4")
        return CompressionAlgorithm::LZ4;
    if (name == "zstd")
        return CompressionAlgorithm::ZSTD;
    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "Unknown compression method of kdb+ files: '{}'. The methods are 'none', 'q', 'gzip', 'snappy', 'lz4' and 'zstd'", name);
}

void validateCompressionParams(CompressionParams & params)
{
    if (params.algorithm == CompressionAlgorithm::None)
        return;

    if (!std::has_single_bit(params.block_size) || params.block_size < min_block_size || params.block_size > max_block_size)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The size of a block of a compressed kdb+ file must be a power of two from {} to {}, got {}",
            min_block_size, max_block_size, params.block_size);

    UInt8 max_level = 0;
    UInt8 default_level = 0;
    switch (params.algorithm)
    {
        case CompressionAlgorithm::None:
        case CompressionAlgorithm::QIPC:
        case CompressionAlgorithm::Snappy:
            break;
        case CompressionAlgorithm::GZip:
            max_level = 9;
            default_level = 6;
            break;
        case CompressionAlgorithm::LZ4:
            max_level = 16;
            default_level = 9;
            break;
        case CompressionAlgorithm::ZSTD:
            max_level = 22;
            default_level = 3;
            break;
    }

    if (params.level > max_level)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The compression level {} is too high for this compression method of kdb+ files: the maximum is {}",
            static_cast<UInt32>(params.level), static_cast<UInt32>(max_level));
    if (params.level == 0)
        params.level = default_level;

#if !USE_SNAPPY
    if (params.algorithm == CompressionAlgorithm::Snappy)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "ClickHouse was built without Snappy");
#endif
}

void decompressBlock(UInt32 algorithm, const char * src, size_t src_size, char * out, size_t uncompressed_size, const String & path)
{
    auto malformed = [&]()
    {
        return Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress a block of the file {}: the data is malformed", path);
    };

    switch (algorithm)
    {
        case static_cast<UInt32>(CompressionAlgorithm::None):
        {
            if (src_size != uncompressed_size)
                throw malformed();
            memcpy(out, src, src_size);
            return;
        }
        case static_cast<UInt32>(CompressionAlgorithm::QIPC):
        {
            /// The block is a whole compressed message: the header, the size of the message before compression, the data.
            if (src_size < ipc_compressed_header_size || src[0] != 1 || src[2] != 1
                || unalignedLoadLittleEndian<UInt32>(src + 4) != src_size
                || unalignedLoadLittleEndian<UInt32>(src + 8) != uncompressed_size + ipc_header_size)
                throw malformed();
            decompressQIPC(src + ipc_compressed_header_size, src_size - ipc_compressed_header_size, out, uncompressed_size, path);
            return;
        }
        case static_cast<UInt32>(CompressionAlgorithm::GZip):
        {
            DeflateOneShot::decompress(CompressionMethod::Zlib, src, src_size, out, uncompressed_size);
            return;
        }
        case static_cast<UInt32>(CompressionAlgorithm::Snappy):
        {
#if USE_SNAPPY
            size_t size = 0;
            if (!snappy::GetUncompressedLength(src, src_size, &size) || size != uncompressed_size
                || !snappy::RawUncompress(src, src_size, out))
                throw malformed();
            return;
#else
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "The file {} is compressed with Snappy, and ClickHouse was built without it", path);
#endif
        }
        case static_cast<UInt32>(CompressionAlgorithm::LZ4):
        {
            if (src_size > static_cast<size_t>(LZ4_MAX_INPUT_SIZE) || uncompressed_size > static_cast<size_t>(LZ4_MAX_INPUT_SIZE))
                throw malformed();
            int res = LZ4_decompress_safe(src, out, static_cast<int>(src_size), static_cast<int>(uncompressed_size));
            if (res < 0 || static_cast<size_t>(res) != uncompressed_size)
                throw malformed();
            return;
        }
        case static_cast<UInt32>(CompressionAlgorithm::ZSTD):
        {
            size_t res = ZSTD_decompress(out, uncompressed_size, src, src_size);
            if (ZSTD_isError(res) || res != uncompressed_size)
                throw malformed();
            return;
        }
        default:
            throw Exception(ErrorCodes::INCORRECT_DATA, "A block of the file {} has an unknown codec: {}", path, algorithm);
    }
}

bool compressBlock(const CompressionParams & params, const char * src, size_t src_size, PODArray<char> & out)
{
    size_t compressed_size = 0;
    switch (params.algorithm)
    {
        case CompressionAlgorithm::None:
            return false;
        case CompressionAlgorithm::QIPC:
        {
            compressed_size = compressQIPC(src, src_size, out);
            if (!compressed_size)
                return false;
            break;
        }
        case CompressionAlgorithm::GZip:
        {
            out.resize(DeflateOneShot::compressBound(CompressionMethod::Zlib, src_size));
            compressed_size = DeflateOneShot::compress(CompressionMethod::Zlib, params.level, src, src_size, out.data(), out.size());
            break;
        }
        case CompressionAlgorithm::Snappy:
        {
#if USE_SNAPPY
            out.resize(snappy::MaxCompressedLength(src_size));
            snappy::RawCompress(src, src_size, out.data(), &compressed_size);
            break;
#else
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "ClickHouse was built without Snappy");
#endif
        }
        case CompressionAlgorithm::LZ4:
        {
            int bound = LZ4_compressBound(static_cast<int>(src_size));
            out.resize(bound);
            int res = LZ4_compress_HC(src, out.data(), static_cast<int>(src_size), bound, params.level);
            if (res <= 0)
                throw Exception(ErrorCodes::CANNOT_COMPRESS, "Cannot compress a block with LZ4");
            compressed_size = res;
            break;
        }
        case CompressionAlgorithm::ZSTD:
        {
            out.resize(ZSTD_compressBound(src_size));
            /// kdb+ also writes with the negative levels of ZSTD, and the level is one byte in a file.
            compressed_size = ZSTD_compress(out.data(), out.size(), src, src_size, static_cast<Int8>(params.level));
            if (ZSTD_isError(compressed_size))
                throw Exception(ErrorCodes::CANNOT_COMPRESS, "Cannot compress a block with ZSTD: {}", ZSTD_getErrorName(compressed_size));
            break;
        }
    }

    if (compressed_size >= src_size)
        return false;
    out.resize(compressed_size);
    return true;
}


FileReader::FileReader(const IFiles & files, const String & path_) : path(path_), file(files.open(path_))
{
    file_size = file->size();
    compressed = readCompressedFileInfo(*file, path);
    content_size = compressed ? compressed->uncompressed_size : file_size;
}

FileReader::~FileReader() = default;

void FileReader::checkRange(UInt64 offset, size_t size) const
{
    if (offset > content_size || size > content_size - offset)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "The file {} is too short: it has {} bytes, and {} bytes are expected at the offset {}",
            path, content_size, size, offset);
}

void FileReader::readFromFile(UInt64 offset, char * to, size_t size)
{
    file->read(offset, to, size);
}

void FileReader::refreshSize()
{
    if (compressed)
        return;

    file->refreshSize();
    file_size = file->size();
    content_size = file_size;
    /// The pages have the bytes of the file up to its previous size.
    for (auto & page : pages)
        page.size = 0;
}

size_t FileReader::blockContentSize(size_t index) const
{
    UInt64 block_size = compressed->params.block_size;
    return std::min<UInt64>(block_size, content_size - index * block_size);
}

void FileReader::loadBlock(size_t index, char * to)
{
    const auto & block = compressed->blocks[index];
    compressed_buffer.resize(block.size);
    readFromFile(block.offset, compressed_buffer.data(), block.size);
    decompressBlock(block.algorithm, compressed_buffer.data(), block.size, to, blockContentSize(index), path);
}

UInt64 FileReader::pageSize() const
{
    return compressed ? compressed->params.block_size : plain_page_size;
}

FileReader::Page & FileReader::getPage(UInt64 page_offset)
{
    ++use_counter;

    Page * victim = pages.data();
    for (auto & page : pages)
    {
        if (page.size && page.offset == page_offset)
        {
            page.last_used = use_counter;
            return page;
        }
        if (page.last_used < victim->last_used)
            victim = &page;
    }

    UInt64 page_size = pageSize();
    size_t page_content_size = std::min(page_size, content_size - page_offset);

    victim->size = 0;
    victim->data.resize(page_content_size);
    if (compressed)
        loadBlock(page_offset / page_size, victim->data.data());
    else
        readFromFile(page_offset, victim->data.data(), page_content_size);
    victim->offset = page_offset;
    victim->size = page_content_size;
    victim->last_used = use_counter;
    return *victim;
}

void FileReader::read(UInt64 offset, char * to, size_t size)
{
    checkRange(offset, size);

    if (!compressed)
    {
        readFromFile(offset, to, size);
        return;
    }

    UInt64 block_size = compressed->params.block_size;
    while (size)
    {
        size_t index = offset / block_size;
        size_t offset_in_block = offset % block_size;
        size_t block_content_size = blockContentSize(index);
        size_t part = std::min(size, block_content_size - offset_in_block);

        if (offset_in_block == 0 && part == block_content_size)
        {
            /// A whole block is decompressed right to the destination.
            loadBlock(index, to);
        }
        else
        {
            const Page & page = getPage(index * block_size);
            memcpy(to, page.data.data() + offset_in_block, part);
        }

        to += part;
        offset += part;
        size -= part;
    }
}

void FileReader::readTo(PODArray<char> & to, UInt64 offset, size_t size)
{
    checkRange(offset, size);
    to.clear();

    if (!compressed)
    {
        /// The file has these bytes.
        to.resize(size);
        readFromFile(offset, to.data(), size);
        return;
    }

    UInt64 block_size = compressed->params.block_size;
    while (size)
    {
        size_t part = std::min<UInt64>(size, block_size - offset % block_size);
        size_t old_size = to.size();
        to.resize(old_size + part);
        read(offset, to.data() + old_size, part);
        offset += part;
        size -= part;
    }
}

const char * FileReader::view(UInt64 offset, size_t size)
{
    checkRange(offset, size);
    if (!size)
        return "";

    UInt64 page_size = pageSize();
    UInt64 page_offset = offset - offset % page_size;
    if (size <= page_size - (offset - page_offset))
    {
        const Page & page = getPage(page_offset);
        return page.data.data() + (offset - page_offset);
    }

    /// The range lies in more than one page.
    readTo(scratch, offset, size);
    return scratch.data();
}

std::string_view FileReader::viewUpTo(UInt64 offset, size_t max_size)
{
    if (offset >= content_size)
        return {};
    size_t size = std::min<UInt64>(max_size, content_size - offset);
    return {view(offset, size), size};
}


FileWriter::FileWriter(const String & path_) : path(path_)
{
    fd = platformOpenFile(path, O_RDWR | O_CLOEXEC | open_without_waiting);
    if (fd < 0)
        ErrnoException::throwFromPath(
            errno == ENOENT ? ErrorCodes::FILE_DOESNT_EXIST : ErrorCodes::CANNOT_OPEN_FILE, path, "Cannot open file {}", path);

    try
    {
        original_file_size = getRegularFileSize(fd, path);
        {
            DescriptorFile file(fd, path, original_file_size);
            compressed = readCompressedFileInfo(file, path);
        }

        if (!compressed)
        {
            content_size = original_file_size;
            write_offset = original_file_size;
            return;
        }

        content_size = compressed->uncompressed_size;
        UInt64 block_size = compressed->params.block_size;
        size_t last_block_content_size = content_size % block_size;

        write_offset = compressed_magic.size();
        if (!compressed->blocks.empty())
            write_offset = compressed->blocks.back().offset + compressed->blocks.back().size;

        if (last_block_content_size)
        {
            /// The last block is not full: it is going to be written again together with what is appended.
            const auto block = compressed->blocks.back();
            PODArray<char> compressed_block(block.size);
            readExact(fd, path, block.offset, compressed_block.data(), block.size);
            pending.resize(last_block_content_size);
            decompressBlock(block.algorithm, compressed_block.data(), block.size, pending.data(), last_block_content_size, path);
            compressed->blocks.pop_back();
            write_offset = block.offset;
        }

        original_tail_offset = write_offset;
        original_tail.resize(original_file_size - write_offset);
        readExact(fd, path, write_offset, original_tail.data(), original_tail.size());
    }
    catch (...)
    {
        closeNoThrow(fd);
        throw;
    }
}

FileWriter::FileWriter(const String & path_, const CompressionParams & params, bool replace)
    : path(path_), created(!replace), fresh_content(true)
{
    if (replace)
    {
        fd = platformOpenFile(path, O_RDWR | O_CLOEXEC | open_without_waiting);
        if (fd < 0)
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_OPEN_FILE, path, "Cannot open file {}", path);
    }
    else
    {
        fd = platformOpenFile(path, O_RDWR | O_CLOEXEC | O_CREAT | O_EXCL, 0666);
        if (fd < 0)
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_CREATE_FILE, path, "Cannot create file {}", path);
    }

    try
    {
        if (replace)
        {
            original_file_size = getRegularFileSize(fd, path);
            original_tail.resize(original_file_size);
            readExact(fd, path, 0, original_tail.data(), original_tail.size());
        }

        if (params.algorithm != CompressionAlgorithm::None)
        {
            compressed.emplace();
            compressed->params = params;
            write_offset = compressed_magic.size();
        }
    }
    catch (...)
    {
        closeNoThrow(fd);
        throw;
    }
}

FileWriter::~FileWriter()
{
    if (!finished && !undone)
        undo();
    closeNoThrow(fd);
}

void FileWriter::writeToFile(UInt64 offset, const char * data, size_t size) const
{
    writeExact(fd, path, offset, data, size);
}

void FileWriter::truncateFile(UInt64 size) const
{
    if (0 != ::ftruncate(fd, static_cast<off_t>(size)))
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_TRUNCATE_FILE, path, "Cannot truncate file {}", path);
}

void FileWriter::append(const char * data, size_t size)
{
    if (finished)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot append to the file {} after it is written", path);
    pending.insert(data, data + size);
    content_size += size;
}

void FileWriter::overwrite(UInt64 offset, const char * data, size_t size)
{
    if (compressed)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Cannot append to the compressed file {}: its header has to be modified, and that is not supported for compressed files", path);
    if (fresh_content || finished || offset + size > original_file_size)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot overwrite {} bytes at the offset {} of the file {}", size, offset, path);

    Overwritten saved;
    saved.offset = offset;
    saved.bytes.resize(size);
    readExact(fd, path, offset, saved.bytes.data(), size);
    overwritten.push_back(std::move(saved));

    if (index_removal)
    {
        Overwritten deferred;
        deferred.offset = offset;
        deferred.bytes.assign(data, size);
        deferred_overwrites.push_back(std::move(deferred));
        return;
    }
    writeToFile(offset, data, size);
}

void FileWriter::removeIndex(UInt64 new_size, UInt64 attribute_offset)
{
    if (compressed)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Cannot append to the compressed file {}: its index has to be removed, and that is not supported for compressed files", path);
    if (fresh_content || finished || index_removal || !pending.empty() || !overwritten.empty()
        || new_size > original_file_size || attribute_offset >= new_size)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot remove the index of the file {} after {} bytes", path, new_size);

    index_removal = IndexRemoval{new_size, attribute_offset};
    content_size = new_size;
    write_offset = new_size;
}

void FileWriter::finish()
{
    if (finished)
        return;
    finished = true;

    if (index_removal)
    {
        /// The index goes first. A file that still has the attribute and ends where its rows end is not taken for another
        /// table: the header tells the number of the rows, and a query that looks for the index of `p#` or `g#` fails.
        /// A file without the attribute and with the index would be read: its rows go up to the end of the file,
        /// so the bytes of the index would be rows. If the index cannot be removed, the file stays as it was.
        truncateFile(index_removal->new_size);
        /// The index is not kept, so this is what `undo` brings the file back to, and the attribute goes in any case.
        original_file_size = index_removal->new_size;
        original_tail_offset = index_removal->new_size;
        attribute_to_remove = index_removal->attribute_offset;
        removeAttributeOfRemovedIndex();

        /// The header is changed after that: see `overwrite`. A file without the attribute is read up to its end,
        /// whatever number of rows its header has.
        for (const auto & bytes : deferred_overwrites)
            writeToFile(bytes.offset, bytes.bytes.data(), bytes.bytes.size());
        deferred_overwrites.clear();
    }

    if (!compressed)
    {
        writeToFile(write_offset, pending.data(), pending.size());
        if (fresh_content)
            truncateFile(write_offset + pending.size());
        return;
    }

    if (fresh_content)
        writeToFile(0, compressed_magic.data(), compressed_magic.size());

    UInt64 block_size = compressed->params.block_size;
    UInt64 offset = write_offset;
    PODArray<char> compressed_block;
    for (size_t pos = 0; pos < pending.size(); pos += block_size)
    {
        size_t size = std::min<UInt64>(block_size, pending.size() - pos);
        CompressedBlock block;
        block.offset = offset;
        if (compressBlock(compressed->params, pending.data() + pos, size, compressed_block))
        {
            block.size = static_cast<UInt32>(compressed_block.size());
            block.algorithm = static_cast<UInt32>(compressed->params.algorithm);
            writeToFile(offset, compressed_block.data(), compressed_block.size());
        }
        else
        {
            block.size = static_cast<UInt32>(size);
            block.algorithm = static_cast<UInt32>(CompressionAlgorithm::None);
            writeToFile(offset, pending.data() + pos, size);
        }
        offset += block.size;
        compressed->blocks.push_back(block);
    }

    compressed->uncompressed_size = content_size;
    String tail = serializeCompressedFileInfo(*compressed, offset);
    writeToFile(offset, tail.data(), tail.size());
    truncateFile(offset + tail.size());
}

void FileWriter::removeAttributeOfRemovedIndex()
{
    if (!attribute_to_remove)
        return;
    char no_attribute = 0;
    writeToFile(*attribute_to_remove, &no_attribute, 1);
    attribute_to_remove.reset();
}

void FileWriter::undo()
{
    undone = true;
    try
    {
        if (created)
        {
            closeNoThrow(fd);
            if (0 != platformUnlink(path) && errno != ENOENT)
                ErrnoException::throwFromPath(ErrorCodes::CANNOT_CLOSE_FILE, path, "Cannot remove file {}", path);
            return;
        }

        /// In the reverse order: if some bytes were replaced twice, the first of the saved values is the original one.
        for (size_t i = overwritten.size(); i > 0; --i)
            writeToFile(overwritten[i - 1].offset, overwritten[i - 1].bytes.data(), overwritten[i - 1].bytes.size());
        overwritten.clear();

        if (finished)
        {
            if (!original_tail.empty())
                writeToFile(original_tail_offset, original_tail.data(), original_tail.size());
            truncateFile(original_file_size);
        }

        /// The index of the attribute is not there any more, whatever is brought back: the attribute goes as well.
        /// It is the last thing to do here: if it cannot be done, the rest is brought back already.
        removeAttributeOfRemovedIndex();
    }
    catch (...)
    {
        tryLogCurrentException(getLogger("KDB"), "Cannot bring the file " + path + " back after a failed INSERT");
    }
}

}

}
