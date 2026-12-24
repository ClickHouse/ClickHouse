#include <gtest/gtest.h>

#include <Columns/ColumnsNumber.h>
#include <Disks/SingleDiskVolume.h>
#include <Disks/tests/gtest_disk.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/DiskSet/BlockFormat.h>
#include <Interpreters/DiskSet/Impl.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Common/Exception.h>
#include <Common/HashTable/Hash.h>

#include <city.h>

#include <filesystem>
#include <fstream>
#include <memory>
#include <new>
#include <optional>
#include <stdexcept>
#include <vector>

#include <sys/mman.h>
#include <unistd.h>

using namespace DB;

namespace DB::ErrorCodes
{
extern const int CORRUPTED_DATA;
}

namespace
{

/// Returns the code of the exception that `f` throws, or 0 if it throws none.
template <typename F>
int errorCode(F && f)
{
    try
    {
        f();
    }
    catch (const Exception & e)
    {
        return e.code();
    }
    return 0;
}

/// The bytes of a block: the header that `Decoder::readHeader` reads, then `payload`.
String block(UInt8 layout, UInt32 key_count, std::optional<UInt32> body_bytes, const String & payload)
{
    WriteBufferFromOwnString out;
    writeBinaryLittleEndian(layout, out);
    writeBinaryLittleEndian(key_count, out);
    if (body_bytes)
        writeBinaryLittleEndian(*body_bytes, out);
    out.write(payload.data(), payload.size());
    out.finalize();
    return out.str();
}

template <typename Key>
class TestBlockSink : public DiskSetBlockFormat<Key>::BlockSink
{
public:
    WriteBuffer & startBlock(std::span<const Key> block_keys) override
    {
        buffers.push_back(std::make_unique<WriteBufferFromOwnString>());
        keys.emplace_back(block_keys.begin(), block_keys.end());
        return *buffers.back();
    }

    void finalize()
    {
        for (auto & buffer : buffers)
            buffer->finalize();
    }

    std::vector<std::unique_ptr<WriteBufferFromOwnString>> buffers;
    std::vector<std::vector<Key>> keys;
};

struct DecodedHeaders
{
    bool packed_with_payload = false;
    bool unpacked = false;
    bool packed_single_key = false;
};

template <typename Key>
void roundTrip(const std::vector<Key> & keys, DecodedHeaders & seen)
{
    using Format = DiskSetBlockFormat<Key>;
    TestBlockSink<Key> sink;
    typename Format::Encoder encoder;
    encoder.add(std::span<const Key>(keys), sink);
    encoder.finish(sink);
    sink.finalize();

    typename Format::Decoder decoder;
    std::vector<Key> decoded_keys;
    for (size_t i = 0; i < sink.buffers.size(); ++i)
    {
        ReadBufferFromString in(sink.buffers[i]->str());
        const DiskSetBlockHeader header = Format::Decoder::readHeader(in);
        const auto block_keys = decoder.decode(header, in, sink.keys[i].front());
        EXPECT_EQ(std::vector<Key>(block_keys.begin(), block_keys.end()), sink.keys[i]);
        EXPECT_TRUE(in.eof());
        decoded_keys.insert(decoded_keys.end(), block_keys.begin(), block_keys.end());

        seen.packed_with_payload |= header.packed && header.key_count > 1 && header.body_bytes > 0;
        seen.unpacked |= !header.packed;
        seen.packed_single_key |= header.packed && header.key_count == 1;
    }
    EXPECT_EQ(decoded_keys, keys);
}

template <typename Key>
void roundTripKeySets(Key wide_gap)
{
    DecodedHeaders seen;
    roundTrip<Key>({42}, seen);

    std::vector<Key> close_keys;
    Key key = 0;
    for (size_t i = 0; i < 20000; ++i)
    {
        key += static_cast<Key>(1 + intHash64(i) % 7 + (i % 50 == 0 ? (1 << 20) : 0));
        close_keys.push_back(key);
    }
    roundTrip<Key>(close_keys, seen);

    std::vector<Key> far_keys;
    key = 0;
    for (size_t i = 0; i < 3000; ++i)
    {
        key += static_cast<Key>(wide_gap + intHash64(i) % 1024);
        far_keys.push_back(key);
    }
    roundTrip<Key>(far_keys, seen);

    ASSERT_TRUE(seen.packed_with_payload);
    ASSERT_TRUE(seen.unpacked);
    ASSERT_TRUE(seen.packed_single_key);
}

int readHeaderError(const String & bytes)
{
    return errorCode(
        [&]
        {
            ReadBufferFromString in(bytes);
            DiskSetBlockFormat<UInt64>::Decoder::readHeader(in);
        });
}

int decodeError(const String & bytes)
{
    ReadBufferFromString in(bytes);
    const DiskSetBlockHeader header = DiskSetBlockFormat<UInt64>::Decoder::readHeader(in);
    auto decoder = std::make_unique<DiskSetBlockFormat<UInt64>::Decoder>();
    return errorCode([&] { decoder->decode(header, in, 0); });
}

/// A `Decoder` that ends right before a page without access, so a read past the end of its `payload` crashes
/// instead of reading the bytes that follow it.
class DecoderBeforeGuardPage
{
public:
    using Decoder = DiskSetBlockFormat<UInt64>::Decoder;

    DecoderBeforeGuardPage()
    {
        const size_t page = static_cast<size_t>(::sysconf(_SC_PAGESIZE));
        size = (sizeof(Decoder) + page - 1) / page * page + page; /// The pages of the decoder, then the guard page
        memory = ::mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        if (memory == MAP_FAILED)
            throw std::runtime_error("mmap failed");
        char * guard = static_cast<char *>(memory) + size - page;
        if (::mprotect(guard, page, PROT_NONE) != 0)
        {
            ::munmap(memory, size);
            throw std::runtime_error("mprotect failed");
        }
        decoder = new (guard - sizeof(Decoder)) Decoder;
    }

    DecoderBeforeGuardPage(const DecoderBeforeGuardPage &) = delete;
    DecoderBeforeGuardPage & operator=(const DecoderBeforeGuardPage &) = delete;

    ~DecoderBeforeGuardPage()
    {
        decoder->~Decoder();
        ::munmap(memory, size);
    }

    Decoder & get() { return *decoder; }

private:
    size_t size = 0;
    void * memory = nullptr;
    Decoder * decoder = nullptr;
};

}

TEST(DiskSetBlockFormat, RoundTrip)
{
    roundTripKeySets<UInt32>(1 << 20);
    roundTripKeySets<UInt64>(1ULL << 40);
}

TEST(DiskSetBlockFormat, PayloadOverBlockBytes)
{
    EXPECT_EQ(readHeaderError(block(1, 2, 8192, String(8192, '\0'))), ErrorCodes::CORRUPTED_DATA);
}

TEST(DiskSetBlockFormat, PayloadOneOverBlockBytes)
{
    EXPECT_EQ(readHeaderError(block(1, 2, 4097, String(4097, '\0'))), ErrorCodes::CORRUPTED_DATA);
}

TEST(DiskSetBlockFormat, PackedNoKeys)
{
    EXPECT_EQ(readHeaderError(block(1, 0, 0, "")), ErrorCodes::CORRUPTED_DATA);
}

TEST(DiskSetBlockFormat, PackedTooManyKeys)
{
    EXPECT_EQ(readHeaderError(block(1, 4097, 0, "")), ErrorCodes::CORRUPTED_DATA);
}

TEST(DiskSetBlockFormat, UnpackedNoKeys)
{
    EXPECT_EQ(readHeaderError(block(0, 0, {}, "")), ErrorCodes::CORRUPTED_DATA);
}

TEST(DiskSetBlockFormat, UnpackedTooManyKeys)
{
    EXPECT_EQ(readHeaderError(block(0, 513, {}, String(513 * 8, '\0'))), ErrorCodes::CORRUPTED_DATA);
}

TEST(DiskSetBlockFormat, UnknownLayout)
{
    EXPECT_EQ(readHeaderError(block(2, 1, {}, String(8, '\0'))), ErrorCodes::CORRUPTED_DATA);
}

/// One `PFor` block of one 64-bit value takes 2 + 8 bytes.
TEST(DiskSetBlockFormat, PayloadShorterThanOffsets)
{
    EXPECT_EQ(decodeError(block(1, 2, 2, String("\x40\x00", 2))), ErrorCodes::CORRUPTED_DATA);
}

TEST(DiskSetBlockFormat, PayloadLongerThanOffsets)
{
    EXPECT_EQ(decodeError(block(1, 1, 3, String(3, '\0'))), ErrorCodes::CORRUPTED_DATA);
}

TEST(DiskSetBlockFormat, EmptyPayloadForOffsets)
{
    EXPECT_EQ(decodeError(block(1, 5, 0, "")), ErrorCodes::CORRUPTED_DATA);
}

/// The offsets of 1025 keys take 8 `PFor` blocks of 128 64-bit values: 3 of width 64 (2 + 1024 bytes each), one
/// of width 63 (2 + 1008), 3 of width 0 (2 each), and a last one of width 64 that starts 2 bytes before the end
/// of the payload, so it needs 1024 bytes after it.
TEST(DiskSetBlockFormat, OffsetsPastPayloadBuffer)
{
    String payload(4096, '\0');
    payload[0] = payload[1026] = payload[2052] = payload[4094] = '\x40';
    payload[3078] = '\x3f';
    const String bytes = block(1, 1025, 4096, payload);

    DecoderBeforeGuardPage decoder;
    ReadBufferFromString in(bytes);
    const DiskSetBlockHeader header = DiskSetBlockFormat<UInt64>::Decoder::readHeader(in);
    EXPECT_EQ(errorCode([&] { decoder.get().decode(header, in, 0); }), ErrorCodes::CORRUPTED_DATA);
}

/// The offsets of 3 keys in one `PFor` block of width 64. The residual of the first offset is the largest `UInt64`, so its
/// gap overflows to zero, and the second key repeats the first one.
TEST(DiskSetBlockFormat, OffsetsNotIncreasing)
{
    String payload("\x40\x00", 2);
    payload += String(8, '\xff');
    payload += String(8, '\0');
    EXPECT_EQ(decodeError(block(1, 3, static_cast<UInt32>(payload.size()), payload)), ErrorCodes::CORRUPTED_DATA);
}

namespace
{

struct SetOnDisk
{
    SetOnDisk(const std::string & name, const std::vector<UInt64> & keys, size_t max_bytes_for_cache)
        : disk(createDisk(name))
    {
        auto tmp_data = std::make_shared<TemporaryDataOnDiskScope>(
            TemporaryDataOnDiskSettings{}, std::make_shared<SingleDiskVolume>("temporary", disk));
        set.emplace(tmp_data, /*min_free_disk_space=*/ 0, /*expected_keys=*/ keys.size(), /*max_bytes_for_bloom_filter=*/ 0,
            max_bytes_for_cache);
        set->add(keys);
        set->finishWriting();
    }

    ~SetOnDisk()
    {
        set.reset();
        destroyDisk(disk);
    }

    [[nodiscard]] std::filesystem::path getFile() const
    {
        std::vector<std::filesystem::path> files;
        for (const auto & entry : std::filesystem::directory_iterator(disk->getPath()))
            if (entry.path().filename().string().starts_with("tmp"))
                files.push_back(entry.path());
        EXPECT_EQ(files.size(), 1);
        return files.empty() ? std::filesystem::path{} : files.front();
    }

    int containsError(UInt64 key, UInt8 & found) const
    {
        auto column = ColumnUInt64::create();
        column->insertValue(key);
        return errorCode([&] { set->containsBatch(*column, std::span<UInt8>(&found, 1)); });
    }

    DiskPtr disk;
    std::optional<DiskSetImpl<UInt64>> set;
};

/// 100 keys that fit in one block of packed gaps.
std::vector<UInt64> closeKeys()
{
    std::vector<UInt64> keys;
    for (UInt64 i = 0; i < 100; ++i)
        keys.push_back(3 * i);
    return keys;
}

/// Keys with gaps of about 2^40, as in `roundTripKeySets<UInt64>`, so that the first block holds them as they are.
std::vector<UInt64> farKeys(size_t count)
{
    std::vector<UInt64> keys;
    UInt64 key = 0;
    for (size_t i = 0; i < count; ++i)
    {
        key += (1ULL << 40) + intHash64(i) % 1024;
        keys.push_back(key);
    }
    return keys;
}

String readFile(const std::filesystem::path & path)
{
    std::ifstream in(path, std::ios::binary);
    return String(std::istreambuf_iterator<char>(in), {});
}

bool writeFile(const std::filesystem::path & path, const String & file)
{
    std::fstream out(path, std::ios::in | std::ios::out | std::ios::binary);
    out.write(file.data(), file.size());
    return out.good();
}

/// The file of a set holds one frame per block: a checksum of 16 bytes, the header of the codec, then the block.
constexpr size_t checksum_bytes = 16;
constexpr size_t frame_header_bytes = checksum_bytes + 9;
constexpr size_t block_header_bytes = 9;

/// The checksum of the first frame of `file` as stored, and as computed over the frame up to `frame_end`.
CityHash_v1_0_2::uint128 storedChecksum(const String & file)
{
    CityHash_v1_0_2::uint128 stored(0, 0);
    ReadBufferFromString in(file);
    readBinaryLittleEndian(stored.low64, in);
    readBinaryLittleEndian(stored.high64, in);
    return stored;
}

CityHash_v1_0_2::uint128 frameChecksum(const String & file, size_t frame_end)
{
    return CityHash_v1_0_2::CityHash128(file.data() + checksum_bytes, frame_end - checksum_bytes);
}

void rewriteChecksum(String & file, size_t frame_end)
{
    const auto checksum = frameChecksum(file, frame_end);
    WriteBufferFromOwnString out;
    writeBinaryLittleEndian(checksum.low64, out);
    writeBinaryLittleEndian(checksum.high64, out);
    out.finalize();
    file.replace(0, checksum_bytes, out.str());
}

UInt32 readUInt32(const String & file, size_t offset)
{
    UInt32 value = 0;
    ReadBufferFromString in(std::string_view(file).substr(offset));
    readBinaryLittleEndian(value, in);
    return value;
}

void replaceUInt32(String & file, size_t offset, UInt32 value)
{
    WriteBufferFromOwnString out;
    writeBinaryLittleEndian(value, out);
    out.finalize();
    file.replace(offset, sizeof(value), out.str());
}

}

/// A block whose header declares more bytes than its frame holds, in a file whose checksum matches.
TEST(DiskSetBlockFormat, FrameShorterThanBody)
{
    SetOnDisk tampered("disk_set_tampered", closeKeys(), 1 << 20);
    SetOnDisk intact("disk_set_intact", closeKeys(), 1 << 20);

    const auto path = tampered.getFile();
    ASSERT_FALSE(path.empty());
    String frame = readFile(path);
    ASSERT_GT(frame.size(), frame_header_bytes + block_header_bytes);

    ReadBufferFromString header_in(std::string_view(frame).substr(frame_header_bytes));
    UInt8 layout = 0;
    UInt32 key_count = 0;
    UInt32 body_bytes = 0;
    readBinaryLittleEndian(layout, header_in);
    readBinaryLittleEndian(key_count, header_in);
    readBinaryLittleEndian(body_bytes, header_in);
    ASSERT_EQ(layout, 1);
    ASSERT_EQ(key_count, 100);
    ASSERT_EQ(frame.size(), frame_header_bytes + block_header_bytes + body_bytes);
    ASSERT_EQ(frameChecksum(frame, frame.size()), storedChecksum(frame));

    replaceUInt32(frame, frame_header_bytes + 5, body_bytes + 16);
    rewriteChecksum(frame, frame.size());
    ASSERT_TRUE(writeFile(path, frame));

    UInt8 found = 0;
    EXPECT_EQ(tampered.containsError(6, found), ErrorCodes::CORRUPTED_DATA);
    EXPECT_EQ(intact.containsError(6, found), 0);
    EXPECT_EQ(found, 1);
}

/// An unpacked block whose header declares fewer keys than its frame holds, in a file whose checksum matches,
/// read without a cache.
TEST(DiskSetBlockFormat, FrameLongerThanBody)
{
    const auto keys = farKeys(1000);
    SetOnDisk tampered("disk_set_unpacked_tampered", keys, 0);
    SetOnDisk intact("disk_set_unpacked_intact", keys, 0);

    const auto path = tampered.getFile();
    ASSERT_FALSE(path.empty());
    String file = readFile(path);
    ASSERT_GT(file.size(), frame_header_bytes + 5);

    /// The header of the codec holds its method, then the size of the frame with this header.
    const UInt32 compressed_bytes = readUInt32(file, checksum_bytes + 1);
    ASSERT_EQ(compressed_bytes, 9 + 5 + 512 * sizeof(UInt64));
    const size_t frame_end = checksum_bytes + compressed_bytes;
    ASSERT_LT(frame_end, file.size());
    ASSERT_EQ(static_cast<UInt8>(file[frame_header_bytes]), 0);
    ASSERT_EQ(readUInt32(file, frame_header_bytes + 1), 512);
    ASSERT_EQ(frameChecksum(file, frame_end), storedChecksum(file));

    replaceUInt32(file, frame_header_bytes + 1, 511);
    rewriteChecksum(file, frame_end);
    ASSERT_TRUE(writeFile(path, file));

    UInt8 found = 0;
    EXPECT_EQ(tampered.containsError(keys.front(), found), ErrorCodes::CORRUPTED_DATA);
    EXPECT_EQ(intact.containsError(keys.front(), found), 0);
    EXPECT_EQ(found, 1);
}
