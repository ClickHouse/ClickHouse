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
#include <optional>
#include <vector>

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

/// Each `PFor` block of 128 64-bit values takes 2 + 1024 bytes, so the fourth one ends 8 bytes after the payload.
TEST(DiskSetBlockFormat, OffsetsPastPayloadBuffer)
{
    String payload(4096, '\0');
    for (size_t position : {0, 1026, 2052, 3078})
        payload[position] = '\x40';
    EXPECT_EQ(decodeError(block(1, 4096, 4096, payload)), ErrorCodes::CORRUPTED_DATA);
}

namespace
{

struct SetOnDisk
{
    explicit SetOnDisk(const std::string & name)
        : disk(createDisk(name))
    {
        auto tmp_data = std::make_shared<TemporaryDataOnDiskScope>(
            TemporaryDataOnDiskSettings{}, std::make_shared<SingleDiskVolume>("temporary", disk));
        set.emplace(tmp_data, /*min_free_disk_space=*/ 0, /*expected_keys=*/ 100, /*max_bytes_for_bloom_filter=*/ 0,
            /*max_bytes_for_cache=*/ 1 << 20);
        std::vector<UInt64> keys;
        for (UInt64 i = 0; i < 100; ++i)
            keys.push_back(3 * i);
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

String readFile(const std::filesystem::path & path)
{
    std::ifstream in(path, std::ios::binary);
    return String(std::istreambuf_iterator<char>(in), {});
}

/// The file of a set holds one frame per block: a checksum of 16 bytes, the header of the codec, then the block.
constexpr size_t checksum_bytes = 16;
constexpr size_t frame_header_bytes = checksum_bytes + 9;
constexpr size_t block_header_bytes = 9;

CityHash_v1_0_2::uint128 frameChecksum(const String & frame)
{
    return CityHash_v1_0_2::CityHash128(frame.data() + checksum_bytes, frame.size() - checksum_bytes);
}

}

/// A block whose header declares more bytes than its frame holds, in a file whose checksum matches.
TEST(DiskSetBlockFormat, FrameShorterThanBody)
{
    SetOnDisk tampered("disk_set_tampered");
    SetOnDisk intact("disk_set_intact");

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

    CityHash_v1_0_2::uint128 stored(0, 0);
    ReadBufferFromString checksum_in(frame);
    readBinaryLittleEndian(stored.low64, checksum_in);
    readBinaryLittleEndian(stored.high64, checksum_in);
    ASSERT_EQ(frameChecksum(frame), stored);

    body_bytes += 16;
    WriteBufferFromOwnString patch;
    writeBinaryLittleEndian(body_bytes, patch);
    patch.finalize();
    frame.replace(frame_header_bytes + 5, sizeof(body_bytes), patch.str());

    const auto checksum = frameChecksum(frame);
    WriteBufferFromOwnString checksum_out;
    writeBinaryLittleEndian(checksum.low64, checksum_out);
    writeBinaryLittleEndian(checksum.high64, checksum_out);
    checksum_out.finalize();
    frame.replace(0, checksum_bytes, checksum_out.str());

    {
        std::fstream out(path, std::ios::in | std::ios::out | std::ios::binary);
        out.write(frame.data(), frame.size());
        ASSERT_TRUE(out.good());
    }

    UInt8 found = 0;
    EXPECT_EQ(tampered.containsError(6, found), ErrorCodes::CORRUPTED_DATA);
    EXPECT_EQ(intact.containsError(6, found), 0);
    EXPECT_EQ(found, 1);
}
