#include <gtest/gtest.h>

#include <Columns/ColumnBLOB.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/Serializations/SerializationDetached.h>
#include <IO/ReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/VarInt.h>
#include <IO/WriteBufferFromString.h>
#include <Common/BitHelpers.h>
#include <Common/Exception.h>

#include <algorithm>
#include <string_view>
#include <vector>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int CANNOT_READ_ALL_DATA;
}

/// `SerializationDetached::deserializeBinaryBulk` reads a size and then that many bytes.
/// The size comes from the other server, so it must not be trusted:
/// the memory for the BLOB must grow with the bytes that really arrive.

namespace
{

constexpr size_t ROWS = 7;

/// The bytes that follow the BLOB in the stream. They belong to the next value and must stay unread.
constexpr std::string_view NEXT_VALUE = "next";

/// Gives the data in pieces of `step` bytes, like a connection that receives small packets.
class SmallBufferReader : public ReadBuffer
{
public:
    SmallBufferReader(String data_, size_t step_) : ReadBuffer(nullptr, 0), data(std::move(data_)), step(step_) {}

private:
    bool nextImpl() override
    {
        if (offset >= data.size())
            return false;
        const size_t size = std::min(step, data.size() - offset);
        working_buffer = Buffer(data.data() + offset, data.data() + offset + size);
        offset += size;
        return true;
    }

    String data;
    size_t offset = 0;
    size_t step;
};

struct Case
{
    std::string_view description;
    /// The size written in front of the payload.
    UInt64 declared_size;
    /// The bytes that really follow the size.
    String payload;
    /// How many bytes the reader gives at a time.
    size_t reader_step;
    /// 0 means: no exception, the BLOB is equal to the payload, and the next value is not read.
    int expected_error_code;
};

/// A payload where every position has a different neighbourhood, so a lost or repeated piece is seen.
String makePayload(size_t size)
{
    String payload(size, '\0');
    for (size_t i = 0; i < size; ++i)
        payload[i] = static_cast<char>('a' + (i * 7 + i / 26) % 26);
    return payload;
}

void runCase(const Case & c)
{
    SCOPED_TRACE(c.description);

    String data;
    {
        WriteBufferFromString out(data);
        writeVarUInt(c.declared_size, out);
        out.write(c.payload.data(), c.payload.size());
        if (c.expected_error_code == 0)
            out.write(NEXT_VALUE.data(), NEXT_VALUE.size());
    }
    const size_t stream_size = data.size();
    SmallBufferReader in(std::move(data), c.reader_step);

    auto column = ColumnBLOB::create(ColumnUInt64::create());
    auto serialization = SerializationDetached::create(std::make_shared<DataTypeUInt64>()->getDefaultSerialization());

    int error_code = 0;
    try
    {
        serialization->deserializeBinaryBulk(*column, in, ROWS, 0);
    }
    catch (const Exception & e)
    {
        error_code = e.code();
    }

    EXPECT_EQ(error_code, c.expected_error_code);

    /// At most `DEFAULT_MAX_STRING_SIZE` of the declared size is allocated in advance; above that,
    /// the memory follows the bytes that arrived, not the size that was declared.
    const auto & blob = column->getBLOB();
    const size_t reserved = std::min<size_t>(DEFAULT_MAX_STRING_SIZE, c.declared_size);
    EXPECT_LE(blob.allocated_bytes(), std::max<size_t>(roundUpToPowerOfTwoOrZero(reserved), 2 * stream_size + 4096));

    if (c.expected_error_code == 0)
    {
        EXPECT_EQ(std::string_view(blob.data(), blob.size()), std::string_view(c.payload));
        EXPECT_EQ(column->size(), ROWS);

        String rest;
        readStringUntilEOF(rest, in);
        EXPECT_EQ(rest, NEXT_VALUE);
    }
}

}

TEST(SerializationDetached, BlobSizeFromThePeerIsNotTrusted)
{
    const int cannot_read_all_data = ErrorCodes::CANNOT_READ_ALL_DATA;
    /// Larger than any reader step below.
    constexpr size_t whole = 1 << 20;

    const std::vector<Case> cases = {
        /// positive
        {"the size is equal to the payload", 3, "abc", whole, 0},
        {"10000 bytes arrive in pieces of 7 bytes", 10000, makePayload(10000), 7, 0},
        {"10000 bytes arrive one byte at a time", 10000, makePayload(10000), 1, 0},
        /// negative
        {"the size is one more than the payload", 4, "abc", whole, cannot_read_all_data},
        {"the stream ends after many pieces", 10000, makePayload(9999), 7, cannot_read_all_data},
        /// boundary
        {"zero size, no payload", 0, "", whole, 0},
        {"the payload ends exactly at the end of a piece", 21, makePayload(21), 11, 0},
        {"2^62 + 1: the first size that the allocator rejects", (1ULL << 62) + 1, "abc", whole, cannot_read_all_data},
        /// corner
        {"the largest size", ~0ULL, "abc", whole, cannot_read_all_data},
        {"1 TiB: the allocator accepts it, but only 3 bytes arrive", 1ULL << 40, "abc", whole, cannot_read_all_data},
    };

    for (const auto & c : cases)
        runCase(c);
}
