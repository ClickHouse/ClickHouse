#include <gtest/gtest.h>

#include <Columns/ColumnBLOB.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/Serializations/SerializationDetached.h>
#include <IO/ReadBufferFromString.h>
#include <IO/VarInt.h>
#include <IO/WriteBufferFromString.h>
#include <Common/Exception.h>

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

/// No case sends more than a few bytes, so no case needs more memory than this.
constexpr size_t MAX_ALLOCATED_BYTES = 4096;

struct Case
{
    std::string_view description;
    /// The size written in front of the payload.
    UInt64 declared_size;
    std::string_view payload;
    /// 0 means: no exception, and the BLOB is equal to the payload.
    int expected_error_code;
};

void runCase(const Case & c)
{
    SCOPED_TRACE(c.description);

    String data;
    {
        WriteBufferFromString out(data);
        writeVarUInt(c.declared_size, out);
        out.write(c.payload.data(), c.payload.size());
    }
    ReadBufferFromString in(data);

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

    const auto & blob = column->getBLOB();
    EXPECT_LE(blob.allocated_bytes(), MAX_ALLOCATED_BYTES);

    if (c.expected_error_code == 0)
    {
        EXPECT_EQ(std::string_view(blob.data(), blob.size()), c.payload);
        EXPECT_EQ(column->size(), ROWS);
    }
}

}

TEST(SerializationDetached, BlobSizeFromThePeerIsNotTrusted)
{
    const std::vector<Case> cases = {
        /// positive
        {"the size is equal to the payload", 3, "abc", 0},
        /// negative
        {"the size is one more than the payload", 4, "abc", ErrorCodes::CANNOT_READ_ALL_DATA},
        /// boundary
        {"zero size, no payload", 0, "", 0},
        {"2^62 + 1: the first size that the allocator rejects", (1ULL << 62) + 1, "abc", ErrorCodes::CANNOT_READ_ALL_DATA},
        /// corner
        {"the largest size", ~0ULL, "abc", ErrorCodes::CANNOT_READ_ALL_DATA},
        {"1 TiB: the allocator accepts it, but only 3 bytes arrive", 1ULL << 40, "abc", ErrorCodes::CANNOT_READ_ALL_DATA},
    };

    for (const auto & c : cases)
        runCase(c);
}
