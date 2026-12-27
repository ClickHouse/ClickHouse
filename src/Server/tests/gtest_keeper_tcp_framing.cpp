#include <gtest/gtest.h>

#include <Server/KeeperTCPHandlerFraming.h>

#include <base/types.h>

#include <string>

using DB::KeeperTCPFraming::isCompressedBlockReady;
using DB::KeeperTCPFraming::isRequestReady;

namespace
{

std::string bigEndian(Int32 value)
{
    const auto bits = static_cast<UInt32>(value);
    return {static_cast<char>(bits >> 24), static_cast<char>(bits >> 16), static_cast<char>(bits >> 8), static_cast<char>(bits)};
}

std::string littleEndian(UInt32 value)
{
    return {static_cast<char>(value), static_cast<char>(value >> 8), static_cast<char>(value >> 16), static_cast<char>(value >> 24)};
}

/// A request with a length prefix and `body_size` bytes of body.
std::string request(size_t body_size)
{
    return bigEndian(static_cast<Int32>(body_size)) + std::string(body_size, 'x');
}

/// A compressed block: a checksum, the 9-byte header and `size_compressed - 9` bytes of data.
/// Only `size_compressed` matters to `isCompressedBlockReady`.
std::string compressedBlock(UInt32 size_compressed, size_t data_size)
{
    return std::string(16, 'c') + '\x82' + littleEndian(size_compressed) + littleEndian(100) + std::string(data_size, 'd');
}

bool check(const std::string & data, bool expect_tracing_context = false)
{
    return isRequestReady(data, expect_tracing_context);
}

bool checkBlock(const std::string & data)
{
    return isCompressedBlockReady(data);
}

const std::string tracing_context = "8f2a6c1e-4b7d-4e2a-9c3f-1d5e7a9b0c2d\n42\nkey=value\n1\n";

}

TEST(KeeperTCPFraming, Request)
{
    EXPECT_FALSE(check(""));

    const auto whole = request(12);
    EXPECT_FALSE(check(whole.substr(0, 3)));
    EXPECT_FALSE(check(whole.substr(0, 4)));
    EXPECT_FALSE(check(whole.substr(0, whole.size() - 1)));
    EXPECT_TRUE(check(whole));
    EXPECT_TRUE(check(whole + "x"));
    EXPECT_TRUE(check(whole + request(20)));

    EXPECT_TRUE(check(request(0)));
    EXPECT_TRUE(check(bigEndian(-1)));
    EXPECT_TRUE(check(bigEndian(-1) + "garbage"));
}

TEST(KeeperTCPFraming, RequestWithTracingContext)
{
    const auto whole = request(12);
    EXPECT_FALSE(check(whole, true));
    EXPECT_TRUE(check(whole + '\0', true));
    EXPECT_TRUE(check(whole + '\0' + request(5), true));

    EXPECT_FALSE(check(whole + '\1', true));
    EXPECT_TRUE(check(whole + '\1' + tracing_context, true));
    EXPECT_TRUE(check(whole + '\1' + tracing_context + request(5), true));
    EXPECT_FALSE(check(whole + '\1' + tracing_context.substr(0, tracing_context.size() - 1), true));
    EXPECT_FALSE(check(whole + '\1' + tracing_context.substr(0, 10), true));

    EXPECT_TRUE(check(bigEndian(-1), true));
}

TEST(KeeperTCPFraming, CompressedBlock)
{
    EXPECT_FALSE(checkBlock(""));

    /// `size_compressed` includes the 9-byte header, but not the 16-byte checksum.
    const auto whole = compressedBlock(9 + 30, 30);
    EXPECT_FALSE(checkBlock(whole.substr(0, 10)));
    EXPECT_FALSE(checkBlock(whole.substr(0, 16 + 9 - 1)));
    EXPECT_FALSE(checkBlock(whole.substr(0, 16 + 9)));
    EXPECT_FALSE(checkBlock(whole.substr(0, whole.size() - 1)));
    EXPECT_TRUE(checkBlock(whole));
    EXPECT_TRUE(checkBlock(whole + compressedBlock(9 + 30, 30).substr(0, 20)));

    EXPECT_TRUE(checkBlock(compressedBlock(9, 0)));
    EXPECT_TRUE(checkBlock(compressedBlock(8, 0)));
    EXPECT_TRUE(checkBlock(compressedBlock(0, 0)));
    EXPECT_FALSE(checkBlock(compressedBlock(1000, 30)));
}
