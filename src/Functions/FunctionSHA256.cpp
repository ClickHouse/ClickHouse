#include "config.h"

#if USE_SSL

#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeFixedString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <base/IPv4andIPv6.h>
#include <base/simd.h>
#include <base/unaligned.h>
#include <Common/CPUID.h>
#include <Common/CacheLine.h>
#include <Common/Crypto/OpenSSLInitializer.h>
#include <Common/OpenSSLHelpers.h>

#include <openssl/evp.h>

#include <algorithm>
#include <cstring>
#include <limits>
#include <memory>
#include <string_view>
#include <utility>

/// OpenSSL's SHA-256 assembly is called directly where it uses the SHA-256 instructions: on x86-64-v3 and later when the CPU has
/// SHA-NI (checked at runtime), and on AArch64 builds that require the Crypto Extensions. Elsewhere, `EVP_sha256` or `EVP_sha224`.
/// `CLICKHOUSE_OPENSSL_SHA256_ASM` is set by contrib/openssl-cmake where these functions have external linkage.
#if defined(CLICKHOUSE_OPENSSL_SHA256_ASM) && ((defined(__x86_64__) && defined(__AVX2__)) || (defined(__aarch64__) && defined(__ARM_FEATURE_SHA2)))
#define USE_OPENSSL_SHA256_ASM 1
/// `state` is the first member of `SHA256_CTX`: the eight words of the hash.
extern "C" void sha256_block_data_order(uint32_t * state, const void * in, size_t num);
#if defined(__x86_64__)
/// Hashes eight messages at once, two of them interleaved with SHA-NI. `state[k][lane]` is word `k` of a lane.
struct SHA256MultiBlockState
{
    alignas(DB::CH_CACHE_LINE_SIZE) uint32_t state[8][8];
};
struct SHA256MultiBlockInput
{
    const unsigned char * ptr;
    int blocks;
};
extern "C" void sha256_multi_block(SHA256MultiBlockState * state, const SHA256MultiBlockInput * inputs, int groups_of_four);
#endif
#else
#define USE_OPENSSL_SHA256_ASM 0
#endif

namespace DB
{

namespace ErrorCodes
{
extern const int ILLEGAL_COLUMN;
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
extern const int OPENSSL_ERROR;
}

namespace
{

/// SHA-224 is SHA-256 with other initial hash values, truncated to the first seven words (FIPS 180-4, 5.3.2 and 6.3).
struct SHA256Variant
{
    static constexpr auto name = "SHA256";
    static constexpr size_t digest_length = 32;
    [[maybe_unused]] static constexpr uint32_t initial_state[8] = {0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19};
    static const EVP_MD * evp() { return EVP_sha256(); }
};

struct SHA224Variant
{
    static constexpr auto name = "SHA224";
    static constexpr size_t digest_length = 28;
    [[maybe_unused]] static constexpr uint32_t initial_state[8] = {0xc1059ed8, 0x367cd507, 0x3070dd17, 0xf70e5939, 0xffc00b31, 0x68581511, 0x64f98fa7, 0xbefa4fa4};
    static const EVP_MD * evp() { return EVP_sha224(); }
};

/// `padTail` loads the 64 bytes that start the last, partial block: up to 63 bytes past the end of a row. The columns
/// `executeImpl` reads have at least that much padding.
constexpr size_t max_read_past_end = 63;

/// One row at a time through `Variant::evp`: where the SHA-256 instructions are not used directly, and in FIPS mode, so that
/// the FIPS provider does the hashing.
template <typename Variant>
class EVPSHA256
{
public:
    EVPSHA256()
    {
        if (!ctx_template || !ctx)
            throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_MD_CTX_new failed: {}", getOpenSSLErrors());
        if (EVP_DigestInit_ex(ctx_template.get(), Variant::evp(), nullptr) != 1)
            throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_DigestInit_ex failed: {}", getOpenSSLErrors());
    }

    void hash(std::string_view row, unsigned char * out)
    {
        if (EVP_MD_CTX_copy_ex(ctx.get(), ctx_template.get()) != 1)
            throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_MD_CTX_copy_ex failed: {}", getOpenSSLErrors());
        if (EVP_DigestUpdate(ctx.get(), row.data(), row.size()) != 1)
            throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_DigestUpdate failed: {}", getOpenSSLErrors());
        if (EVP_DigestFinal_ex(ctx.get(), out, nullptr) != 1)
            throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_DigestFinal_ex failed: {}", getOpenSSLErrors());
    }

private:
    using Context = std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)>;
    Context ctx_template{EVP_MD_CTX_new(), &EVP_MD_CTX_free};
    Context ctx{EVP_MD_CTX_new(), &EVP_MD_CTX_free};
};

#if USE_OPENSSL_SHA256_ASM

constexpr size_t batch_size = 8;

/// Writes the padded last one or two blocks of a row and returns how many. The tail is built in a register and stored whole,
/// so that the loads in the assembly are forwarded from one store.
template <size_t... i>
size_t padTail(std::string_view row, UInt8x64 * blocks, std::index_sequence<i...>)
{
    constexpr UInt8x64 index = {static_cast<UInt8>(i)...};
    const size_t rem = row.size() % 64;
    UInt8x64 tail = {};
    if (rem)
        SIMD::load(tail, row.data() + row.size() / 64 * 64);
    const UInt8x64 rem_vec = UInt8x64{} + static_cast<uint8_t>(rem);
    UInt8x64 data_lanes;
    UInt8x64 end_lane;
    UInt8x64 length_lanes;
    SIMD::maskToLanes(SIMD::less(index, rem_vec), data_lanes);
    SIMD::maskToLanes(SIMD::equal(index, rem_vec), end_lane);
    SIMD::maskToLanes(SIMD::greaterOrEqual(index, UInt8x64{} + static_cast<uint8_t>(56)), length_lanes);
    tail = (tail & data_lanes) | (end_lane & 0x80);
    const UInt8x8 bits = __builtin_bit_cast(UInt8x8, __builtin_bswap64(static_cast<UInt64>(row.size()) * 8));
    const UInt8x64 length_bytes = __builtin_shufflevector(bits, bits, (i % 8)...) & length_lanes;
    if (rem < 56)
    {
        blocks[0] = tail | length_bytes;
        return 1;
    }
    blocks[0] = tail;
    blocks[1] = length_bytes;
    return 2;
}

size_t padTail(std::string_view row, UInt8x64 * blocks)
{
    return padTail(row, blocks, std::make_index_sequence<64>{});
}

#if defined(__x86_64__)

template <typename Variant>
void hashBatch(const std::string_view * rows, size_t count, unsigned char * out)
{
    alignas(CH_CACHE_LINE_SIZE) UInt8x64 tails[batch_size][2];
    SHA256MultiBlockState ctx;
    for (size_t k = 0; k < 8; ++k)
    {
        for (size_t lane = 0; lane < batch_size; ++lane)
            ctx.state[k][lane] = Variant::initial_state[k];
    }

    /// The assembly returns at the first group of lanes (two with SHA-NI, four with SSE) that has no blocks, and takes at most
    /// `INT_MAX` blocks per lane. So the lanes go in order of full blocks, most first, and long rows take several calls.
    size_t row_of_lane[batch_size] = {0, 1, 2, 3, 4, 5, 6, 7};
    auto full_blocks = [&](size_t row) { return rows[row].size() / 64; };
    size_t max_full_blocks = 0;
    /// The caller has just stored `rows` field by field: a vector load across them would wait for the stores to retire.
#pragma clang loop vectorize(disable)
    for (size_t j = 0; j < count; ++j)
        max_full_blocks = std::max(max_full_blocks, full_blocks(j));

    alignas(CH_CACHE_LINE_SIZE) SHA256MultiBlockInput inputs[batch_size] = {};
    if (max_full_blocks)
    {
        std::sort(row_of_lane, row_of_lane + count, [&](size_t lhs, size_t rhs) { return full_blocks(lhs) > full_blocks(rhs); });

        /// With SHA-NI the lanes go in pairs, and a pair takes as long as its longer row. So the two rows of a pair hash the
        /// blocks they both have together, and the longer one hashes the rest alone.
        size_t shared_blocks[batch_size] = {};
        size_t max_shared_blocks = 0;
        for (size_t lane = 0; lane + 1 < count; lane += 2)
        {
            shared_blocks[lane] = shared_blocks[lane + 1] = full_blocks(row_of_lane[lane + 1]);
            max_shared_blocks = std::max(max_shared_blocks, shared_blocks[lane]);
        }

        for (size_t done = 0; done < max_shared_blocks;)
        {
            const size_t step = std::min<size_t>(max_shared_blocks - done, std::numeric_limits<int>::max());
            for (size_t lane = 0; lane < batch_size; ++lane)
            {
                inputs[lane] = {nullptr, 0};
                if (shared_blocks[lane] > done)
                {
                    const size_t blocks = std::min(shared_blocks[lane] - done, step);
                    const auto * data = reinterpret_cast<const unsigned char *>(rows[row_of_lane[lane]].data());
                    inputs[lane] = {data + done * 64, static_cast<int>(blocks)};
                }
            }
            sha256_multi_block(&ctx, inputs, 2);
            done += step;
        }

        for (size_t lane = 0; lane < count; ++lane)
        {
            const size_t alone_blocks = full_blocks(row_of_lane[lane]) - shared_blocks[lane];
            if (!alone_blocks)
                continue;
            alignas(CH_CACHE_LINE_SIZE) uint32_t state[8];
            for (size_t k = 0; k < 8; ++k)
                state[k] = ctx.state[k][lane];
            sha256_block_data_order(state, rows[row_of_lane[lane]].data() + shared_blocks[lane] * 64, alone_blocks);
            for (size_t k = 0; k < 8; ++k)
                ctx.state[k][lane] = state[k];
        }
    }

    for (size_t lane = 0; lane < batch_size; ++lane)
    {
        inputs[lane] = {nullptr, 0};
        if (lane < count)
        {
            const size_t blocks = padTail(rows[row_of_lane[lane]], tails[lane]);
            inputs[lane] = {reinterpret_cast<const unsigned char *>(tails[lane]), static_cast<int>(blocks)};
        }
    }
    sha256_multi_block(&ctx, inputs, 2);

    for (size_t lane = 0; lane < count; ++lane)
    {
        for (size_t k = 0; k < Variant::digest_length / 4; ++k)
            unalignedStoreBigEndian<UInt32>(out + row_of_lane[lane] * Variant::digest_length + 4 * k, ctx.state[k][lane]);
    }
}

#else

template <typename Variant>
void hashOne(std::string_view row, unsigned char * out)
{
    /// Short rows go in one call from one buffer: a call on the row right before the call on the tail is slow.
    constexpr size_t max_copied_blocks = 4;

    alignas(CH_CACHE_LINE_SIZE) uint32_t state[8];
    memcpy(state, Variant::initial_state, sizeof(state));
    alignas(CH_CACHE_LINE_SIZE) UInt8x64 blocks[max_copied_blocks + 2];

    const size_t full = row.size() / 64;
    size_t count = 0;
    if (full > max_copied_blocks)
    {
        sha256_block_data_order(state, row.data(), full);
    }
    else
    {
        for (; count < full; ++count)
            SIMD::load(blocks[count], row.data() + count * 64);
    }
    count += padTail(row, blocks + count);
    sha256_block_data_order(state, blocks, count);

    for (size_t k = 0; k < Variant::digest_length / 4; ++k)
        unalignedStoreBigEndian<UInt32>(out + 4 * k, state[k]);
}

template <typename Variant>
void hashBatch(const std::string_view * rows, size_t count, unsigned char * out)
{
    for (size_t j = 0; j < count; ++j)
        hashOne<Variant>(rows[j], out + j * Variant::digest_length);
}

#endif
#endif

template <typename Variant>
class FunctionSHA256 : public IFunction
{
public:
    static constexpr auto name = Variant::name;
    static constexpr size_t digest_length = Variant::digest_length;
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionSHA256>(); }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForVariant() const override { return false; }
    [[nodiscard]] String getSignatureString() const override
    {
        return "(String | FixedString | IPv6) -> FixedString(" + std::to_string(digest_length) + ")";
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        if (!isStringOrFixedString(arguments[0]) && !isIPv6(arguments[0]))
        {
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of argument of function {}", arguments[0]->getName(), getName());
        }
        return make_intrusive<DataTypeFixedString>(digest_length);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        auto col_to = ColumnFixedString::create(digest_length);
        auto & chars_to = col_to->getChars();
        chars_to.resize(input_rows_count * digest_length);
        auto * out = reinterpret_cast<unsigned char *>(chars_to.data());

        if (const auto * col_from = checkAndGetColumn<ColumnString>(arguments[0].column.get()))
        {
            static_assert(ColumnString::Chars::pad_right >= max_read_past_end);
            const auto & data = col_from->getChars();
            const auto & offsets = col_from->getOffsets();
            hashRows(input_rows_count, out, [&](size_t i)
            {
                return std::string_view(reinterpret_cast<const char *>(&data[offsets[ssize_t(i) - 1]]), offsets[i] - offsets[ssize_t(i) - 1]);
            });
            return col_to;
        }

        if (const auto * col_from_fix = checkAndGetColumn<ColumnFixedString>(arguments[0].column.get()))
        {
            static_assert(ColumnFixedString::Chars::pad_right >= max_read_past_end);
            const auto & data = col_from_fix->getChars();
            const size_t length = col_from_fix->getN();
            hashRows(input_rows_count, out, [&](size_t i) { return std::string_view(reinterpret_cast<const char *>(&data[i * length]), length); });
            return col_to;
        }

        if (const auto * col_from_ip = checkAndGetColumn<ColumnIPv6>(arguments[0].column.get()))
        {
            static_assert(ColumnIPv6::Container::pad_right >= max_read_past_end);
            const auto & data = col_from_ip->getData();
            hashRows(input_rows_count, out, [&](size_t i) { return std::string_view(reinterpret_cast<const char *>(&data[i]), sizeof(IPv6)); });
            return col_to;
        }

        throw Exception(
            ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of first argument of function {}", arguments[0].column->getName(), getName());
    }

private:
    template <typename GetRow>
    static void hashRows(size_t rows, unsigned char * out, GetRow && get_row)
    {
#if USE_OPENSSL_SHA256_ASM
#if defined(__x86_64__)
        static const bool have_sha_instructions = CPU::haveSHA();
#else
        constexpr bool have_sha_instructions = true;
#endif
        if (have_sha_instructions && !OpenSSLInitializer::instance().isFIPSEnabled())
        {
            std::string_view batch[batch_size];
            for (size_t base = 0; base < rows; base += batch_size)
            {
                const size_t count = std::min(batch_size, rows - base);
                for (size_t j = 0; j < count; ++j)
                    batch[j] = get_row(base + j);
                hashBatch<Variant>(batch, count, out + base * digest_length);
            }
            return;
        }
#endif
        EVPSHA256<Variant> evp;
        for (size_t i = 0; i < rows; ++i)
            evp.hash(get_row(i), out + i * digest_length);
    }
};

}

REGISTER_FUNCTION(SHA256)
{
    FunctionDocumentation::Description description_SHA256 = R"(
Calculates the SHA256 hash of the given string.
    )";
    FunctionDocumentation::Syntax syntax_SHA256 = "SHA256(s)";
    FunctionDocumentation::Arguments arguments_SHA256 = {{"s", "The input string to hash.", {"String"}}};
    FunctionDocumentation::ReturnedValue returned_value_SHA256 = {
        "Returns the SHA256 hash of the given input string as a fixed-length string.", {"FixedString(32)"}};
    FunctionDocumentation::Examples example_SHA256 = {{"Usage example",
                                                       R"(
SELECT HEX(SHA256('abc'));
        )",
                                                       R"(
┌─HEX(SHA256('abc'))───────────────────────────────────────────────┐
│ BA7816BF8F01CFEA414140DE5DAE2223B00361A396177A9CB410FF61F20015AD │
└──────────────────────────────────────────────────────────────────┘
        )"}};
    FunctionDocumentation::IntroducedIn introduced_in_SHA256 = {1, 1};
    FunctionDocumentation::Category category_SHA256 = FunctionDocumentation::Category::Hash;
    FunctionDocumentation documentation_SHA256 = {description_SHA256, syntax_SHA256, arguments_SHA256, {}, returned_value_SHA256, example_SHA256, introduced_in_SHA256, category_SHA256};

    factory.registerFunction<FunctionSHA256<SHA256Variant>>(documentation_SHA256);

    FunctionDocumentation::Description description_SHA224 = R"(
Calculates the SHA224 hash of the given string.
    )";
    FunctionDocumentation::Syntax syntax_SHA224 = "SHA224(s)";
    FunctionDocumentation::Arguments arguments_SHA224 = {
        {"s", "The input value to hash.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_SHA224 = {
        "Returns the SHA224 hash of the given input string as a fixed-length string.", {"FixedString(28)"}
    };
    FunctionDocumentation::Examples example_SHA224 = {
    {
        "Usage example",
        R"(
SELECT HEX(SHA224('abc'));
        )",
        R"(
┌─HEX(SHA224('abc'))───────────────────────────────────────┐
│ 23097D223405D8228642A477BDA255B32AADBCE4BDA0B3F7E36C9DA7 │
└──────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_SHA224 = {1, 1};
    FunctionDocumentation::Category category_SHA224 = FunctionDocumentation::Category::Hash;
    FunctionDocumentation documentation_SHA224 = {description_SHA224, syntax_SHA224, arguments_SHA224, {}, returned_value_SHA224, example_SHA224, introduced_in_SHA224, category_SHA224};

    factory.registerFunction<FunctionSHA256<SHA224Variant>>(documentation_SHA224);
}

}

#endif
