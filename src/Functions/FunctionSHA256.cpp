/// Hardware-accelerated and multi-buffer SIMD SHA-256 function.
///
/// Selects the implementation once at construction:
/// - FIPS builds with FIPS enabled stay on OpenSSL EVP_sha256.
/// - x86-64 with SHA-NI uses a direct pipelined SHA-NI kernel with in-register tail padding.
/// - x86-64 with AVX-512 (without SHA-NI) uses a 16-lane multi-buffer kernel (with per-batch
///   OpenSSL fallback on heavily skewed variable-length String batches or tiny 1-2 row tails).
/// - x86-64 with AVX2 (without SHA-NI or AVX-512) uses an 8-lane multi-buffer kernel (with the
///   same per-batch OpenSSL fallback on heavily skewed batches or tiny tails).
/// - Other architectures fall back to OpenSSL EVP_sha256 (ARMv8 CE on AArch64), or a 2-lane
///   scalar multi-buffer kernel when OpenSSL is disabled.

#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeFixedString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <base/IPv4andIPv6.h>
#include <base/defines.h>
#include <base/sanitizer_defs.h>
#include <base/unaligned.h>

#include <Common/TargetSpecific.h>

#include "config.h"

#if USE_SSL
#    include <Common/Crypto/OpenSSLInitializer.h>
#    include <Common/OpenSSLHelpers.h>
#    include <openssl/evp.h>
#endif

/// Not tied to USE_X86_64_MULTITARGET_CODE: the AVX2 kernel below is compiled whenever the build
/// target has AVX2, independent of whether multi-target dispatch is enabled.
#if defined(__x86_64__) || defined(_M_X64)
#    include <immintrin.h>
#endif

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <memory>

namespace
{

/// SHA-256 initial state (FIPS 180-4).
constexpr uint32_t SHA256_H0 = 0x6a09e667;
constexpr uint32_t SHA256_H1 = 0xbb67ae85;
constexpr uint32_t SHA256_H2 = 0x3c6ef372;
constexpr uint32_t SHA256_H3 = 0xa54ff53a;
constexpr uint32_t SHA256_H4 = 0x510e527f;
constexpr uint32_t SHA256_H5 = 0x9b05688c;
constexpr uint32_t SHA256_H6 = 0x1f83d9ab;
constexpr uint32_t SHA256_H7 = 0x5be0cd19;

constexpr size_t SHA256_DIGEST_LEN = 32;

/// Placeholder for unused SIMD lanes. Only passed with length=0, so zero bytes are read from it.
constexpr uint8_t sha256_dummy_lane_byte = 0;

/// SHA-256 round constants (FIPS 180-4), 64-byte aligned for aligned SIMD loads.
alignas(64) constexpr std::array<uint32_t, 64> SHA256_K = {
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
};

/// Pad a message per FIPS 180-4. Writes the final 1-2 blocks into `out`.
/// Returns the number of final blocks written (1 or 2).
[[maybe_unused]] size_t sha256PadFinalBlocks(const uint8_t * data, size_t len, uint8_t * out)
{
    size_t full_blocks = len / 64;
    size_t tail = len % 64;
    size_t num_blocks = (len + 9 + 63) / 64;
    size_t final_count = num_blocks - full_blocks;

    std::memset(out, 0, final_count * 64);
    if (tail > 0)
        std::memcpy(out, data + full_blocks * 64, tail);
    out[tail] = 0x80;

    uint64_t bit_len = static_cast<uint64_t>(len) * 8;
    unalignedStoreBigEndian<uint64_t>(out + final_count * 64 - 8, bit_len);

    return final_count;
}

[[maybe_unused]] size_t numSHA256Blocks(size_t len)
{
    return (len + 9 + 63) / 64;
}

}


namespace DB
{

namespace ErrorCodes
{
extern const int ILLEGAL_COLUMN;
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
#if USE_SSL
extern const int OPENSSL_ERROR;
#endif
}

/// Per-batch OpenSSL fallback for multi-buffer SIMD paths when a tiny tail (1-2 rows) or a
/// heavily skewed variable-length String batch (one long outlier among short rows) would cause
/// finished SIMD lanes to spin up to `max_blocks`. Defined outside target-specific macros so
/// preprocessor directives are never embedded inside macro arguments.
[[maybe_unused]] static bool sha256TryOpenSSLBatch(
    [[maybe_unused]] const uint8_t * const * inputs,
    [[maybe_unused]] const size_t * lengths,
    [[maybe_unused]] uint8_t * output,
    [[maybe_unused]] size_t count)
{
#if USE_SSL && !defined(SHA256_GTEST_UNIT_TEST)
    using EVP_MD_CTX_ptr = std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)>;

    struct ThreadLocalSHA256Ctx
    {
        EVP_MD_CTX_ptr tmpl{EVP_MD_CTX_new(), &EVP_MD_CTX_free};
        EVP_MD_CTX_ptr work{EVP_MD_CTX_new(), &EVP_MD_CTX_free};
        bool ready = tmpl && work && (EVP_DigestInit_ex(tmpl.get(), EVP_sha256(), nullptr) == 1);
    };

    thread_local ThreadLocalSHA256Ctx tls;
    if (!tls.ready) [[unlikely]]
        return false;

    for (size_t j = 0; j < count; ++j)
    {
        if (EVP_MD_CTX_copy_ex(tls.work.get(), tls.tmpl.get()) != 1) [[unlikely]]
            throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_MD_CTX_copy_ex failed: {}", getOpenSSLErrors());
        if (EVP_DigestUpdate(tls.work.get(), inputs[j], lengths[j]) != 1) [[unlikely]]
            throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_DigestUpdate failed: {}", getOpenSSLErrors());
        if (EVP_DigestFinal_ex(tls.work.get(), output + j * SHA256_DIGEST_LEN, nullptr) != 1) [[unlikely]]
            throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_DigestFinal_ex failed: {}", getOpenSSLErrors());
    }
    return true;
#else
    return false;
#endif
}

/// Shared base class: common IFunction overrides.
class FunctionSHA256Base : public IFunction
{
public:
    static constexpr auto name = "SHA256";

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForVariant() const override { return false; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(String | FixedString | IPv6) -> FixedString(32)";
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        if (!isStringOrFixedString(arguments[0]) && !isIPv6(arguments[0])) [[unlikely]]
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of argument of function {}", arguments[0]->getName(), getName());
        return std::make_shared<DataTypeFixedString>(SHA256_DIGEST_LEN);
    }
};


/// ============================================================
/// Multi-buffer SHA-256, templated on Ops (Scalar, AVX2, AVX-512).
///
/// Unrolled 8-round register-rotation macros avoid state shuffling
/// inside the compression loop. Defined outside the target macros
/// because preprocessor directives inside macro arguments are UB.
/// ============================================================

#define SHA256_STEP(a, b, c, d, e, f, g, h, wi, k) \
    { \
        Vec t1 = Ops::add(Ops::add(Ops::add((h), Ops::Sigma1(e)), Ops::Ch((e), (f), (g))), Ops::add(Ops::set1(k), (wi))); \
        Vec t2 = Ops::add(Ops::Sigma0(a), Ops::Maj((a), (b), (c))); \
        (d) = Ops::add((d), t1); \
        (h) = Ops::add(t1, t2); \
    }

#define SHA256_EXPAND(w, i) \
    (w)[(i) & 15] = Ops::add( \
        Ops::add(Ops::sigma1((w)[((i) - 2) & 15]), (w)[((i) - 7) & 15]), \
        Ops::add(Ops::sigma0((w)[((i) - 15) & 15]), (w)[(i) & 15]))

#define SHA256_8ROUNDS_INIT(w, base) \
    SHA256_STEP(a, b, c, d, e, f, g, h, (w)[(base) + 0], SHA256_K[(base) + 0]) \
    SHA256_STEP(h, a, b, c, d, e, f, g, (w)[(base) + 1], SHA256_K[(base) + 1]) \
    SHA256_STEP(g, h, a, b, c, d, e, f, (w)[(base) + 2], SHA256_K[(base) + 2]) \
    SHA256_STEP(f, g, h, a, b, c, d, e, (w)[(base) + 3], SHA256_K[(base) + 3]) \
    SHA256_STEP(e, f, g, h, a, b, c, d, (w)[(base) + 4], SHA256_K[(base) + 4]) \
    SHA256_STEP(d, e, f, g, h, a, b, c, (w)[(base) + 5], SHA256_K[(base) + 5]) \
    SHA256_STEP(c, d, e, f, g, h, a, b, (w)[(base) + 6], SHA256_K[(base) + 6]) \
    SHA256_STEP(b, c, d, e, f, g, h, a, (w)[(base) + 7], SHA256_K[(base) + 7])

#define SHA256_8ROUNDS_EXP(w, base) \
    SHA256_EXPAND(w, (base) + 0); SHA256_STEP(a, b, c, d, e, f, g, h, (w)[((base) + 0) & 15], SHA256_K[(base) + 0]) \
    SHA256_EXPAND(w, (base) + 1); SHA256_STEP(h, a, b, c, d, e, f, g, (w)[((base) + 1) & 15], SHA256_K[(base) + 1]) \
    SHA256_EXPAND(w, (base) + 2); SHA256_STEP(g, h, a, b, c, d, e, f, (w)[((base) + 2) & 15], SHA256_K[(base) + 2]) \
    SHA256_EXPAND(w, (base) + 3); SHA256_STEP(f, g, h, a, b, c, d, e, (w)[((base) + 3) & 15], SHA256_K[(base) + 3]) \
    SHA256_EXPAND(w, (base) + 4); SHA256_STEP(e, f, g, h, a, b, c, d, (w)[((base) + 4) & 15], SHA256_K[(base) + 4]) \
    SHA256_EXPAND(w, (base) + 5); SHA256_STEP(d, e, f, g, h, a, b, c, (w)[((base) + 5) & 15], SHA256_K[(base) + 5]) \
    SHA256_EXPAND(w, (base) + 6); SHA256_STEP(c, d, e, f, g, h, a, b, (w)[((base) + 6) & 15], SHA256_K[(base) + 6]) \
    SHA256_EXPAND(w, (base) + 7); SHA256_STEP(b, c, d, e, f, g, h, a, (w)[((base) + 7) & 15], SHA256_K[(base) + 7])

/// `Default` holds whatever the build targets (AVX2 on x86-64-v3, scalar below that), while
/// `x86_64_v4` provides the AVX-512 copy. Mirrors `DECLARE_MD5_TARGET_CODE` in FunctionMD5.cpp.
#define DECLARE_SHA256_MB_TARGET_CODE(...) \
    DECLARE_DEFAULT_CODE(__VA_ARGS__) \
    DECLARE_X86_64_V4_SPECIFIC_CODE(__VA_ARGS__)

DECLARE_SHA256_MB_TARGET_CODE(

    template <typename Ops>
    struct SHA256State
    {
        typename Ops::Vec a, b, c, d, e, f, g, h;
    };

    template <typename Ops>
    ALWAYS_INLINE SHA256State<Ops> sha256MultiBufferBlock(
        typename Ops::Vec a,
        typename Ops::Vec b,
        typename Ops::Vec c,
        typename Ops::Vec d,
        typename Ops::Vec e,
        typename Ops::Vec f,
        typename Ops::Vec g,
        typename Ops::Vec h,
        typename Ops::Vec w[16])
    {
        using Vec = typename Ops::Vec;
        Vec aa = a;
        Vec bb = b;
        Vec cc = c;
        Vec dd = d;
        Vec ee = e;
        Vec ff = f;
        Vec gg = g;
        Vec hh = h;

        SHA256_8ROUNDS_INIT(w, 0)
        SHA256_8ROUNDS_INIT(w, 8)
        SHA256_8ROUNDS_EXP(w, 16)
        SHA256_8ROUNDS_EXP(w, 24)
        SHA256_8ROUNDS_EXP(w, 32)
        SHA256_8ROUNDS_EXP(w, 40)
        SHA256_8ROUNDS_EXP(w, 48)
        SHA256_8ROUNDS_EXP(w, 56)

        return {
            Ops::add(a, aa),
            Ops::add(b, bb),
            Ops::add(c, cc),
            Ops::add(d, dd),
            Ops::add(e, ee),
            Ops::add(f, ff),
            Ops::add(g, gg),
            Ops::add(h, hh),
        };
    }

    template <typename Ops>
    void sha256MultiBufCompute(const uint8_t * const inputs[], const size_t lengths[], uint8_t * output, size_t actual_count)
    {
        if (actual_count == 0)
            return;

        constexpr size_t N = Ops::lanes;
        using Vec = typename Ops::Vec;

        size_t num_blocks[N];
        size_t max_blocks = 0;
        size_t total_blocks = 0;

        for (size_t j = 0; j < actual_count; ++j)
        {
            num_blocks[j] = numSHA256Blocks(lengths[j]);
            max_blocks = std::max(max_blocks, num_blocks[j]);
            total_blocks += num_blocks[j];
        }
        for (size_t j = actual_count; j < N; ++j)
            num_blocks[j] = 1;

        if (max_blocks == 0)
            max_blocks = 1;

        /// Multi-buffer runs all `N` lanes up to `max_blocks`. If fewer than 3x `max_blocks` of
        /// real message blocks exist across the batch (e.g. a 1-2 row tail or one long outlier
        /// string among short strings), per-row OpenSSL avoids wasted lane compressions.
        if constexpr (N > 2)
        {
            if (total_blocks < max_blocks * 3 && sha256TryOpenSSLBatch(inputs, lengths, output, actual_count))
                return;
        }

        alignas(64) uint8_t final_buf[N][128];
        size_t final_block_start[N];
        size_t final_block_count[N];

        for (size_t j = 0; j < actual_count; ++j)
        {
            final_block_start[j] = lengths[j] / 64;
            final_block_count[j] = sha256PadFinalBlocks(inputs[j], lengths[j], final_buf[j]);
        }
        for (size_t j = actual_count; j < N; ++j)
        {
            final_block_start[j] = 0;
            final_block_count[j] = sha256PadFinalBlocks(&sha256_dummy_lane_byte, 0, final_buf[j]);
        }

        Vec a = Ops::set1(SHA256_H0);
        Vec b = Ops::set1(SHA256_H1);
        Vec c = Ops::set1(SHA256_H2);
        Vec d = Ops::set1(SHA256_H3);
        Vec e = Ops::set1(SHA256_H4);
        Vec f = Ops::set1(SHA256_H5);
        Vec g = Ops::set1(SHA256_H6);
        Vec h = Ops::set1(SHA256_H7);

        for (size_t blk = 0; blk < max_blocks; ++blk)
        {
            const uint8_t * block_ptrs[N];
            for (size_t idx = 0; idx < N; ++idx)
            {
                if (blk < final_block_start[idx])
                {
                    block_ptrs[idx] = inputs[idx] + blk * 64;
                }
                else
                {
                    size_t bi = blk - final_block_start[idx];
                    block_ptrs[idx] = (bi < final_block_count[idx]) ? (final_buf[idx] + bi * 64) : final_buf[idx];
                }
            }

            Vec msg[16];
            Ops::gatherAllMessageWords(block_ptrs, msg);

            auto st = sha256MultiBufferBlock<Ops>(a, b, c, d, e, f, g, h, msg);
            a = st.a;
            b = st.b;
            c = st.c;
            d = st.d;
            e = st.e;
            f = st.f;
            g = st.g;
            h = st.h;

            /// Spill the 8 state vectors once per block and read finished lanes from the stack copy
            /// instead of doing 8 * N individual lane extracts.
            alignas(64) uint32_t lanes[8][N];
            Ops::storeu(lanes[0], a);
            Ops::storeu(lanes[1], b);
            Ops::storeu(lanes[2], c);
            Ops::storeu(lanes[3], d);
            Ops::storeu(lanes[4], e);
            Ops::storeu(lanes[5], f);
            Ops::storeu(lanes[6], g);
            Ops::storeu(lanes[7], h);

            for (size_t j = 0; j < actual_count; ++j)
            {
                if (blk + 1 == num_blocks[j])
                {
                    uint8_t * out = output + j * SHA256_DIGEST_LEN;
                    unalignedStoreBigEndian<uint32_t>(out + 0, lanes[0][j]);
                    unalignedStoreBigEndian<uint32_t>(out + 4, lanes[1][j]);
                    unalignedStoreBigEndian<uint32_t>(out + 8, lanes[2][j]);
                    unalignedStoreBigEndian<uint32_t>(out + 12, lanes[3][j]);
                    unalignedStoreBigEndian<uint32_t>(out + 16, lanes[4][j]);
                    unalignedStoreBigEndian<uint32_t>(out + 20, lanes[5][j]);
                    unalignedStoreBigEndian<uint32_t>(out + 24, lanes[6][j]);
                    unalignedStoreBigEndian<uint32_t>(out + 28, lanes[7][j]);
                }
            }
        }
    }

    template <typename Ops>
    static void sha256BatchColumnString(
        ColumnString::CharsView data, ColumnString::OffsetsView offsets, ColumnFixedString::Chars & chars_to, size_t input_rows_count)
    {
        constexpr size_t N = Ops::lanes;
        ColumnString::Offset current_offset = 0;
        for (size_t base = 0; base < input_rows_count; base += N)
        {
            size_t batch = std::min(N, input_rows_count - base);
            const uint8_t * inputs[N];
            size_t lengths[N];

            for (size_t j = 0; j < batch; ++j)
            {
                inputs[j] = reinterpret_cast<const uint8_t *>(&data[current_offset]);
                lengths[j] = offsets[base + j] - current_offset;
                current_offset = offsets[base + j];
            }
            for (size_t j = batch; j < N; ++j)
            {
                inputs[j] = &sha256_dummy_lane_byte;
                lengths[j] = 0;
            }

            sha256MultiBufCompute<Ops>(inputs, lengths, reinterpret_cast<uint8_t *>(&chars_to[base * SHA256_DIGEST_LEN]), batch);
        }
    }

    template <typename Ops>
    static void sha256BatchFixedLen(const uint8_t * data, size_t row_len, ColumnFixedString::Chars & chars_to, size_t input_rows_count)
    {
        constexpr size_t N = Ops::lanes;
        for (size_t base = 0; base < input_rows_count; base += N)
        {
            size_t batch = std::min(N, input_rows_count - base);
            const uint8_t * inputs[N];
            size_t lengths[N];

            for (size_t j = 0; j < batch; ++j)
            {
                inputs[j] = data + (base + j) * row_len;
                lengths[j] = row_len;
            }
            for (size_t j = batch; j < N; ++j)
            {
                inputs[j] = &sha256_dummy_lane_byte;
                lengths[j] = 0;
            }

            sha256MultiBufCompute<Ops>(inputs, lengths, reinterpret_cast<uint8_t *>(&chars_to[base * SHA256_DIGEST_LEN]), batch);
        }
    }

    template <typename Ops>
    static ColumnPtr executeSHA256Batch(const ColumnsWithTypeAndName & arguments, size_t input_rows_count)
    {
        if (const auto * col_from = checkAndGetColumn<ColumnString>(arguments[0].column.get()))
        {
            auto col_to = ColumnFixedString::create(SHA256_DIGEST_LEN);
            auto & chars_to = col_to->getChars();
            chars_to.resize(input_rows_count * SHA256_DIGEST_LEN);
            sha256BatchColumnString<Ops>(col_from->getChars(), col_from->getOffsets(), chars_to, input_rows_count);
            return col_to;
        }

        if (const auto * col_from_fix = checkAndGetColumn<ColumnFixedString>(arguments[0].column.get()))
        {
            auto col_to = ColumnFixedString::create(SHA256_DIGEST_LEN);
            auto & chars_to = col_to->getChars();
            chars_to.resize(input_rows_count * SHA256_DIGEST_LEN);
            sha256BatchFixedLen<Ops>(
                reinterpret_cast<const uint8_t *>(col_from_fix->getChars().data()), col_from_fix->getN(), chars_to, input_rows_count);
            return col_to;
        }

        if (const auto * col_from_ip = checkAndGetColumn<ColumnIPv6>(arguments[0].column.get()))
        {
            auto col_to = ColumnFixedString::create(SHA256_DIGEST_LEN);
            auto & chars_to = col_to->getChars();
            chars_to.resize(input_rows_count * SHA256_DIGEST_LEN);
            sha256BatchFixedLen<Ops>(
                reinterpret_cast<const uint8_t *>(col_from_ip->getData().data()), sizeof(IPv6::UnderlyingType), chars_to, input_rows_count);
            return col_to;
        }

        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of first argument of function SHA256", arguments[0].column->getName());
    }

) // DECLARE_SHA256_MB_TARGET_CODE

#undef DECLARE_SHA256_MB_TARGET_CODE
#undef SHA256_8ROUNDS_EXP
#undef SHA256_8ROUNDS_INIT
#undef SHA256_EXPAND
#undef SHA256_STEP


/// ============================================================
/// Default namespace: Scalar, AVX2 (when built with -mavx2), and OpenSSL fallback.
/// ============================================================

DECLARE_DEFAULT_CODE(

struct ScalarSHA256Ops
{
    struct Vec
    {
        uint32_t v[2];
    };
    static constexpr size_t lanes = 2;

    static inline Vec NO_SANITIZE_UNSIGNED_OVERFLOW add(Vec a, Vec b)
    {
        /// SHA-256 is defined over addition modulo 2^32.
        return {a.v[0] + b.v[0], a.v[1] + b.v[1]};
    }

    static inline Vec set1(uint32_t val)
    {
        return {val, val};
    }

    static inline void storeu(void * p, Vec val)
    {
        std::memcpy(p, val.v, sizeof(val.v));
    }

    template <int N>
    static inline Vec rotr(Vec x)
    {
        return {(x.v[0] >> N) | (x.v[0] << (32 - N)), (x.v[1] >> N) | (x.v[1] << (32 - N))};
    }

    static inline Vec xor_(Vec a, Vec b)
    {
        return {a.v[0] ^ b.v[0], a.v[1] ^ b.v[1]};
    }

    static inline Vec and_(Vec a, Vec b)
    {
        return {a.v[0] & b.v[0], a.v[1] & b.v[1]};
    }

    static inline Vec not_(Vec a)
    {
        return {~a.v[0], ~a.v[1]};
    }

    static inline Vec Ch(Vec e, Vec f, Vec g)
    {
        return xor_(and_(e, f), and_(not_(e), g));
    }

    static inline Vec Maj(Vec a, Vec b, Vec c)
    {
        return xor_(xor_(and_(a, b), and_(a, c)), and_(b, c));
    }

    static inline Vec Sigma0(Vec a)
    {
        return xor_(xor_(rotr<2>(a), rotr<13>(a)), rotr<22>(a));
    }

    static inline Vec Sigma1(Vec e)
    {
        return xor_(xor_(rotr<6>(e), rotr<11>(e)), rotr<25>(e));
    }

    static inline Vec sigma0(Vec x)
    {
        return xor_(xor_(rotr<7>(x), rotr<18>(x)), Vec{x.v[0] >> 3, x.v[1] >> 3});
    }

    static inline Vec sigma1(Vec x)
    {
        return xor_(xor_(rotr<17>(x), rotr<19>(x)), Vec{x.v[0] >> 10, x.v[1] >> 10});
    }

    static inline void gatherAllMessageWords(const uint8_t * const block_ptrs[], Vec msg[16])
    {
        for (int i = 0; i < 16; ++i)
        {
            msg[i].v[0] = unalignedLoadBigEndian<uint32_t>(block_ptrs[0] + i * 4);
            msg[i].v[1] = unalignedLoadBigEndian<uint32_t>(block_ptrs[1] + i * 4);
        }
    }
};

) // DECLARE_DEFAULT_CODE


#if defined(__AVX2__)

/// AVX2 (8 lanes = 8 parallel digests). Lives in `Default` because x86-64-v3 is ClickHouse's x86 baseline.
DECLARE_DEFAULT_CODE(

struct AVX2SHA256Ops
{
    using Vec = __m256i;
    static constexpr size_t lanes = 8;

    static inline Vec add(Vec a, Vec b)
    {
        return _mm256_add_epi32(a, b);
    }

    static inline Vec set1(uint32_t v)
    {
        return _mm256_set1_epi32(static_cast<int>(v));
    }

    static inline Vec loadu(const void * p)
    {
        return _mm256_loadu_si256(reinterpret_cast<const __m256i *>(p));
    }

    static inline void storeu(void * p, Vec v)
    {
        _mm256_storeu_si256(reinterpret_cast<__m256i *>(p), v);
    }

    template <int N>
    static inline Vec rotr(Vec x)
    {
        return _mm256_or_si256(_mm256_srli_epi32(x, N), _mm256_slli_epi32(x, 32 - N));
    }

    static inline Vec Ch(Vec e, Vec f, Vec g)
    {
        return _mm256_xor_si256(g, _mm256_and_si256(e, _mm256_xor_si256(f, g)));
    }

    static inline Vec Maj(Vec a, Vec b, Vec c)
    {
        return _mm256_or_si256(_mm256_and_si256(a, b), _mm256_and_si256(c, _mm256_or_si256(a, b)));
    }

    static inline Vec Sigma0(Vec a)
    {
        return _mm256_xor_si256(_mm256_xor_si256(rotr<2>(a), rotr<13>(a)), rotr<22>(a));
    }

    static inline Vec Sigma1(Vec e)
    {
        return _mm256_xor_si256(_mm256_xor_si256(rotr<6>(e), rotr<11>(e)), rotr<25>(e));
    }

    static inline Vec sigma0(Vec x)
    {
        return _mm256_xor_si256(_mm256_xor_si256(rotr<7>(x), rotr<18>(x)), _mm256_srli_epi32(x, 3));
    }

    static inline Vec sigma1(Vec x)
    {
        return _mm256_xor_si256(_mm256_xor_si256(rotr<17>(x), rotr<19>(x)), _mm256_srli_epi32(x, 10));
    }

    /// 8x8 transpose in two halves (words 0-7 then 8-15) with big-endian byte swap.
    static inline void gatherAllMessageWords(const uint8_t * const block_ptrs[], Vec msg[16])
    {
        const Vec bswap = _mm256_setr_epi8(
            3, 2, 1, 0, 7, 6, 5, 4, 11, 10, 9, 8, 15, 14, 13, 12,
            3, 2, 1, 0, 7, 6, 5, 4, 11, 10, 9, 8, 15, 14, 13, 12);

        for (int half = 0; half < 2; ++half)
        {
            size_t off = static_cast<size_t>(half) * 32;
            Vec r0 = loadu(block_ptrs[0] + off);
            Vec r1 = loadu(block_ptrs[1] + off);
            Vec r2 = loadu(block_ptrs[2] + off);
            Vec r3 = loadu(block_ptrs[3] + off);
            Vec r4 = loadu(block_ptrs[4] + off);
            Vec r5 = loadu(block_ptrs[5] + off);
            Vec r6 = loadu(block_ptrs[6] + off);
            Vec r7 = loadu(block_ptrs[7] + off);

            Vec t0 = _mm256_unpacklo_epi32(r0, r1);
            Vec t1 = _mm256_unpackhi_epi32(r0, r1);
            Vec t2 = _mm256_unpacklo_epi32(r2, r3);
            Vec t3 = _mm256_unpackhi_epi32(r2, r3);
            Vec t4 = _mm256_unpacklo_epi32(r4, r5);
            Vec t5 = _mm256_unpackhi_epi32(r4, r5);
            Vec t6 = _mm256_unpacklo_epi32(r6, r7);
            Vec t7 = _mm256_unpackhi_epi32(r6, r7);

            Vec u0 = _mm256_unpacklo_epi64(t0, t2);
            Vec u1 = _mm256_unpackhi_epi64(t0, t2);
            Vec u2 = _mm256_unpacklo_epi64(t1, t3);
            Vec u3 = _mm256_unpackhi_epi64(t1, t3);
            Vec u4 = _mm256_unpacklo_epi64(t4, t6);
            Vec u5 = _mm256_unpackhi_epi64(t4, t6);
            Vec u6 = _mm256_unpacklo_epi64(t5, t7);
            Vec u7 = _mm256_unpackhi_epi64(t5, t7);

            size_t base = static_cast<size_t>(half) * 8;
            msg[base + 0] = _mm256_shuffle_epi8(_mm256_permute2x128_si256(u0, u4, 0x20), bswap);
            msg[base + 4] = _mm256_shuffle_epi8(_mm256_permute2x128_si256(u0, u4, 0x31), bswap);
            msg[base + 1] = _mm256_shuffle_epi8(_mm256_permute2x128_si256(u1, u5, 0x20), bswap);
            msg[base + 5] = _mm256_shuffle_epi8(_mm256_permute2x128_si256(u1, u5, 0x31), bswap);
            msg[base + 2] = _mm256_shuffle_epi8(_mm256_permute2x128_si256(u2, u6, 0x20), bswap);
            msg[base + 6] = _mm256_shuffle_epi8(_mm256_permute2x128_si256(u2, u6, 0x31), bswap);
            msg[base + 3] = _mm256_shuffle_epi8(_mm256_permute2x128_si256(u3, u7, 0x20), bswap);
            msg[base + 7] = _mm256_shuffle_epi8(_mm256_permute2x128_si256(u3, u7, 0x31), bswap);
        }
    }
};

) // DECLARE_DEFAULT_CODE

#endif


#if USE_SSL

DECLARE_DEFAULT_CODE(

class FunctionSHA256OpenSSLImpl : public FunctionSHA256Base
{
public:
    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        using EVP_MD_CTX_ptr = std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)>;

        EVP_MD_CTX_ptr ctx_template(EVP_MD_CTX_new(), &EVP_MD_CTX_free);
        if (!ctx_template) [[unlikely]]
            throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_MD_CTX_new failed: {}", getOpenSSLErrors());

        if (EVP_DigestInit_ex(ctx_template.get(), EVP_sha256(), nullptr) != 1) [[unlikely]]
            throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_DigestInit_ex failed: {}", getOpenSSLErrors());

        EVP_MD_CTX_ptr ctx(EVP_MD_CTX_new(), &EVP_MD_CTX_free);
        if (!ctx) [[unlikely]]
            throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_MD_CTX_new failed: {}", getOpenSSLErrors());

        auto hash_one = [&](const uint8_t * data, size_t len, uint8_t * out)
        {
            if (EVP_MD_CTX_copy_ex(ctx.get(), ctx_template.get()) != 1) [[unlikely]]
                throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_MD_CTX_copy_ex failed: {}", getOpenSSLErrors());

            if (EVP_DigestUpdate(ctx.get(), data, len) != 1) [[unlikely]]
                throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_DigestUpdate failed: {}", getOpenSSLErrors());

            if (EVP_DigestFinal_ex(ctx.get(), out, nullptr) != 1) [[unlikely]]
                throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_DigestFinal_ex failed: {}", getOpenSSLErrors());
        };

        if (const auto * col_from = checkAndGetColumn<ColumnString>(arguments[0].column.get()))
        {
            auto col_to = ColumnFixedString::create(SHA256_DIGEST_LEN);
            auto & chars_to = col_to->getChars();
            chars_to.resize(input_rows_count * SHA256_DIGEST_LEN);

            const auto & data = col_from->getChars();
            const auto & offsets = col_from->getOffsets();
            ColumnString::Offset current_offset = 0;

            for (size_t i = 0; i < input_rows_count; ++i)
            {
                hash_one(
                    reinterpret_cast<const uint8_t *>(&data[current_offset]),
                    offsets[i] - current_offset,
                    reinterpret_cast<uint8_t *>(&chars_to[i * SHA256_DIGEST_LEN]));
                current_offset = offsets[i];
            }
            return col_to;
        }

        if (const auto * col_from_fix = checkAndGetColumn<ColumnFixedString>(arguments[0].column.get()))
        {
            auto col_to = ColumnFixedString::create(SHA256_DIGEST_LEN);
            auto & chars_to = col_to->getChars();
            chars_to.resize(input_rows_count * SHA256_DIGEST_LEN);

            const auto & data = col_from_fix->getChars();
            size_t row_len = col_from_fix->getN();

            for (size_t i = 0; i < input_rows_count; ++i)
            {
                hash_one(
                    reinterpret_cast<const uint8_t *>(&data[i * row_len]),
                    row_len,
                    reinterpret_cast<uint8_t *>(&chars_to[i * SHA256_DIGEST_LEN]));
            }
            return col_to;
        }

        if (const auto * col_from_ip = checkAndGetColumn<ColumnIPv6>(arguments[0].column.get()))
        {
            auto col_to = ColumnFixedString::create(SHA256_DIGEST_LEN);
            auto & chars_to = col_to->getChars();
            chars_to.resize(input_rows_count * SHA256_DIGEST_LEN);

            const auto & ip_data = col_from_ip->getData();

            for (size_t i = 0; i < input_rows_count; ++i)
            {
                hash_one(
                    reinterpret_cast<const uint8_t *>(&ip_data[i]),
                    sizeof(IPv6::UnderlyingType),
                    reinterpret_cast<uint8_t *>(&chars_to[i * SHA256_DIGEST_LEN]));
            }
            return col_to;
        }

        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of first argument of function SHA256", arguments[0].column->getName());
    }
};

) // DECLARE_DEFAULT_CODE

#endif


#if defined(__AVX2__)

DECLARE_DEFAULT_CODE(

class FunctionSHA256Impl : public FunctionSHA256Base
{
public:
    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        return executeSHA256Batch<AVX2SHA256Ops>(arguments, input_rows_count);
    }
};

) // DECLARE_DEFAULT_CODE

#elif USE_SSL

DECLARE_DEFAULT_CODE(

using FunctionSHA256Impl = FunctionSHA256OpenSSLImpl;

) // DECLARE_DEFAULT_CODE

#else

DECLARE_DEFAULT_CODE(

class FunctionSHA256Impl : public FunctionSHA256Base
{
public:
    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        return executeSHA256Batch<ScalarSHA256Ops>(arguments, input_rows_count);
    }
};

) // DECLARE_DEFAULT_CODE

#endif


/// ============================================================
/// AVX-512 (16 lanes = 16 parallel digests)
/// ============================================================

DECLARE_X86_64_V4_SPECIFIC_CODE(

struct AVX512SHA256Ops
{
    using Vec = __m512i;
    static constexpr size_t lanes = 16;

    static inline Vec add(Vec a, Vec b)
    {
        return _mm512_add_epi32(a, b);
    }

    static inline Vec set1(uint32_t v)
    {
        return _mm512_set1_epi32(static_cast<int>(v));
    }

    static inline Vec loadu(const void * p)
    {
        return _mm512_loadu_si512(p);
    }

    static inline void storeu(void * p, Vec v)
    {
        _mm512_storeu_si512(p, v);
    }

    template <int N>
    static inline Vec rotr(Vec x)
    {
        return _mm512_ror_epi32(x, N);
    }

    static inline Vec xor3(Vec a, Vec b, Vec c)
    {
        return _mm512_ternarylogic_epi32(a, b, c, 0x96);
    }

    /// Ch(e, f, g) = (e & f) ^ (~e & g)
    static inline Vec Ch(Vec e, Vec f, Vec g)
    {
        return _mm512_ternarylogic_epi32(e, f, g, 0xCA);
    }

    /// Maj(a, b, c) = (a & b) | (c & (a | b))
    static inline Vec Maj(Vec a, Vec b, Vec c)
    {
        return _mm512_ternarylogic_epi32(a, b, c, 0xE8);
    }

    static inline Vec Sigma0(Vec a)
    {
        return xor3(rotr<2>(a), rotr<13>(a), rotr<22>(a));
    }

    static inline Vec Sigma1(Vec e)
    {
        return xor3(rotr<6>(e), rotr<11>(e), rotr<25>(e));
    }

    static inline Vec sigma0(Vec x)
    {
        return xor3(rotr<7>(x), rotr<18>(x), _mm512_srli_epi32(x, 3));
    }

    static inline Vec sigma1(Vec x)
    {
        return xor3(rotr<17>(x), rotr<19>(x), _mm512_srli_epi32(x, 10));
    }

    /// 16x16 transpose with big-endian byte swap.
    static inline void gatherAllMessageWords(const uint8_t * const block_ptrs[], Vec msg[16])
    {
        const Vec bswap = _mm512_set4_epi32(
            static_cast<int>(0x0C0D0E0F),
            static_cast<int>(0x08090A0B),
            static_cast<int>(0x04050607),
            static_cast<int>(0x00010203));

        Vec r0 = loadu(block_ptrs[0]);
        Vec r1 = loadu(block_ptrs[1]);
        Vec r2 = loadu(block_ptrs[2]);
        Vec r3 = loadu(block_ptrs[3]);
        Vec r4 = loadu(block_ptrs[4]);
        Vec r5 = loadu(block_ptrs[5]);
        Vec r6 = loadu(block_ptrs[6]);
        Vec r7 = loadu(block_ptrs[7]);
        Vec r8 = loadu(block_ptrs[8]);
        Vec r9 = loadu(block_ptrs[9]);
        Vec r10 = loadu(block_ptrs[10]);
        Vec r11 = loadu(block_ptrs[11]);
        Vec r12 = loadu(block_ptrs[12]);
        Vec r13 = loadu(block_ptrs[13]);
        Vec r14 = loadu(block_ptrs[14]);
        Vec r15 = loadu(block_ptrs[15]);

        Vec t0 = _mm512_unpacklo_epi32(r0, r1);
        Vec t1 = _mm512_unpackhi_epi32(r0, r1);
        Vec t2 = _mm512_unpacklo_epi32(r2, r3);
        Vec t3 = _mm512_unpackhi_epi32(r2, r3);
        Vec t4 = _mm512_unpacklo_epi32(r4, r5);
        Vec t5 = _mm512_unpackhi_epi32(r4, r5);
        Vec t6 = _mm512_unpacklo_epi32(r6, r7);
        Vec t7 = _mm512_unpackhi_epi32(r6, r7);
        Vec t8 = _mm512_unpacklo_epi32(r8, r9);
        Vec t9 = _mm512_unpackhi_epi32(r8, r9);
        Vec t10 = _mm512_unpacklo_epi32(r10, r11);
        Vec t11 = _mm512_unpackhi_epi32(r10, r11);
        Vec t12 = _mm512_unpacklo_epi32(r12, r13);
        Vec t13 = _mm512_unpackhi_epi32(r12, r13);
        Vec t14 = _mm512_unpacklo_epi32(r14, r15);
        Vec t15 = _mm512_unpackhi_epi32(r14, r15);

        Vec u0 = _mm512_unpacklo_epi64(t0, t2);
        Vec u1 = _mm512_unpackhi_epi64(t0, t2);
        Vec u2 = _mm512_unpacklo_epi64(t1, t3);
        Vec u3 = _mm512_unpackhi_epi64(t1, t3);
        Vec u4 = _mm512_unpacklo_epi64(t4, t6);
        Vec u5 = _mm512_unpackhi_epi64(t4, t6);
        Vec u6 = _mm512_unpacklo_epi64(t5, t7);
        Vec u7 = _mm512_unpackhi_epi64(t5, t7);
        Vec u8 = _mm512_unpacklo_epi64(t8, t10);
        Vec u9 = _mm512_unpackhi_epi64(t8, t10);
        Vec u10 = _mm512_unpacklo_epi64(t9, t11);
        Vec u11 = _mm512_unpackhi_epi64(t9, t11);
        Vec u12 = _mm512_unpacklo_epi64(t12, t14);
        Vec u13 = _mm512_unpackhi_epi64(t12, t14);
        Vec u14 = _mm512_unpacklo_epi64(t13, t15);
        Vec u15 = _mm512_unpackhi_epi64(t13, t15);

        Vec v0 = _mm512_shuffle_i32x4(u0, u4, 0x44);
        Vec v1 = _mm512_shuffle_i32x4(u0, u4, 0xEE);
        Vec v2 = _mm512_shuffle_i32x4(u1, u5, 0x44);
        Vec v3 = _mm512_shuffle_i32x4(u1, u5, 0xEE);
        Vec v4 = _mm512_shuffle_i32x4(u2, u6, 0x44);
        Vec v5 = _mm512_shuffle_i32x4(u2, u6, 0xEE);
        Vec v6 = _mm512_shuffle_i32x4(u3, u7, 0x44);
        Vec v7 = _mm512_shuffle_i32x4(u3, u7, 0xEE);
        Vec v8 = _mm512_shuffle_i32x4(u8, u12, 0x44);
        Vec v9 = _mm512_shuffle_i32x4(u8, u12, 0xEE);
        Vec v10 = _mm512_shuffle_i32x4(u9, u13, 0x44);
        Vec v11 = _mm512_shuffle_i32x4(u9, u13, 0xEE);
        Vec v12 = _mm512_shuffle_i32x4(u10, u14, 0x44);
        Vec v13 = _mm512_shuffle_i32x4(u10, u14, 0xEE);
        Vec v14 = _mm512_shuffle_i32x4(u11, u15, 0x44);
        Vec v15 = _mm512_shuffle_i32x4(u11, u15, 0xEE);

        msg[0] = _mm512_shuffle_epi8(_mm512_shuffle_i32x4(v0, v8, 0x88), bswap);
        msg[4] = _mm512_shuffle_epi8(_mm512_shuffle_i32x4(v0, v8, 0xDD), bswap);
        msg[1] = _mm512_shuffle_epi8(_mm512_shuffle_i32x4(v2, v10, 0x88), bswap);
        msg[5] = _mm512_shuffle_epi8(_mm512_shuffle_i32x4(v2, v10, 0xDD), bswap);
        msg[2] = _mm512_shuffle_epi8(_mm512_shuffle_i32x4(v4, v12, 0x88), bswap);
        msg[6] = _mm512_shuffle_epi8(_mm512_shuffle_i32x4(v4, v12, 0xDD), bswap);
        msg[3] = _mm512_shuffle_epi8(_mm512_shuffle_i32x4(v6, v14, 0x88), bswap);
        msg[7] = _mm512_shuffle_epi8(_mm512_shuffle_i32x4(v6, v14, 0xDD), bswap);
        msg[8] = _mm512_shuffle_epi8(_mm512_shuffle_i32x4(v1, v9, 0x88), bswap);
        msg[12] = _mm512_shuffle_epi8(_mm512_shuffle_i32x4(v1, v9, 0xDD), bswap);
        msg[9] = _mm512_shuffle_epi8(_mm512_shuffle_i32x4(v3, v11, 0x88), bswap);
        msg[13] = _mm512_shuffle_epi8(_mm512_shuffle_i32x4(v3, v11, 0xDD), bswap);
        msg[10] = _mm512_shuffle_epi8(_mm512_shuffle_i32x4(v5, v13, 0x88), bswap);
        msg[14] = _mm512_shuffle_epi8(_mm512_shuffle_i32x4(v5, v13, 0xDD), bswap);
        msg[11] = _mm512_shuffle_epi8(_mm512_shuffle_i32x4(v7, v15, 0x88), bswap);
        msg[15] = _mm512_shuffle_epi8(_mm512_shuffle_i32x4(v7, v15, 0xDD), bswap);
    }
};

class FunctionSHA256Impl : public FunctionSHA256Base
{
public:
    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        return executeSHA256Batch<AVX512SHA256Ops>(arguments, input_rows_count);
    }
};

) // DECLARE_X86_64_V4_SPECIFIC_CODE


/// ============================================================
/// SHA-NI (hardware SHA-256 instructions with in-register tail padding).
///
/// Keeps all operations in 128-bit XMM registers (no 256-bit YMM ops) to avoid AVX-to-SSE
/// transition penalties with legacy-encoded SHA-NI instructions, and constructs the final
/// padded block in registers to avoid stack store-to-load forwarding stalls.
/// ============================================================

DECLARE_X86_64_SHA_SPECIFIC_CODE(

/// Load 0..7 bytes in little-endian layout and append 0x80 at byte index `n`, in scalar registers.
static ALWAYS_INLINE uint64_t sha256NiLoadPartial8WithPad(const uint8_t * p, size_t n)
{
    uint64_t v = 0;
    size_t shift = 0;
    if (n & 4)
    {
        uint32_t w;
        std::memcpy(&w, p, 4);
        v = w;
        p += 4;
        shift = 32;
    }
    if (n & 2)
    {
        uint16_t h;
        std::memcpy(&h, p, 2);
        v |= static_cast<uint64_t>(h) << shift;
        p += 2;
        shift += 16;
    }
    if (n & 1)
    {
        v |= static_cast<uint64_t>(*p) << shift;
        shift += 8;
    }
    v |= static_cast<uint64_t>(0x80) << shift;
    return v;
}

/// Load 0..15 bytes + trailing 0x80 directly into a big-endian-word-swapped XMM register.
static ALWAYS_INLINE __m128i sha256NiLoadPartial16WithPad(const uint8_t * p, size_t n, __m128i shuf_mask)
{
    uint64_t lo;
    uint64_t hi;
    if (n < 8)
    {
        lo = sha256NiLoadPartial8WithPad(p, n);
        hi = 0;
    }
    else
    {
        std::memcpy(&lo, p, 8);
        hi = sha256NiLoadPartial8WithPad(p + 8, n - 8);
    }
    return _mm_shuffle_epi8(_mm_set_epi64x(static_cast<int64_t>(hi), static_cast<int64_t>(lo)), shuf_mask);
}

static inline ALWAYS_INLINE void sha256NiRoundStep(
    __m128i & state0, __m128i & state1, __m128i & cur, __m128i & nxt, __m128i & prev1, size_t kidx)
{
    __m128i msg = _mm_add_epi32(cur, _mm_load_si128(reinterpret_cast<const __m128i *>(SHA256_K.data() + kidx)));
    state1 = _mm_sha256rnds2_epu32(state1, state0, msg);
    __m128i tmp = _mm_alignr_epi8(cur, prev1, 4);
    nxt = _mm_add_epi32(nxt, tmp);
    nxt = _mm_sha256msg2_epu32(nxt, cur);
    msg = _mm_shuffle_epi32(msg, 0x0E);
    state0 = _mm_sha256rnds2_epu32(state0, state1, msg);
    prev1 = _mm_sha256msg1_epu32(prev1, cur);
}

static inline ALWAYS_INLINE void sha256NiCompressRegs(
    __m128i & state0, __m128i & state1, __m128i msg0, __m128i msg1, __m128i msg2, __m128i msg3)
{
    const __m128i abef_save = state0;
    const __m128i cdgh_save = state1;
    __m128i msg;
    __m128i tmp;

    /// Rounds 0..3
    msg = _mm_add_epi32(msg0, _mm_load_si128(reinterpret_cast<const __m128i *>(SHA256_K.data() + 0)));
    state1 = _mm_sha256rnds2_epu32(state1, state0, msg);
    msg = _mm_shuffle_epi32(msg, 0x0E);
    state0 = _mm_sha256rnds2_epu32(state0, state1, msg);

    /// Rounds 4..7
    msg = _mm_add_epi32(msg1, _mm_load_si128(reinterpret_cast<const __m128i *>(SHA256_K.data() + 4)));
    state1 = _mm_sha256rnds2_epu32(state1, state0, msg);
    msg = _mm_shuffle_epi32(msg, 0x0E);
    state0 = _mm_sha256rnds2_epu32(state0, state1, msg);
    msg0 = _mm_sha256msg1_epu32(msg0, msg1);

    /// Rounds 8..11
    msg = _mm_add_epi32(msg2, _mm_load_si128(reinterpret_cast<const __m128i *>(SHA256_K.data() + 8)));
    state1 = _mm_sha256rnds2_epu32(state1, state0, msg);
    msg = _mm_shuffle_epi32(msg, 0x0E);
    state0 = _mm_sha256rnds2_epu32(state0, state1, msg);
    msg1 = _mm_sha256msg1_epu32(msg1, msg2);

    /// Rounds 12..15
    msg = _mm_add_epi32(msg3, _mm_load_si128(reinterpret_cast<const __m128i *>(SHA256_K.data() + 12)));
    state1 = _mm_sha256rnds2_epu32(state1, state0, msg);
    tmp = _mm_alignr_epi8(msg3, msg2, 4);
    msg0 = _mm_add_epi32(msg0, tmp);
    msg0 = _mm_sha256msg2_epu32(msg0, msg3);
    msg = _mm_shuffle_epi32(msg, 0x0E);
    state0 = _mm_sha256rnds2_epu32(state0, state1, msg);
    msg2 = _mm_sha256msg1_epu32(msg2, msg3);

    /// Rounds 16..51
    sha256NiRoundStep(state0, state1, msg0, msg1, msg3, 16);
    sha256NiRoundStep(state0, state1, msg1, msg2, msg0, 20);
    sha256NiRoundStep(state0, state1, msg2, msg3, msg1, 24);
    sha256NiRoundStep(state0, state1, msg3, msg0, msg2, 28);

    sha256NiRoundStep(state0, state1, msg0, msg1, msg3, 32);
    sha256NiRoundStep(state0, state1, msg1, msg2, msg0, 36);
    sha256NiRoundStep(state0, state1, msg2, msg3, msg1, 40);
    sha256NiRoundStep(state0, state1, msg3, msg0, msg2, 44);

    sha256NiRoundStep(state0, state1, msg0, msg1, msg3, 48);

    /// Rounds 52..55
    msg = _mm_add_epi32(msg1, _mm_load_si128(reinterpret_cast<const __m128i *>(SHA256_K.data() + 52)));
    state1 = _mm_sha256rnds2_epu32(state1, state0, msg);
    tmp = _mm_alignr_epi8(msg1, msg0, 4);
    msg2 = _mm_add_epi32(msg2, tmp);
    msg2 = _mm_sha256msg2_epu32(msg2, msg1);
    msg = _mm_shuffle_epi32(msg, 0x0E);
    state0 = _mm_sha256rnds2_epu32(state0, state1, msg);

    /// Rounds 56..59
    msg = _mm_add_epi32(msg2, _mm_load_si128(reinterpret_cast<const __m128i *>(SHA256_K.data() + 56)));
    state1 = _mm_sha256rnds2_epu32(state1, state0, msg);
    tmp = _mm_alignr_epi8(msg2, msg1, 4);
    msg3 = _mm_add_epi32(msg3, tmp);
    msg3 = _mm_sha256msg2_epu32(msg3, msg2);
    msg = _mm_shuffle_epi32(msg, 0x0E);
    state0 = _mm_sha256rnds2_epu32(state0, state1, msg);

    /// Rounds 60..63
    msg = _mm_add_epi32(msg3, _mm_load_si128(reinterpret_cast<const __m128i *>(SHA256_K.data() + 60)));
    state1 = _mm_sha256rnds2_epu32(state1, state0, msg);
    msg = _mm_shuffle_epi32(msg, 0x0E);
    state0 = _mm_sha256rnds2_epu32(state0, state1, msg);

    state0 = _mm_add_epi32(state0, abef_save);
    state1 = _mm_add_epi32(state1, cdgh_save);
}

static ALWAYS_INLINE void sha256NiCompressMem(
    __m128i & state0, __m128i & state1, const uint8_t * blk, __m128i shuf_mask)
{
    __m128i m0 = _mm_shuffle_epi8(_mm_loadu_si128(reinterpret_cast<const __m128i *>(blk + 0)), shuf_mask);
    __m128i m1 = _mm_shuffle_epi8(_mm_loadu_si128(reinterpret_cast<const __m128i *>(blk + 16)), shuf_mask);
    __m128i m2 = _mm_shuffle_epi8(_mm_loadu_si128(reinterpret_cast<const __m128i *>(blk + 32)), shuf_mask);
    __m128i m3 = _mm_shuffle_epi8(_mm_loadu_si128(reinterpret_cast<const __m128i *>(blk + 48)), shuf_mask);
    sha256NiCompressRegs(state0, state1, m0, m1, m2, m3);
}

static ALWAYS_INLINE void sha256NiHashOne(const uint8_t * data, size_t len, uint8_t * out)
{
    const __m128i shuf_mask = _mm_set_epi8(12, 13, 14, 15, 8, 9, 10, 11, 4, 5, 6, 7, 0, 1, 2, 3);
    const __m128i rev_bswap = _mm_set_epi8(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15);
    __m128i state0 = _mm_set_epi32(
        static_cast<int>(SHA256_H0), static_cast<int>(SHA256_H1),
        static_cast<int>(SHA256_H4), static_cast<int>(SHA256_H5));
    __m128i state1 = _mm_set_epi32(
        static_cast<int>(SHA256_H2), static_cast<int>(SHA256_H3),
        static_cast<int>(SHA256_H6), static_cast<int>(SHA256_H7));

    size_t remaining = len;
    const uint8_t * p = data;
    while (remaining >= 64)
    {
        sha256NiCompressMem(state0, state1, p, shuf_mask);
        p += 64;
        remaining -= 64;
    }

    const uint64_t bit_len = static_cast<uint64_t>(len) << 3;
    const int bit_lo = static_cast<int>(bit_len & 0xFFFFFFFFu);
    const int bit_hi = static_cast<int>(bit_len >> 32);
    const __m128i zero = _mm_setzero_si128();

    if (remaining < 16)
    {
        __m128i m0 = sha256NiLoadPartial16WithPad(p, remaining, shuf_mask);
        __m128i m3 = _mm_set_epi32(bit_lo, bit_hi, 0, 0);
        sha256NiCompressRegs(state0, state1, m0, zero, zero, m3);
    }
    else if (remaining < 32)
    {
        __m128i m0 = _mm_shuffle_epi8(_mm_loadu_si128(reinterpret_cast<const __m128i *>(p)), shuf_mask);
        __m128i m1 = sha256NiLoadPartial16WithPad(p + 16, remaining - 16, shuf_mask);
        __m128i m3 = _mm_set_epi32(bit_lo, bit_hi, 0, 0);
        sha256NiCompressRegs(state0, state1, m0, m1, zero, m3);
    }
    else if (remaining < 48)
    {
        __m128i m0 = _mm_shuffle_epi8(_mm_loadu_si128(reinterpret_cast<const __m128i *>(p)), shuf_mask);
        __m128i m1 = _mm_shuffle_epi8(_mm_loadu_si128(reinterpret_cast<const __m128i *>(p + 16)), shuf_mask);
        __m128i m2 = sha256NiLoadPartial16WithPad(p + 32, remaining - 32, shuf_mask);
        __m128i m3 = _mm_set_epi32(bit_lo, bit_hi, 0, 0);
        sha256NiCompressRegs(state0, state1, m0, m1, m2, m3);
    }
    else if (remaining < 56)
    {
        __m128i m0 = _mm_shuffle_epi8(_mm_loadu_si128(reinterpret_cast<const __m128i *>(p)), shuf_mask);
        __m128i m1 = _mm_shuffle_epi8(_mm_loadu_si128(reinterpret_cast<const __m128i *>(p + 16)), shuf_mask);
        __m128i m2 = _mm_shuffle_epi8(_mm_loadu_si128(reinterpret_cast<const __m128i *>(p + 32)), shuf_mask);
        uint64_t lo = sha256NiLoadPartial8WithPad(p + 48, remaining - 48);
        uint32_t w12 = __builtin_bswap32(static_cast<uint32_t>(lo));
        uint32_t w13 = __builtin_bswap32(static_cast<uint32_t>(lo >> 32));
        __m128i m3 = _mm_set_epi32(bit_lo, bit_hi, static_cast<int>(w13), static_cast<int>(w12));
        sha256NiCompressRegs(state0, state1, m0, m1, m2, m3);
    }
    else
    {
        __m128i m0 = _mm_shuffle_epi8(_mm_loadu_si128(reinterpret_cast<const __m128i *>(p)), shuf_mask);
        __m128i m1 = _mm_shuffle_epi8(_mm_loadu_si128(reinterpret_cast<const __m128i *>(p + 16)), shuf_mask);
        __m128i m2 = _mm_shuffle_epi8(_mm_loadu_si128(reinterpret_cast<const __m128i *>(p + 32)), shuf_mask);
        __m128i m3 = sha256NiLoadPartial16WithPad(p + 48, remaining - 48, shuf_mask);
        sha256NiCompressRegs(state0, state1, m0, m1, m2, m3);
        sha256NiCompressRegs(state0, state1, zero, zero, zero, _mm_set_epi32(bit_lo, bit_hi, 0, 0));
    }

    __m128i abcd = _mm_unpackhi_epi64(state1, state0);
    __m128i efgh = _mm_unpacklo_epi64(state1, state0);
    _mm_storeu_si128(reinterpret_cast<__m128i *>(out + 0), _mm_shuffle_epi8(abcd, rev_bswap));
    _mm_storeu_si128(reinterpret_cast<__m128i *>(out + 16), _mm_shuffle_epi8(efgh, rev_bswap));
}

/// Non-inline batch entry point used by unit tests (cannot call ALWAYS_INLINE target("sha") from default code).
[[maybe_unused]] static NO_INLINE void sha256NiComputeBatch(
    const uint8_t * const inputs[], const size_t lengths[], uint8_t * output, size_t actual_count)
{
    for (size_t j = 0; j < actual_count; ++j)
        sha256NiHashOne(inputs[j], lengths[j], output + j * SHA256_DIGEST_LEN);
}

class FunctionSHA256Impl : public FunctionSHA256Base
{
public:
    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        if (const auto * col_from = checkAndGetColumn<ColumnString>(arguments[0].column.get()))
        {
            auto col_to = ColumnFixedString::create(SHA256_DIGEST_LEN);
            auto & chars_to = col_to->getChars();
            chars_to.resize(input_rows_count * SHA256_DIGEST_LEN);

            if (input_rows_count == 0)
                return col_to;

            const auto & data = col_from->getChars();
            const auto & offsets = col_from->getOffsets();
            ColumnString::Offset current_offset = 0;

            for (size_t i = 0; i < input_rows_count; ++i)
            {
                sha256NiHashOne(
                    reinterpret_cast<const uint8_t *>(&data[current_offset]),
                    offsets[i] - current_offset,
                    reinterpret_cast<uint8_t *>(&chars_to[i * SHA256_DIGEST_LEN]));
                current_offset = offsets[i];
            }
            return col_to;
        }

        if (const auto * col_from_fix = checkAndGetColumn<ColumnFixedString>(arguments[0].column.get()))
        {
            auto col_to = ColumnFixedString::create(SHA256_DIGEST_LEN);
            auto & chars_to = col_to->getChars();
            chars_to.resize(input_rows_count * SHA256_DIGEST_LEN);

            const auto * data = reinterpret_cast<const uint8_t *>(col_from_fix->getChars().data());
            size_t row_len = col_from_fix->getN();

            for (size_t i = 0; i < input_rows_count; ++i)
                sha256NiHashOne(data + i * row_len, row_len, reinterpret_cast<uint8_t *>(&chars_to[i * SHA256_DIGEST_LEN]));
            return col_to;
        }

        if (const auto * col_from_ip = checkAndGetColumn<ColumnIPv6>(arguments[0].column.get()))
        {
            auto col_to = ColumnFixedString::create(SHA256_DIGEST_LEN);
            auto & chars_to = col_to->getChars();
            chars_to.resize(input_rows_count * SHA256_DIGEST_LEN);

            const auto * ip_data = reinterpret_cast<const uint8_t *>(col_from_ip->getData().data());
            constexpr size_t ipv6_len = sizeof(IPv6::UnderlyingType);

            for (size_t i = 0; i < input_rows_count; ++i)
                sha256NiHashOne(ip_data + i * ipv6_len, ipv6_len, reinterpret_cast<uint8_t *>(&chars_to[i * SHA256_DIGEST_LEN]));
            return col_to;
        }

        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of first argument of function SHA256", arguments[0].column->getName());
    }
};

) // DECLARE_X86_64_SHA_SPECIFIC_CODE


#ifndef SHA256_GTEST_UNIT_TEST

/// The implementation is picked once from what the CPU (and FIPS setting) supports.
/// Everything except execution comes from the default implementation, which this class derives from.
class FunctionSHA256 : public TargetSpecific::Default::FunctionSHA256Impl
{
public:
    explicit FunctionSHA256([[maybe_unused]] ContextPtr context)
    {
#    if USE_SSL
        if (OpenSSLInitializer::instance().isFIPSEnabled())
        {
            impl = std::make_unique<TargetSpecific::Default::FunctionSHA256OpenSSLImpl>();
            return;
        }
#    endif

#    if USE_X86_64_MULTITARGET_CODE
        if (isArchSupported(TargetArch::x86_64_sha))
        {
            impl = std::make_unique<TargetSpecific::x86_64_sha::FunctionSHA256Impl>();
            return;
        }
        if (isArchSupported(TargetArch::x86_64_v4))
        {
            impl = std::make_unique<TargetSpecific::x86_64_v4::FunctionSHA256Impl>();
            return;
        }
#    endif

        impl = std::make_unique<TargetSpecific::Default::FunctionSHA256Impl>();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        return impl->executeImpl(arguments, result_type, input_rows_count);
    }

    static FunctionPtr create(ContextPtr context) { return std::make_shared<FunctionSHA256>(context); }

private:
    std::unique_ptr<IFunction> impl;
};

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

    factory.registerFunction<FunctionSHA256>(documentation_SHA256);
}

#endif // SHA256_GTEST_UNIT_TEST

}
