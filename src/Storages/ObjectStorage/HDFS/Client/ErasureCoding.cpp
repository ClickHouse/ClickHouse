#include <Storages/ObjectStorage/HDFS/Client/ErasureCoding.h>

#include <Common/Exception.h>

#include <Poco/String.h>

#include <array>
#include <cstring>

#if defined(__AVX2__)
#    include <immintrin.h>
#elif defined(__SSSE3__)
#    include <tmmintrin.h>
#elif defined(__aarch64__) && defined(__ARM_NEON)
#    include <arm_neon.h>
#endif


namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace HDFS
{

namespace
{

/// The arithmetic of GF(2^8) with the primitive polynomial x^8 + x^4 + x^3 + x^2 + 1 (0x11D) and the generator 2,
/// the same as `GF256` in Hadoop.
struct GaloisField
{
    std::array<UInt8, 256> exp{};
    std::array<UInt8, 256> log{};
    std::array<std::array<UInt8, 256>, 256> mul{};

    GaloisField()
    {
        UInt32 x = 1;
        for (size_t i = 0; i < 255; ++i)
        {
            exp[i] = static_cast<UInt8>(x);
            log[x] = static_cast<UInt8>(i);
            x <<= 1;
            if (x & 0x100)
                x ^= 0x11D;
        }
        exp[255] = exp[0];

        for (size_t a = 1; a < 256; ++a)
            for (size_t b = 1; b < 256; ++b)
                mul[a][b] = exp[(log[a] + log[b]) % 255];
    }

    UInt8 inverse(UInt8 a) const
    {
        return a == 0 ? 0 : exp[(255 - log[a]) % 255];
    }
};

const GaloisField & gf()
{
    static const GaloisField field;
    return field;
}

/// `out ^= coefficient * in`
void multiplyAdd(UInt8 coefficient, const UInt8 * in, UInt8 * out, size_t size)
{
    if (coefficient == 0)
        return;
    if (coefficient == 1)
    {
        for (size_t i = 0; i < size; ++i)
            out[i] ^= in[i];
        return;
    }
    const auto & row = gf().mul[coefficient];
    size_t i = 0;

    /// The product is linear, so it is the sum of the products with the low and the high nibbles of a byte,
    /// and a shuffle of 16 bytes looks up 16 of them at once, the same as in ISA-L.
    alignas(16) UInt8 low[16];
    alignas(16) UInt8 high[16];
    for (size_t n = 0; n < 16; ++n)
    {
        low[n] = row[n];
        high[n] = row[n << 4];
    }
#if defined(__AVX2__)
    const __m256i low_table_256 = _mm256_broadcastsi128_si256(_mm_load_si128(reinterpret_cast<const __m128i *>(low)));
    const __m256i high_table_256 = _mm256_broadcastsi128_si256(_mm_load_si128(reinterpret_cast<const __m128i *>(high)));
    const __m256i mask_256 = _mm256_set1_epi8(0x0F);
    for (; i + 32 <= size; i += 32)
    {
        const __m256i x = _mm256_loadu_si256(reinterpret_cast<const __m256i *>(in + i));
        const __m256i product = _mm256_xor_si256(
            _mm256_shuffle_epi8(low_table_256, _mm256_and_si256(x, mask_256)),
            _mm256_shuffle_epi8(high_table_256, _mm256_and_si256(_mm256_srli_epi64(x, 4), mask_256)));
        __m256i * dst = reinterpret_cast<__m256i *>(out + i);
        _mm256_storeu_si256(dst, _mm256_xor_si256(_mm256_loadu_si256(dst), product));
    }
#endif
#if defined(__SSSE3__)
    const __m128i low_table = _mm_load_si128(reinterpret_cast<const __m128i *>(low));
    const __m128i high_table = _mm_load_si128(reinterpret_cast<const __m128i *>(high));
    const __m128i mask = _mm_set1_epi8(0x0F);
    for (; i + 16 <= size; i += 16)
    {
        const __m128i x = _mm_loadu_si128(reinterpret_cast<const __m128i *>(in + i));
        const __m128i product = _mm_xor_si128(
            _mm_shuffle_epi8(low_table, _mm_and_si128(x, mask)),
            _mm_shuffle_epi8(high_table, _mm_and_si128(_mm_srli_epi64(x, 4), mask)));
        __m128i * dst = reinterpret_cast<__m128i *>(out + i);
        _mm_storeu_si128(dst, _mm_xor_si128(_mm_loadu_si128(dst), product));
    }
#elif defined(__aarch64__) && defined(__ARM_NEON)
    const uint8x16_t low_table = vld1q_u8(low);
    const uint8x16_t high_table = vld1q_u8(high);
    const uint8x16_t mask = vdupq_n_u8(0x0F);
    for (; i + 16 <= size; i += 16)
    {
        const uint8x16_t x = vld1q_u8(in + i);
        const uint8x16_t product = veorq_u8(vqtbl1q_u8(low_table, vandq_u8(x, mask)), vqtbl1q_u8(high_table, vshrq_n_u8(x, 4)));
        vst1q_u8(out + i, veorq_u8(vld1q_u8(out + i), product));
    }
#endif
    for (; i < size; ++i)
        out[i] ^= row[in[i]];
}

/// Reed-Solomon with the Cauchy matrix, the same as `RSRawEncoder` and `RSRawDecoder` in Hadoop.
class ReedSolomonCoder : public ErasureCoder
{
public:
    ReedSolomonCoder(size_t data_units_, size_t parity_units_)
        : data_units(data_units_)
        , parity_units(parity_units_)
        , matrix((data_units + parity_units) * data_units)
    {
        /// The identity on top, and 1 / (i ^ j) for the parity rows: `RSUtil.genCauchyMatrix`.
        for (size_t i = 0; i < data_units; ++i)
            matrix[i * data_units + i] = 1;
        for (size_t i = data_units; i < data_units + parity_units; ++i)
            for (size_t j = 0; j < data_units; ++j)
                matrix[i * data_units + j] = gf().inverse(static_cast<UInt8>(i ^ j));
    }

    void encode(const VectorWithMemoryTracking<const UInt8 *> & data, const VectorWithMemoryTracking<UInt8 *> & parity, size_t size) const override
    {
        for (size_t p = 0; p < parity_units; ++p)
        {
            memset(parity[p], 0, size);
            for (size_t j = 0; j < data_units; ++j)
                multiplyAdd(matrix[(data_units + p) * data_units + j], data[j], parity[p], size);
        }
    }

    void decode(const VectorWithMemoryTracking<const UInt8 *> & inputs, const VectorWithMemoryTracking<size_t> & erased,
        const VectorWithMemoryTracking<UInt8 *> & outputs, size_t size) const override
    {
        /// The first `data_units` available units, and the rows of the encoding matrix for them.
        VectorWithMemoryTracking<size_t> valid;
        for (size_t i = 0; i < inputs.size() && valid.size() < data_units; ++i)
        {
            if (inputs[i])
                valid.push_back(i);
        }
        if (valid.size() < data_units)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Not enough units to decode: {} of {}", valid.size(), data_units);

        VectorWithMemoryTracking<UInt8> sub_matrix(data_units * data_units);
        for (size_t i = 0; i < data_units; ++i)
            for (size_t j = 0; j < data_units; ++j)
                sub_matrix[i * data_units + j] = matrix[valid[i] * data_units + j];
        const VectorWithMemoryTracking<UInt8> inverted = invert(std::move(sub_matrix));

        /// The data unit `e` is the row `e` of the inverted matrix applied to the valid units,
        /// and the parity unit `e` is its row of the encoding matrix applied to the decoded data units.
        VectorWithMemoryTracking<UInt8> row(data_units);
        for (size_t n = 0; n < erased.size(); ++n)
        {
            const size_t e = erased[n];
            if (e < data_units)
            {
                for (size_t i = 0; i < data_units; ++i)
                    row[i] = inverted[e * data_units + i];
            }
            else
            {
                for (size_t i = 0; i < data_units; ++i)
                {
                    UInt8 s = 0;
                    for (size_t j = 0; j < data_units; ++j)
                        s ^= gf().mul[inverted[j * data_units + i]][matrix[e * data_units + j]];
                    row[i] = s;
                }
            }

            memset(outputs[n], 0, size);
            for (size_t i = 0; i < data_units; ++i)
                multiplyAdd(row[i], inputs[valid[i]], outputs[n], size);
        }
    }

private:
    /// Gauss-Jordan elimination, the same as `GF256.gfInvertMatrix`.
    VectorWithMemoryTracking<UInt8> invert(VectorWithMemoryTracking<UInt8> in) const
    {
        const size_t n = data_units;
        VectorWithMemoryTracking<UInt8> out(n * n);
        for (size_t i = 0; i < n; ++i)
            out[i * n + i] = 1;

        for (size_t i = 0; i < n; ++i)
        {
            if (in[i * n + i] == 0)
            {
                size_t j = i + 1;
                while (j < n && in[j * n + i] == 0)
                    ++j;
                if (j == n)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "The matrix of the erasure code is singular");
                for (size_t k = 0; k < n; ++k)
                {
                    std::swap(in[i * n + k], in[j * n + k]);
                    std::swap(out[i * n + k], out[j * n + k]);
                }
            }

            const UInt8 inverse = gf().inverse(in[i * n + i]);
            for (size_t j = 0; j < n; ++j)
            {
                in[i * n + j] = gf().mul[in[i * n + j]][inverse];
                out[i * n + j] = gf().mul[out[i * n + j]][inverse];
            }

            for (size_t j = 0; j < n; ++j)
            {
                if (j == i)
                    continue;
                const UInt8 factor = in[j * n + i];
                if (factor == 0)
                    continue;
                for (size_t k = 0; k < n; ++k)
                {
                    in[j * n + k] ^= gf().mul[factor][in[i * n + k]];
                    out[j * n + k] ^= gf().mul[factor][out[i * n + k]];
                }
            }
        }
        return out;
    }

    const size_t data_units;
    const size_t parity_units;
    /// The encoding matrix of (data_units + parity_units) rows and data_units columns.
    VectorWithMemoryTracking<UInt8> matrix;
};

/// The single parity unit is the XOR of the data units, the same as `XORRawEncoder` and `XORRawDecoder` in Hadoop.
class XORCoder : public ErasureCoder
{
public:
    explicit XORCoder(size_t data_units_) : data_units(data_units_) {}

    void encode(const VectorWithMemoryTracking<const UInt8 *> & data, const VectorWithMemoryTracking<UInt8 *> & parity, size_t size) const override
    {
        memset(parity[0], 0, size);
        for (size_t j = 0; j < data_units; ++j)
            multiplyAdd(1, data[j], parity[0], size);
    }

    void decode(const VectorWithMemoryTracking<const UInt8 *> & inputs, const VectorWithMemoryTracking<size_t> & erased,
        const VectorWithMemoryTracking<UInt8 *> & outputs, size_t size) const override
    {
        if (erased.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The XOR code can reconstruct one unit, requested {}", erased.size());
        memset(outputs[0], 0, size);
        for (size_t i = 0; i < inputs.size(); ++i)
        {
            if (i == erased[0])
                continue;
            if (!inputs[i])
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Not enough units to decode the XOR code");
            multiplyAdd(1, inputs[i], outputs[0], size);
        }
    }

private:
    const size_t data_units;
};

}


void checkErasureCodingPolicy(const ErasureCodingPolicy & policy)
{
    /// The sum is computed in 64 bits, so it does not wrap around for the values from the server.
    if (policy.data_units == 0 || policy.parity_units == 0 || static_cast<UInt64>(policy.data_units) + policy.parity_units > 32 || policy.cell_size == 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid erasure coding policy {} (id {}): {} data units, {} parity units, cell size {}",
            policy.name, policy.id, policy.data_units, policy.parity_units, policy.cell_size);
}

std::unique_ptr<ErasureCoder> createErasureCoder(const ErasureCodingPolicy & policy)
{
    checkErasureCodingPolicy(policy);
    if (Poco::icompare(policy.codec, "rs") == 0)
        return std::make_unique<ReedSolomonCoder>(policy.data_units, policy.parity_units);
    if (Poco::icompare(policy.codec, "xor") == 0)
    {
        if (policy.parity_units != 1)
            throw Exception(ErrorCodes::INCORRECT_DATA, "The XOR erasure coding policy {} has {} parity units, expected 1", policy.name, policy.parity_units);
        return std::make_unique<XORCoder>(policy.data_units);
    }
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The erasure coding codec {} of the policy {} is not supported", policy.codec, policy.name);
}

UInt64 getInternalBlockLength(UInt64 group_length, UInt64 cell_size, UInt64 data_units, UInt64 index)
{
    const UInt64 stripe_size = cell_size * data_units;
    const UInt64 last_stripe_length = group_length % stripe_size;
    if (last_stripe_length == 0)
        return group_length / data_units;

    const UInt64 stripes = (group_length - 1) / stripe_size + 1;
    /// The parity units have the length of the first data unit.
    UInt64 last_cell = last_stripe_length;
    if (index < data_units)
        last_cell = last_stripe_length > index * cell_size ? last_stripe_length - index * cell_size : 0;
    return (stripes - 1) * cell_size + std::min(last_cell, cell_size);
}

}

}
