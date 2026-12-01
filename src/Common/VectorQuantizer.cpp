#include <base/sanitizer_defs.h>
#include <Common/VectorQuantizer.h>

#include <Common/Exception.h>
#include <Common/HadamardTransform.h>
#include <Common/HashTable/HashMap.h>
#include <Common/LloydMaxQuantizer.h>
#include <Common/TargetSpecific.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstring>
#include <string>
#include <vector>

#include <fmt/format.h>

#if defined(__aarch64__) && defined(__ARM_FEATURE_DOTPROD)
#    include <arm_neon.h>
#endif

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

namespace
{

/// Quantization codecs (flat codecs, i.e. without codebook)
enum class QuantizationMethod : UInt8
{
    TurboQuant = 2, /// https://arxiv.org/abs/2504.19874
    RaBitQ = 3,     /// https://doi.org/10.1145/3654970
    Int8 = 5,
    /// Prefix: store only the leading dimensions (the prefix), quantized to int8 or bfloat16.
    /// For models with Matryoshka embeddings model, the leading bits carry most of the information, so the compression loses only little data
    PrefixInt8 = 6,
    PrefixBf16 = 7,
};

constexpr UInt64 RANDOM_PROJECTION_SEED = 0x9E3779B97F4A7C15ULL;

/// Number of (sign-flip + Hadamard) rounds. Three rounds of HD approximate a random rotation well, so the
/// resulting sign bits behave as random-hyperplane hashes (angular LSH).
constexpr int PROJECTION_ROUNDS = 3;

/// Smallest power of two >= n.
size_t projectionPaddedSize(size_t n)
{
    size_t p = 1;
    while (p < n)
        p <<= 1;
    return p;
}

/// The codec's structured projection uses only +-1 (sign-flip) Hadamard small factors. The order-9
/// Hartley factor that `HadamardTransform::kroneckerFactorFor` also supports is deliberately not used
/// here: stored codes for the affected dimensions (e.g. 1152) must stay stable across releases.
HadamardTransform::KroneckerFactor hadamardFactorFor(size_t dimensions)
{
    const auto factor = HadamardTransform::kroneckerFactorFor(dimensions);
    if (factor.kind != HadamardTransform::SmallFactorKind::Hadamard)
        return {};
    return factor;
}

/// Working dimension of the structured transform: the input dimension itself when it admits an exact Hadamard matrix
/// (`dimensions = 2^k * m`, m in {12, 20} - e.g. 384/768/1536/3072/2560), otherwise the input zero-padded to the next
/// power of two. Using the exact dimension avoids both the padding work and the geometry distortion of padding.
size_t projectionWorkingDim(size_t dimensions)
{
    return hadamardFactorFor(dimensions).m ? dimensions : projectionPaddedSize(dimensions);
}

/// A fast structured random projection: PROJECTION_ROUNDS blocks of (random ±1 diagonal) * Hadamard transform,
/// replacing a dense d*d Gaussian matrix (O(d*d) per vector) with an O(d log d) transform. Returns the concatenated
/// sign-flip diagonals (PROJECTION_ROUNDS * working_dim entries, each +-1), generated deterministically from the seed.
std::vector<float> NO_SANITIZE_UNSIGNED_OVERFLOW generateRandomProjection(size_t dimensions, UInt64 seed = RANDOM_PROJECTION_SEED)
{
    const size_t working_dim = projectionWorkingDim(dimensions);
    std::vector<float> sign_flips(static_cast<size_t>(PROJECTION_ROUNDS) * working_dim);

    /// splitmix64 bit stream -> +-1
    UInt64 state = seed;
    for (auto & value : sign_flips)
    {
        UInt64 z = (state += 0x9E3779B97F4A7C15ULL);
        z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
        z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
        z = z ^ (z >> 31);
        value = (z & 1) ? 1.0f : -1.0f;
    }
    return sign_flips;
}

/// Projects `x` (dimensions elements) using the structured transform into `work`. The first `dimensions` entries of
/// `work` are the projected coordinates whose signs form the code. `work` must have at least `working_dim`
/// (= sign_flips.size() / PROJECTION_ROUNDS) elements. The Hadamard step is the exact Kronecker transform when
/// `dimensions` factors as 2^k * m (m in {12, 20}), otherwise an FWHT over the zero-padded power-of-two working size.
template <typename T>
void applyRandomProjection(const std::vector<float> & sign_flips, const T * x, size_t dimensions, float * work)
{
    const size_t working_dim = sign_flips.size() / PROJECTION_ROUNDS;
    for (size_t i = 0; i < dimensions; ++i)
        work[i] = static_cast<float>(x[i]);
    for (size_t i = dimensions; i < working_dim; ++i)
        work[i] = 0.0f;

    const auto kron = hadamardFactorFor(dimensions);
    const size_t kron_m = kron.m;
    const size_t kron_blocks = kron.blocks;
    HadamardTransform::HmMasks<float> hm;
    if (kron_m)
        HadamardTransform::buildHmMasks<float>(hm, kron_m);
#if defined(__aarch64__)
    const bool is_optimized = HadamardTransform::selectKernel() == HadamardTransform::FwhtKernel::Neon;
#elif defined(__AVX2__)
    const bool is_optimized = HadamardTransform::selectKernel() == HadamardTransform::FwhtKernel::Avx2;
#endif

    for (int round = 0; round < PROJECTION_ROUNDS; ++round)
    {
        const float * flip = sign_flips.data() + static_cast<size_t>(round) * working_dim;
        for (size_t i = 0; i < working_dim; ++i)
            work[i] *= flip[i];

        if (kron_m)
        {
#if defined(__aarch64__)
            if (is_optimized)
                HadamardTransform::kroneckerNeon(work, kron_blocks, kron_m, hm);
            else
                HadamardTransform::kroneckerScalar<float>(work, kron_blocks, kron_m, hm);
#elif defined(__AVX2__)
            if (is_optimized)
                HadamardTransform::kroneckerAvx2(work, kron_blocks, kron_m, hm);
            else
                HadamardTransform::kroneckerScalar<float>(work, kron_blocks, kron_m, hm);
#else
            HadamardTransform::kroneckerScalar<float>(work, kron_blocks, kron_m, hm);
#endif
        }
        else
        {
#if defined(__aarch64__)
            if (is_optimized)
                HadamardTransform::fwhtNeon(work, working_dim);
            else
                HadamardTransform::fwhtScalar(work, working_dim);
#elif defined(__AVX2__)
            if (is_optimized)
                HadamardTransform::fwhtAvx2(work, working_dim);
            else
                HadamardTransform::fwhtScalar(work, working_dim);
#else
            HadamardTransform::fwhtScalar(work, working_dim);
#endif
        }
    }

    /// The Hadamard rounds are unnormalized, so a finite (but large) Float32 input can overflow to Inf/NaN here. The
    /// downstream encoders/scans feed `work` into norms, `std::lround`, and integer casts, so a non-finite value would
    /// be undefined behaviour or a garbage code. Fail loud instead. This is a single linear pass over the used
    /// coordinates, cheap relative to the O(working_dim log working_dim) transform above, and only fires for extreme inputs.
    for (size_t i = 0; i < dimensions; ++i)
        if (!std::isfinite(work[i]))
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Vector for vector similarity index overflowed to a non-finite value during the random projection; "
                "its magnitude is too large for the 'fastknn' projection-based quantizations");
}

/// RaBitQ (1-bit, asymmetric estimator), data-oblivious / no codebook (Gao & Long, "RaBitQ", SIGMOD 2024).
/// After the structured random projection (a random rotation), the data vector is sign-binarized (1 bit/coordinate).
/// RaBitQ additionally stores a per-vector correction factor that turns the sign code into an
/// UNBIASED estimator of the cosine similarity. With `o` the unit (rotated) data vector and `s_i = sign(o_i)`, the
/// stored value is `inv_factor = ||o||_2 / ||o||_1` (note `||o||_2 = 1`, so `factor = sum_i |o_i| >= 1` and
/// `inv_factor` in (0, 1]). The estimator is asymmetric (the query has more resolution than the 1-bit data):
///   cos(o, q) ~= (sum_i s_i * q_i) * (1 / ||q||_2) * inv_factor,    with sum_i s_i * q_i = 2 * sum_{s_i = +1} q_i - sum_i q_i.
/// Layout per vector: `dimensions / 8` packed sign bits, followed by the 4-byte `inv_factor`. The extra factor and the
/// query resolution are what lift recall above plain SimHash.
///
/// The data half `sum_{s_i = +1} q_i` is the inner product of the 1-bit data code with the query. Rather than a
/// full-precision float dot product (which costs like the multi-bit 'turboquant' scan, not like the 1-bit sign scan),
/// the query is uniformly quantized to RABITQ_QUERY_BITS bits and stored "bit-sliced" as one bit-plane per bit. The
/// inner product then reduces to a few AND+popcount passes over the data code (see `RaBitQQuery`), keeping the 1-bit
/// scan in the popcount regime - the same trick RaBitQ/BBQ use to keep it fast.
template <typename T>
void encodeRaBitQ(const std::vector<float> & projection, const T * x, size_t dimensions, float * work, char * dst)
{
    applyRandomProjection(projection, x, dimensions, work);

    const size_t code_bytes = dimensions / 8;
    std::memset(dst, 0, code_bytes);
    double l1 = 0.0;
    double l2sq = 0.0;
    for (size_t i = 0; i < dimensions; ++i)
    {
        const float w = work[i];
        l1 += std::abs(static_cast<double>(w));
        l2sq += static_cast<double>(w) * static_cast<double>(w);
        if (w >= 0.0f)
            dst[i >> 3] |= static_cast<char>(1u << (i & 7u));
    }
    /// inv_factor = ||o||_2 / ||o||_1 = sqrt(l2sq) / l1. A zero vector -> 0 (estimated cosine 0, i.e. distance 1).
    const float inv_factor = (l1 > 0.0) ? static_cast<float>(std::sqrt(l2sq) / l1) : 0.0f;
    std::memcpy(dst + code_bytes, &inv_factor, sizeof(float));
}

/// Number of bits the query is uniformly quantized to for the bit-sliced scan. 4 bits gives the query 16 levels, which
/// (with the per-vector correction factor) keeps the asymmetric estimator's accuracy while making the scan popcount-based.
constexpr int RABITQ_QUERY_BITS = 4;

/// The query side of the RaBitQ estimator, prepared once per query. The (rotated) query is uniformly quantized to
/// RABITQ_QUERY_BITS bits per coordinate: `q_tilde_i = round((q_i - q_min) / delta)` in [0, 2^bits - 1]. It is stored
/// "bit-sliced" as RABITQ_QUERY_BITS bit-planes, each `code_bytes = dimensions / 8` bytes with the same bit layout as a
/// data code (coordinate i -> byte i/8, bit i%8). `q_total = sum_i q_i` and `inv_qnorm = 1 / ||q||_2` use the exact
/// (un-quantized) query so only the data-code inner product is approximate.
struct RaBitQQuery
{
    std::vector<UInt8> planes; /// RABITQ_QUERY_BITS * code_bytes, plane j at offset j * code_bytes
    size_t code_bytes = 0;
    float delta = 0.0f;
    float q_min = 0.0f;
    float q_total = 0.0f;
    float inv_qnorm = 0.0f;
};

/// Build the bit-sliced query from a (rotated, full-precision) query vector `q` of `dimensions` coordinates.
RaBitQQuery buildRaBitQQuery(const float * q, size_t dimensions)
{
    RaBitQQuery out;
    out.code_bytes = dimensions / 8;
    out.planes.assign(static_cast<size_t>(RABITQ_QUERY_BITS) * out.code_bytes, 0);

    double total = 0.0;
    double sumsq = 0.0;
    float q_min = q[0];
    float q_max = q[0];
    for (size_t i = 0; i < dimensions; ++i)
    {
        total += static_cast<double>(q[i]);
        sumsq += static_cast<double>(q[i]) * static_cast<double>(q[i]);
        q_min = std::min(q_min, q[i]);
        q_max = std::max(q_max, q[i]);
    }
    out.q_total = static_cast<float>(total);
    out.inv_qnorm = (sumsq > 0.0) ? static_cast<float>(1.0 / std::sqrt(sumsq)) : 0.0f;
    out.q_min = q_min;

    constexpr int levels = (1 << RABITQ_QUERY_BITS) - 1; /// 15 for 4 bits
    const float range = q_max - q_min;
    out.delta = (range > 0.0f) ? (range / static_cast<float>(levels)) : 0.0f;
    const float inv_delta = (out.delta > 0.0f) ? (1.0f / out.delta) : 0.0f;

    for (size_t i = 0; i < dimensions; ++i)
    {
        int q_tilde = static_cast<int>(std::lround((q[i] - q_min) * inv_delta));
        q_tilde = std::clamp(q_tilde, 0, levels);
        for (int j = 0; j < RABITQ_QUERY_BITS; ++j)
            if ((q_tilde >> j) & 1)
                out.planes[static_cast<size_t>(j) * out.code_bytes + (i >> 3)] |= static_cast<UInt8>(1u << (i & 7u));
    }
    return out;
}

/// Reconstruct `sum_i s_i * q_i` (the inner product of the +-1 sign code with the bit-sliced query) from the popcounts.
/// `pc = popcount(code)` = number of +1 sign bits; `weighted = sum_j 2^j * popcount(code AND query_plane_j)`. This is
/// the shared estimator core used by both 'rabitq' and 'turboquant' (which sums two such dots).
float raBitQNumeratorFromCounts(const RaBitQQuery & q, UInt64 pc, UInt64 weighted)
{
    /// sum_i b_i * q_tilde_i = sum_j 2^j * popcount(code AND plane_j) = weighted; approx sum over set bits of q_i:
    ///   sum_{b_i=1} q_i ~= delta * weighted + q_min * pc.
    const float sum_set = q.delta * static_cast<float>(weighted) + q.q_min * static_cast<float>(pc);
    return 2.0f * sum_set - q.q_total; /// sum_i s_i * q_i
}

#if defined(__aarch64__) || USE_X86_64_MULTITARGET_CODE
/// `RABITQ_TAIL_MASK + 32 - w + n` is w bytes: w - n zeros, then n bytes 0xFF that keep the last n bytes of a w-byte step.
alignas(64) constexpr UInt8 RABITQ_TAIL_MASK[64] = {
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
    0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF};

/// `raBitQNumerator` counting `sizeof(Words)` bytes per step in vector registers; requires `q.code_bytes >= sizeof(Words)`.
template <typename Words>
ALWAYS_INLINE float raBitQNumeratorVector(const RaBitQQuery & q, const char * code)
{
    const size_t code_bytes = q.code_bytes;
    const UInt8 * planes = q.planes.data();
    Words pc_lanes = {};
    Words plane_lanes[RABITQ_QUERY_BITS] = {};
    auto count_step = [&](size_t pos, Words keep) ALWAYS_INLINE
    {
        Words code_words;
        std::memcpy(&code_words, code + pos, sizeof(code_words));
        code_words &= keep;
        pc_lanes += __builtin_elementwise_popcount(code_words);
        for (int j = 0; j < RABITQ_QUERY_BITS; ++j)
        {
            Words plane_words;
            std::memcpy(&plane_words, planes + static_cast<size_t>(j) * code_bytes + pos, sizeof(plane_words));
            plane_lanes[j] += __builtin_elementwise_popcount(code_words & plane_words);
        }
    };
    const size_t full_bytes = code_bytes / sizeof(Words) * sizeof(Words);
    for (size_t b = 0; b < full_bytes; b += sizeof(Words))
        count_step(b, ~Words{});
    if (const size_t rest = code_bytes - full_bytes)
    {
        /// The last `sizeof(Words)` bytes, with the bytes already counted masked out: cheaper than scalar loops for the rest.
        Words keep;
        std::memcpy(&keep, RABITQ_TAIL_MASK + sizeof(RABITQ_TAIL_MASK) / 2 - sizeof(Words) + rest, sizeof(keep));
        count_step(code_bytes - sizeof(Words), keep);
    }
    Words weighted_lanes = plane_lanes[0];
    for (int j = 1; j < RABITQ_QUERY_BITS; ++j)
        weighted_lanes += plane_lanes[j] << j;
    return raBitQNumeratorFromCounts(q, __builtin_reduce_add(pc_lanes), __builtin_reduce_add(weighted_lanes));
}
#endif

#if USE_X86_64_MULTITARGET_CODE
/// AVX-512 VPOPCNTDQ counts the bits of each 32-bit lane of a 32-byte word with one instruction.
X86_64_ICELAKE_FUNCTION_SPECIFIC_ATTRIBUTE float raBitQNumeratorIcelake(const RaBitQQuery & q, const char * code)
{
    return raBitQNumeratorVector<UInt32 __attribute__((ext_vector_type(8)))>(q, code);
}
#endif

/// Bit-sliced dot: AND+popcount the +-1 sign code against each query bit-plane and return `sum_i s_i * q_i`. `code`
/// points at `q.code_bytes` packed sign bits (no trailing factor is read here).
float raBitQNumerator(const RaBitQQuery & q, const char * code)
{
#if defined(__aarch64__)
    /// AArch64 has no scalar popcount instruction, so count 16 bytes at a time in vector registers.
    if (q.code_bytes >= 16)
        return raBitQNumeratorVector<UInt32 __attribute__((ext_vector_type(4)))>(q, code);
#elif USE_X86_64_MULTITARGET_CODE
    if (q.code_bytes >= 32 && isArchSupported(TargetArch::x86_64_icelake))
        return raBitQNumeratorIcelake(q, code);
#endif
    const size_t code_bytes = q.code_bytes;
    const UInt8 * planes = q.planes.data();
    UInt64 pc = 0;
    UInt64 plane_pc[RABITQ_QUERY_BITS] = {};
    size_t b = 0;
    for (; b + 8 <= code_bytes; b += 8)
    {
        UInt64 cw = 0;
        std::memcpy(&cw, code + b, sizeof(cw));
        pc += static_cast<UInt64>(std::popcount(cw));
        for (int j = 0; j < RABITQ_QUERY_BITS; ++j)
        {
            UInt64 pw = 0;
            std::memcpy(&pw, planes + static_cast<size_t>(j) * code_bytes + b, sizeof(pw));
            plane_pc[j] += static_cast<UInt64>(std::popcount(cw & pw));
        }
    }
    for (; b < code_bytes; ++b)
    {
        const unsigned cw = static_cast<UInt8>(code[b]);
        pc += static_cast<UInt64>(std::popcount(cw));
        for (int j = 0; j < RABITQ_QUERY_BITS; ++j)
            plane_pc[j] += static_cast<UInt64>(std::popcount(cw & static_cast<unsigned>(planes[static_cast<size_t>(j) * code_bytes + b])));
    }
    UInt64 weighted = 0;
    for (int j = 0; j < RABITQ_QUERY_BITS; ++j)
        weighted += plane_pc[j] << j;
    return raBitQNumeratorFromCounts(q, pc, weighted);
}

#if defined(__aarch64__) && defined(__ARM_FEATURE_DOTPROD)
/// The counts of `raBitQNumerator` for the R codes `code + r * stride`, which share the loads of the query planes. The
/// plane counts are weighted inside UDOT, so a row needs two accumulators instead of five. Requires `q.code_bytes >= 16`.
template <size_t R>
void raBitQCountsOfRows(const RaBitQQuery & q, const char * code, size_t stride, UInt64 * pc, UInt64 * weighted)
{
    using Bytes = uint8_t __attribute__((ext_vector_type(16)));
    using Lanes = UInt32 __attribute__((ext_vector_type(4)));
    /// The only intrinsic: the vector builtins reach UDOT only with the weight 1 (the popcount of 32-bit lanes).
    auto weighted_dot = [](Lanes acc, Bytes counts, uint8_t weight) ALWAYS_INLINE
    {
        return std::bit_cast<Lanes>(vdotq_u32(
            std::bit_cast<uint32x4_t>(acc), std::bit_cast<uint8x16_t>(counts), std::bit_cast<uint8x16_t>(Bytes(weight))));
    };
    const size_t code_bytes = q.code_bytes;
    const UInt8 * planes = q.planes.data();
    Lanes pc_lanes[R] = {};
    Lanes weighted_lanes[R] = {};
    auto count_step = [&](size_t pos, Bytes keep) ALWAYS_INLINE
    {
        Bytes plane_words[RABITQ_QUERY_BITS];
        for (int j = 0; j < RABITQ_QUERY_BITS; ++j)
            std::memcpy(&plane_words[j], planes + static_cast<size_t>(j) * code_bytes + pos, sizeof(Bytes));
        for (size_t r = 0; r < R; ++r)
        {
            Bytes code_words;
            std::memcpy(&code_words, code + r * stride + pos, sizeof(code_words));
            code_words &= keep;
            pc_lanes[r] += __builtin_elementwise_popcount(std::bit_cast<Lanes>(code_words));
            for (int j = 0; j < RABITQ_QUERY_BITS; ++j)
                weighted_lanes[r] = weighted_dot(
                    weighted_lanes[r], __builtin_elementwise_popcount(code_words & plane_words[j]), static_cast<uint8_t>(1u << j));
        }
    };
    const size_t full_bytes = code_bytes / sizeof(Bytes) * sizeof(Bytes);
    for (size_t b = 0; b < full_bytes; b += sizeof(Bytes))
        count_step(b, ~Bytes{});
    if (const size_t rest = code_bytes - full_bytes)
    {
        Bytes keep;
        std::memcpy(&keep, RABITQ_TAIL_MASK + sizeof(RABITQ_TAIL_MASK) / 2 - sizeof(Bytes) + rest, sizeof(keep));
        count_step(code_bytes - sizeof(Bytes), keep);
    }
    for (size_t r = 0; r < R; ++r)
    {
        pc[r] = __builtin_reduce_add(pc_lanes[r]);
        weighted[r] = __builtin_reduce_add(weighted_lanes[r]);
    }
}
#endif

float raBitQDistanceFromNumerator(const RaBitQQuery & q, const char * code, float numerator)
{
    float inv_factor = NAN;
    std::memcpy(&inv_factor, code + q.code_bytes, sizeof(float));
    /// Clamp the estimated cosine to a valid range; the unbiased RaBitQ estimator can fall outside [-1, 1] for some
    /// vectors, which would otherwise make the public `cosineDistance` estimate negative or exceed 2.
    const float cosine = std::clamp(numerator * q.inv_qnorm * inv_factor, -1.0f, 1.0f);
    return 1.0f - cosine;
}

/// 'rabitq' estimator -> cosineDistance.
float raBitQDistance(const RaBitQQuery & q, const char * code)
{
    return raBitQDistanceFromNumerator(q, code, raBitQNumerator(q, code));
}

/// 'turboquant': TurboQuant_mse at 2 bits (https://arxiv.org/abs/2504.19874). Each rotated coordinate, scaled to ~N(0, 1),
/// gets the 2-bit Lloyd-Max level SIGN_WEIGHT * s + LOW_WEIGHT * l (s, l = the sign and low bit as +-1). Layout: d/8 sign
/// bits (the 'rabitq' code), d/8 low bits, then -1 / <level, o>: negative, unlike the `gamma` of the previous format.
constexpr double TURBOQUANT_INNER_LEVEL = 0.4527800346364921;
constexpr double TURBOQUANT_OUTER_LEVEL = 1.510417608499096;
constexpr double TURBOQUANT_BOUNDARY = (TURBOQUANT_INNER_LEVEL + TURBOQUANT_OUTER_LEVEL) / 2;
constexpr float TURBOQUANT_SIGN_WEIGHT = static_cast<float>(TURBOQUANT_BOUNDARY);
constexpr float TURBOQUANT_LOW_WEIGHT = static_cast<float>((TURBOQUANT_OUTER_LEVEL - TURBOQUANT_INNER_LEVEL) / 2);

template <typename T>
void encodeTurboQuant(const std::vector<float> & projection, const T * x, size_t dimensions, float * work, char * dst)
{
    applyRandomProjection(projection, x, dimensions, work);
    double norm_sq = 0.0;
    for (size_t i = 0; i < dimensions; ++i)
        norm_sq += static_cast<double>(work[i]) * static_cast<double>(work[i]);
    const double scale = (norm_sq > 0.0) ? std::sqrt(static_cast<double>(dimensions) / norm_sq) : 0.0;

    const size_t code_bytes = dimensions / 8;
    std::memset(dst, 0, 2 * code_bytes);
    double level_dot = 0.0; /// sum_i level_i * v_i, i.e. sqrt(dimensions) * <level, o>
    for (size_t i = 0; i < dimensions; ++i)
    {
        const bool positive = work[i] >= 0.0f;
        const double v = static_cast<double>(work[i]) * scale;
        const bool low = v >= (positive ? TURBOQUANT_BOUNDARY : -TURBOQUANT_BOUNDARY);
        level_dot += ((positive == low) ? TURBOQUANT_OUTER_LEVEL : TURBOQUANT_INNER_LEVEL) * std::abs(v);
        if (positive)
            dst[i >> 3] |= static_cast<char>(1u << (i & 7u));
        if (low)
            dst[code_bytes + (i >> 3)] |= static_cast<char>(1u << (i & 7u));
    }
    const float inv_factor = (level_dot > 0.0) ? static_cast<float>(std::sqrt(static_cast<double>(dimensions)) / level_dot) : 0.0f;
    const float negated_inv_factor = -inv_factor;
    std::memcpy(dst + 2 * code_bytes, &negated_inv_factor, sizeof(float));
}

float turboQuantDistanceFromDots(const RaBitQQuery & q, const char * code, float sign_dot, float low_dot)
{
    float negated_inv_factor = NAN;
    std::memcpy(&negated_inv_factor, code + 2 * q.code_bytes, sizeof(float));
    if (!std::signbit(negated_inv_factor))
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "The codes of Quantized('turboquant') were written in the format of an older version. Re-encode them with "
            "OPTIMIZE TABLE ... FINAL, or disable the setting vector_search_use_quantized_codes");
    const float inv_factor = -negated_inv_factor;
    const float cosine = std::clamp(
        (TURBOQUANT_SIGN_WEIGHT * sign_dot + TURBOQUANT_LOW_WEIGHT * low_dot) * q.inv_qnorm * inv_factor, -1.0f, 1.0f);
    return 1.0f - cosine;
}

float turboQuantDistance(const RaBitQQuery & q, const char * code)
{
    const float sign_dot = raBitQNumerator(q, code);
    const float low_dot = raBitQNumerator(q, code + q.code_bytes);
    return turboQuantDistanceFromDots(q, code, sign_dot, low_dot);
}


}

namespace
{
QuantizationMethod methodToCodec(std::string_view method)
{
    if (method == "turboquant")
        return QuantizationMethod::TurboQuant;
    if (method == "rabitq")
        return QuantizationMethod::RaBitQ;
    if (method == "int8")
        return QuantizationMethod::Int8;
    if (method == "prefix_int8")
        return QuantizationMethod::PrefixInt8;
    if (method == "prefix_bf16")
        return QuantizationMethod::PrefixBf16;
    throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown quantization method '{}'", method);
}
}

bool VectorQuantizer::supportsL2(std::string_view method)
{
    /// `rabitq` and `turboquant` are sign/rotation cosine estimators. They do not retain the vector norm, so their
    /// approximate distance can only rank by ang.
    return method == "int8" || method == "prefix_int8" || method == "prefix_bf16";
}

std::string VectorQuantizer::validateParams(std::string_view method, size_t dimensions, size_t bits)
{
    const QuantizationMethod codec = methodToCodec(method);

    if (dimensions == 0)
        return "The number of dimensions must be greater than zero";

    /// Sanity-check against absurd values generated by fuzzers
    static constexpr size_t MAX_DIMENSIONS = 1u << 20; /// 1,048,576
    if (dimensions > MAX_DIMENSIONS)
        return fmt::format("the number of dimensions ({}) exceeds the maximum {}", dimensions, MAX_DIMENSIONS);

    /// 'turboquant' and 'rabitq' pack their codes 8 coordinates to the byte, They require that teh dimension is multiple of 8.
    if ((codec == QuantizationMethod::TurboQuant || codec == QuantizationMethod::RaBitQ)
        && dimensions % 8 != 0)
        return fmt::format("method '{}' requires the number of dimensions to be a multiple of 8, got {}", method, dimensions);

    /// For the prefix methods `bits` is the number of leading dimensions stored (the prefix); it must be in (0, dimensions].
    if ((codec == QuantizationMethod::PrefixInt8 || codec == QuantizationMethod::PrefixBf16) && (bits < 1 || bits > dimensions))
        return fmt::format("method '{}' requires the number of leading dimensions to be in [1, {}], got {}", method, dimensions, bits);

    return {};
}

size_t VectorQuantizer::bytesPerVector(std::string_view method, size_t dimensions, size_t bits)
{
    switch (methodToCodec(method))
    {
        case QuantizationMethod::TurboQuant:
            return dimensions / 4 + sizeof(float);
        case QuantizationMethod::RaBitQ:
            return dimensions / 8 + sizeof(float);
        case QuantizationMethod::Int8:
            /// One Int8 Lloyd-Max code per coordinate, followed by the 4-byte original L2 norm.
            return dimensions + sizeof(float);
        case QuantizationMethod::PrefixInt8:
            /// `bits` int8 codes of the leading dimensions, followed by the 4-byte per-vector scale.
            return bits + sizeof(float);
        case QuantizationMethod::PrefixBf16:
            /// `bits` leading dimensions as bfloat16 (2 bytes each).
            return bits * 2;
    }
    return 0;
}

struct VectorQuantizer::Encoder
{
    QuantizationMethod codec = QuantizationMethod::RaBitQ;
    size_t dimensions = 0;
    size_t bits = 0;
    std::vector<float> projection;   /// rabitq/turboquant/int8: the (HD)^3 projection
    std::vector<float> work;         /// per-vector scratch for the rotated vector
};

void VectorQuantizer::EncoderDeleter::operator()(Encoder * ptr) const noexcept { delete ptr; }

VectorQuantizer::EncoderPtr VectorQuantizer::createEncoder(std::string_view method, size_t dimensions, size_t bits)
{
    EncoderPtr encoder(new Encoder());
    encoder->codec = methodToCodec(method);
    encoder->dimensions = dimensions;
    encoder->bits = bits;
    /// The projection is a deterministic function of (method, dimensions, seed) only, so it is generated once here and
    /// reused for every vector rather than regenerated per row - the data-independent analogue of the pq Encoder. The
    /// prefix methods need no projection.
    switch (encoder->codec)
    {
        case QuantizationMethod::RaBitQ:
        case QuantizationMethod::TurboQuant:
        case QuantizationMethod::Int8:
            encoder->projection = generateRandomProjection(dimensions);
            encoder->work.resize(encoder->projection.size() / PROJECTION_ROUNDS);
            break;
        case QuantizationMethod::PrefixInt8:
        case QuantizationMethod::PrefixBf16:
            break;
    }
    return encoder;
}

void VectorQuantizer::encode(Encoder & encoder, const float * vec, char * dst)
{
    const size_t dimensions = encoder.dimensions;
    const size_t bits = encoder.bits;
    switch (encoder.codec)
    {
        case QuantizationMethod::RaBitQ:
            encodeRaBitQ(encoder.projection, vec, dimensions, encoder.work.data(), dst);
            return;
        case QuantizationMethod::TurboQuant:
            encodeTurboQuant(encoder.projection, vec, dimensions, encoder.work.data(), dst);
            return;
        case QuantizationMethod::PrefixInt8:
        {
            /// Store the leading `bits` dimensions as int8 with a per-vector symmetric scale (max|x| over the prefix),
            /// followed by the 4-byte scale. Robust to any vector magnitude. Non-finite prefix values are skipped in the
            /// scale and encoded as 0 (the full-precision vector is stored verbatim, so the exact rescore is unaffected);
            /// this keeps the encoding deterministic and avoids std::lround(NaN), whose result is implementation-defined.
            float scale = 0.0f;
            for (size_t i = 0; i < bits; ++i)
                if (std::isfinite(vec[i]))
                    scale = std::max(scale, std::abs(vec[i]));
            const float inv = (scale > 0.0f) ? 127.0f / scale : 0.0f;
            for (size_t i = 0; i < bits; ++i)
            {
                const float scaled = vec[i] * inv;
                const int q = std::isfinite(scaled) ? static_cast<int>(std::lround(scaled)) : 0;
                dst[i] = static_cast<char>(static_cast<Int8>(std::clamp(q, -127, 127)));
            }
            std::memcpy(dst + bits, &scale, sizeof(float));
            return;
        }
        case QuantizationMethod::PrefixBf16:
        {
            /// Store the leading `bits` dimensions as bfloat16 (the top 16 bits of the float32, round-to-nearest-even).
            for (size_t i = 0; i < bits; ++i)
            {
                UInt32 u = 0;
                std::memcpy(&u, &vec[i], sizeof(float));
                /// A NaN is kept as a quiet NaN of the same sign: rounding its payload could turn it into an infinity, and
                /// overflows 32 bits for a negative NaN. Rounding any other value stays within 32 bits.
                const UInt16 b = (u & 0x7FFFFFFFu) > 0x7F800000u
                    ? static_cast<UInt16>((u >> 16) | 0x0040u)
                    : static_cast<UInt16>((u + 0x7FFFu + ((u >> 16) & 1u)) >> 16);
                std::memcpy(dst + i * 2, &b, sizeof(UInt16));
            }
            return;
        }
        case QuantizationMethod::Int8:
        {
            double norm_sq = 0.0;
            for (size_t i = 0; i < dimensions; ++i)
                norm_sq += static_cast<double>(vec[i]) * static_cast<double>(vec[i]);
            const float norm = static_cast<float>(std::sqrt(norm_sq));

            applyRandomProjection(encoder.projection, vec, dimensions, encoder.work.data());
            double rnorm_sq = 0.0;
            for (size_t i = 0; i < dimensions; ++i)
                rnorm_sq += static_cast<double>(encoder.work[i]) * static_cast<double>(encoder.work[i]);

            /// Scale the rotated vector so each kept coordinate is ~N(0, 1): unit-normalize the rotated vector (each of
            /// its `dimensions` coordinates then has variance 1/dimensions) and multiply by sqrt(dimensions). Lloyd-Max
            /// is the MSE-optimal scalar quantizer for that standard-normal coordinate distribution.
            const float scale = (rnorm_sq > 0.0)
                ? static_cast<float>(std::sqrt(static_cast<double>(dimensions) / rnorm_sq))
                : 0.0f;
            for (size_t i = 0; i < dimensions; ++i)
                dst[i] = static_cast<char>(LloydMax::quantize(encoder.work[i] * scale));
            std::memcpy(dst + dimensions, &norm, sizeof(float));
            return;
        }
    }
}

void VectorQuantizer::encode(std::string_view method, const float * vec, size_t dimensions, size_t bits, char * dst)
{
    auto encoder = createEncoder(method, dimensions, bits);
    encode(*encoder, vec, dst);
}

/// The query side of the 'int8' Lloyd-Max estimator: the unit-normalized rotated query direction (kept in full
/// precision - the estimator is asymmetric, only the data is quantized), plus the constants to turn the reconstructed
/// inner product into an L2 or cosine distance.
struct Int8Query
{
    std::vector<float> q_dir;   /// unit-normalized rotated query, `dimensions` floats
    float inv_sqrt_d = 0.0f;    /// 1 / sqrt(dimensions): rescales the dequantized data direction back to unit norm
    bool is_l2 = false;
    float q_norm = 0.0f;        /// ||q|| of the original query (L2 only)
    float q_norm_sq = 0.0f;
    size_t dimensions = 0;
};

/// Prepared query state for computing approximate distances from codes.
struct VectorQuantizer::Query
{
    QuantizationMethod codec = QuantizationMethod::RaBitQ;
    size_t dimensions = 0;
    size_t bits = 0;
    size_t code_bytes = 0;
    RaBitQQuery rabitq;
    Int8Query int8;
    /// `prefix`: the leading `bits` dimensions of the query (full precision), its prefix norm, and the metric.
    std::vector<float> mrl_query;
    float mrl_query_norm = 0.0f;
    bool is_l2 = false;
};

void VectorQuantizer::QueryDeleter::operator()(const Query * ptr) const noexcept { delete ptr; }

VectorQuantizer::QueryPtr VectorQuantizer::prepareQuery(std::string_view method, const float * ref, size_t dimensions, size_t bits, bool is_l2)
{
    auto query = std::make_unique<Query>();
    query->codec = methodToCodec(method);
    query->dimensions = dimensions;
    query->bits = bits;

    double ref_norm_sq = 0.0;
    for (size_t i = 0; i < dimensions; ++i)
        ref_norm_sq += static_cast<double>(ref[i]) * static_cast<double>(ref[i]);
    const float ref_norm = static_cast<float>(std::sqrt(ref_norm_sq));

    switch (query->codec)
    {
        case QuantizationMethod::RaBitQ:
        case QuantizationMethod::TurboQuant:
        {
            query->code_bytes = (query->codec == QuantizationMethod::TurboQuant ? dimensions / 4 : dimensions / 8) + sizeof(float);
            const std::vector<float> projection = generateRandomProjection(dimensions);
            std::vector<float> work(projection.size() / PROJECTION_ROUNDS);
            applyRandomProjection(projection, ref, dimensions, work.data());
            /// A unit query keeps the Float32 sums of the estimator finite for any finite reference.
            double rnorm_sq = 0.0;
            for (size_t i = 0; i < dimensions; ++i)
                rnorm_sq += static_cast<double>(work[i]) * static_cast<double>(work[i]);
            const double inv_rnorm = (rnorm_sq > 0.0) ? 1.0 / std::sqrt(rnorm_sq) : 0.0;
            for (size_t i = 0; i < dimensions; ++i)
                work[i] = static_cast<float>(static_cast<double>(work[i]) * inv_rnorm);
            query->rabitq = buildRaBitQQuery(work.data(), dimensions);
            break;
        }
        case QuantizationMethod::PrefixInt8:
        case QuantizationMethod::PrefixBf16:
        {
            /// Distance is computed on the leading `bits` dimensions only (the stored prefix), against the query's prefix.
            query->code_bytes = (query->codec == QuantizationMethod::PrefixInt8) ? bits : bits * 2;
            query->mrl_query.assign(ref, ref + bits);
            double pn = 0.0;
            for (size_t i = 0; i < bits; ++i)
                pn += static_cast<double>(ref[i]) * static_cast<double>(ref[i]);
            query->mrl_query_norm = static_cast<float>(std::sqrt(pn));
            query->is_l2 = is_l2;
            break;
        }
        case QuantizationMethod::Int8:
        {
            query->code_bytes = dimensions; /// Int8 codes; the 4-byte norm factor follows.
            const std::vector<float> projection = generateRandomProjection(dimensions);
            std::vector<float> work(projection.size() / PROJECTION_ROUNDS);
            applyRandomProjection(projection, ref, dimensions, work.data());
            double rnorm_sq = 0.0;
            for (size_t i = 0; i < dimensions; ++i)
                rnorm_sq += static_cast<double>(work[i]) * static_cast<double>(work[i]);
            const float inv_rnorm = (rnorm_sq > 0.0) ? static_cast<float>(1.0 / std::sqrt(rnorm_sq)) : 0.0f;
            query->int8.q_dir.resize(dimensions);
            for (size_t i = 0; i < dimensions; ++i)
                query->int8.q_dir[i] = work[i] * inv_rnorm;
            query->int8.inv_sqrt_d = (dimensions > 0) ? static_cast<float>(1.0 / std::sqrt(static_cast<double>(dimensions))) : 0.0f;
            query->int8.is_l2 = is_l2;
            query->int8.q_norm = ref_norm;
            query->int8.q_norm_sq = ref_norm * ref_norm;
            query->int8.dimensions = dimensions;
            break;
        }
    }
    return QueryPtr(query.release());
}

namespace
{

/// Each row keeps its own sums in the single-row order, so `distances` equals `distance`; never split or reorder them.
constexpr size_t FLAT_CODE_ROWS_PER_STEP = 4;

template <size_t R>
void int8Distances(const Int8Query & iq, const char * code, size_t stride, float * out)
{
    /// Reconstruct the data direction from the codes (LloydMax::dequantize(code_i) ~ sqrt(d) * data_dir_i) and
    /// take its inner product with the unit-normalized query direction; the rotation is orthogonal, so this
    /// inner product estimates cos(data, query).
    float dot[R] = {};
    for (size_t i = 0; i < iq.dimensions; ++i)
    {
        const float q = iq.q_dir[i];
        for (size_t r = 0; r < R; ++r)
            dot[r] += LloydMax::dequantize(static_cast<Int8>(code[r * stride + i])) * q;
    }
    for (size_t r = 0; r < R; ++r)
    {
        float ip = std::clamp(dot[r] * iq.inv_sqrt_d, -1.0f, 1.0f);

        float norm_x = 0.0f;
        std::memcpy(&norm_x, code + r * stride + iq.dimensions, sizeof(float));

        if (iq.is_l2)
            out[r] = iq.q_norm_sq + norm_x * norm_x - 2.0f * iq.q_norm * norm_x * ip;
        else
            out[r] = 1.0f - ip;
    }
}

/// Decode the stored prefix and compute L2 (squared, monotone for ranking) or cosine distance against the
/// query's prefix.
template <size_t R, bool is_int8, bool is_l2>
void prefixDistances(const VectorQuantizer::Query & query, const char * code, size_t stride, float * out)
{
    const size_t n = query.mrl_query.size();
    const float * q = query.mrl_query.data();

    float scale[R] = {};
    if constexpr (is_int8)
        for (size_t r = 0; r < R; ++r)
            std::memcpy(&scale[r], code + r * stride + n, sizeof(float));

    auto decoded = [&](size_t r, size_t i) -> float
    {
        const char * row = code + r * stride;
        if constexpr (is_int8)
        {
            return static_cast<float>(static_cast<Int8>(row[i])) * scale[r] / 127.0f;
        }
        else
        {
            UInt16 b = 0;
            std::memcpy(&b, row + i * 2, sizeof(UInt16));
            UInt32 u = static_cast<UInt32>(b) << 16;
            float f = 0.0f;
            std::memcpy(&f, &u, sizeof(float));
            return f;
        }
    };

    if constexpr (is_l2)
    {
        float d[R] = {};
        for (size_t i = 0; i < n; ++i)
            for (size_t r = 0; r < R; ++r)
            {
                const float e = q[i] - decoded(r, i);
                d[r] += e * e;
            }
        for (size_t r = 0; r < R; ++r)
            out[r] = d[r]; /// squared L2 over the prefix; monotone in the true prefix distance for ranking
    }
    else
    {
        float dot[R] = {};
        float xn2[R] = {};
        for (size_t i = 0; i < n; ++i)
            for (size_t r = 0; r < R; ++r)
            {
                const float x = decoded(r, i);
                dot[r] += q[i] * x;
                xn2[r] += x * x;
            }
        for (size_t r = 0; r < R; ++r)
        {
            const float denom = query.mrl_query_norm * std::sqrt(xn2[r]);
            const float cosine = (denom > 0.0f) ? std::clamp(dot[r] / denom, -1.0f, 1.0f) : 0.0f;
            out[r] = 1.0f - cosine;
        }
    }
}

template <size_t R>
void prefixDistancesFor(const VectorQuantizer::Query & query, const char * code, size_t stride, float * out)
{
    const bool is_int8 = query.codec == QuantizationMethod::PrefixInt8;
    if (is_int8)
        query.is_l2 ? prefixDistances<R, true, true>(query, code, stride, out) : prefixDistances<R, true, false>(query, code, stride, out);
    else
        query.is_l2 ? prefixDistances<R, false, true>(query, code, stride, out) : prefixDistances<R, false, false>(query, code, stride, out);
}

#if defined(__aarch64__) && defined(__ARM_FEATURE_DOTPROD)
template <size_t R>
void popcountDistances(const VectorQuantizer::Query & query, const char * code, size_t stride, float * out)
{
    const RaBitQQuery & q = query.rabitq;
    UInt64 pc[R];
    UInt64 weighted[R];
    raBitQCountsOfRows<R>(q, code, stride, pc, weighted);
    if (query.codec == QuantizationMethod::RaBitQ)
    {
        for (size_t r = 0; r < R; ++r)
            out[r] = raBitQDistanceFromNumerator(q, code + r * stride, raBitQNumeratorFromCounts(q, pc[r], weighted[r]));
        return;
    }
    UInt64 low_pc[R];
    UInt64 low_weighted[R];
    raBitQCountsOfRows<R>(q, code + q.code_bytes, stride, low_pc, low_weighted);
    for (size_t r = 0; r < R; ++r)
        out[r] = turboQuantDistanceFromDots(q, code + r * stride,
            raBitQNumeratorFromCounts(q, pc[r], weighted[r]), raBitQNumeratorFromCounts(q, low_pc[r], low_weighted[r]));
}
#endif

}

float VectorQuantizer::distance(const Query & query, const char * code)
{
    float result = 0.0f;
    switch (query.codec)
    {
        case QuantizationMethod::RaBitQ:
            return raBitQDistance(query.rabitq, code);
        case QuantizationMethod::TurboQuant:
            return turboQuantDistance(query.rabitq, code);
        case QuantizationMethod::PrefixInt8:
        case QuantizationMethod::PrefixBf16:
            prefixDistancesFor<1>(query, code, 0, &result);
            return result;
        case QuantizationMethod::Int8:
            int8Distances<1>(query.int8, code, 0, &result);
            return result;
    }
    return result;
}

void VectorQuantizer::distances(const Query & query, const char * codes, size_t stride, size_t rows, float * out)
{
    auto by_steps = [&](auto && kernel)
    {
        size_t row = 0;
        for (; row + FLAT_CODE_ROWS_PER_STEP <= rows; row += FLAT_CODE_ROWS_PER_STEP)
            kernel.template operator()<FLAT_CODE_ROWS_PER_STEP>(codes + row * stride, out + row);
        for (; row < rows; ++row)
            kernel.template operator()<1>(codes + row * stride, out + row);
    };

    switch (query.codec)
    {
        case QuantizationMethod::Int8:
            by_steps([&]<size_t R>(const char * code, float * res) { int8Distances<R>(query.int8, code, stride, res); });
            return;
        case QuantizationMethod::PrefixInt8:
        case QuantizationMethod::PrefixBf16:
            by_steps([&]<size_t R>(const char * code, float * res) { prefixDistancesFor<R>(query, code, stride, res); });
            return;
        case QuantizationMethod::RaBitQ:
        case QuantizationMethod::TurboQuant:
#if defined(__aarch64__) && defined(__ARM_FEATURE_DOTPROD)
            if (query.rabitq.code_bytes >= 16)
            {
                by_steps([&]<size_t R>(const char * code, float * res) { popcountDistances<R>(query, code, stride, res); });
                return;
            }
#endif
            break;
    }
    for (size_t row = 0; row < rows; ++row)
        out[row] = distance(query, codes + row * stride);
}

}
