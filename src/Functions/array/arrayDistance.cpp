#include <Columns/ColumnArray.h>
#include <Columns/IColumn.h>
#include <Common/TargetSpecific.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/getLeastSupertype.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/checkLpNormPArgument.h>
#include <base/simd.h>

#include <cmath>
#include <limits>

#if USE_X86_64_MULTITARGET_CODE
#include <immintrin.h>
#endif

namespace DB
{
namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int LOGICAL_ERROR;
    extern const int SIZES_OF_ARRAYS_DONT_MATCH;
}

#if USE_X86_64_MULTITARGET_CODE
/// Widen 16 packed `BFloat16` to `Float32` without AVX512-BF16: a `BFloat16` is the upper 16 bits of the
/// corresponding `Float32`, so zero-extend each 16-bit value to 32 bits and shift it into the high half.
/// Uses only AVX-512F/BW, so it runs on all `x86-64-v4` CPUs (not just AVX512-BF16 ones), and it is faster
/// than the native `dpbf16` / BFloat16->Float32 convert instructions, which are throughput-limited.
X86_64_V4_FUNCTION_SPECIFIC_ATTRIBUTE static inline __m512 loadBFloat16AsFloat32(const BFloat16 * p)
{
    const __m256i raw = _mm256_loadu_si256(reinterpret_cast<const __m256i *>(p));
    return _mm512_castsi512_ps(_mm512_slli_epi32(_mm512_cvtepu16_epi32(raw), 16));
}
#endif

struct L1Distance
{
    static constexpr auto name = "L1";

    struct ConstParams {};

    template <typename FloatType>
    struct State
    {
        FloatType sum{};
    };

    template <typename ResultType>
    static void accumulate(State<ResultType> & state, ResultType x, ResultType y, const ConstParams &)
    {
        state.sum += std::fabs(x - y);
    }

    template <typename ResultType>
    static void combine(State<ResultType> & state, const State<ResultType> & other_state, const ConstParams &)
    {
        state.sum += other_state.sum;
    }

    template <typename ResultType>
    static ResultType finalize(const State<ResultType> & state, const ConstParams &)
    {
        return state.sum;
    }
};

struct L2Distance
{
    static constexpr auto name = "L2";

    struct ConstParams {};

    template <typename FloatType>
    struct State
    {
        FloatType sum{};
    };

    template <typename ResultType>
    static void accumulate(State<ResultType> & state, ResultType x, ResultType y, const ConstParams &)
    {
        state.sum += (x - y) * (x - y);
    }

    template <typename ResultType>
    static void combine(State<ResultType> & state, const State<ResultType> & other_state, const ConstParams &)
    {
        state.sum += other_state.sum;
    }

#if USE_X86_64_MULTITARGET_CODE
    template <typename ResultType>
    X86_64_V4_FUNCTION_SPECIFIC_ATTRIBUTE static void accumulateCombineF32F64(
        const ResultType * __restrict data_x,
        const ResultType * __restrict data_y,
        size_t i_max,
        size_t & i_x,
        size_t & i_y,
        State<ResultType> & state)
    {
        static constexpr bool is_float32 = std::is_same_v<ResultType, Float32>;

        __m512 sums;
        if constexpr (is_float32)
            sums = _mm512_setzero_ps();
        else
            sums = _mm512_setzero_pd();

        constexpr size_t n = sizeof(__m512) / sizeof(ResultType);

        for (; i_x + n <= i_max; i_x += n, i_y += n)
        {
            if constexpr (is_float32)
            {
                __m512 x = _mm512_loadu_ps(data_x + i_x);
                __m512 y = _mm512_loadu_ps(data_y + i_y);
                __m512 differences = _mm512_sub_ps(x, y);
                sums = _mm512_fmadd_ps(differences, differences, sums);
            }
            else
            {
                __m512 x = _mm512_loadu_pd(data_x + i_x);
                __m512 y = _mm512_loadu_pd(data_y + i_y);
                __m512 differences = _mm512_sub_pd(x, y);
                sums = _mm512_fmadd_pd(differences, differences, sums);
            }
        }

        if constexpr (is_float32)
            state.sum = _mm512_reduce_add_ps(sums);
        else
            state.sum = _mm512_reduce_add_pd(sums);
    }

    X86_64_V4_FUNCTION_SPECIFIC_ATTRIBUTE static State<Float32> accumulateCombineBF16(
        const BFloat16 * __restrict data_x,
        const BFloat16 * __restrict data_y,
        size_t i_max,
        size_t & i_x,
        size_t & i_y)
    {
        __m512 sums = _mm512_setzero_ps();

        constexpr size_t n = sizeof(__m512) / sizeof(Float32);

        for (; i_x + n <= i_max; i_x += n, i_y += n)
        {
            __m512 differences = _mm512_sub_ps(loadBFloat16AsFloat32(data_x + i_x), loadBFloat16AsFloat32(data_y + i_y));
            sums = _mm512_fmadd_ps(differences, differences, sums);
        }

        State<Float32> state;
        state.sum = _mm512_reduce_add_ps(sums);
        return state;
    }
#endif

    template <typename ResultType>
    static ResultType finalize(const State<ResultType> & state, const ConstParams &)
    {
        return std::sqrt(state.sum);
    }
};

struct L2SquaredDistance : L2Distance
{
    static constexpr auto name = "L2Squared";

    template <typename ResultType>
    static ResultType finalize(const State<ResultType> & state, const ConstParams &)
    {
        return state.sum;
    }
};

struct LpDistance
{
    static constexpr auto name = "Lp";

    struct ConstParams
    {
        Float64 power;
        Float64 inverted_power;
    };

    template <typename FloatType>
    struct State
    {
        FloatType sum{};
    };

    template <typename ResultType>
    static void accumulate(State<ResultType> & state, ResultType x, ResultType y, const ConstParams & params)
    {
        state.sum += static_cast<ResultType>(std::pow(static_cast<double>(std::fabs(x - y)), params.power));
    }

    template <typename ResultType>
    static void combine(State<ResultType> & state, const State<ResultType> & other_state, const ConstParams &)
    {
        state.sum += other_state.sum;
    }

    template <typename ResultType>
    static ResultType finalize(const State<ResultType> & state, const ConstParams & params)
    {
        return static_cast<ResultType>(std::pow(static_cast<double>(state.sum), params.inverted_power));
    }
};

struct LinfDistance
{
    static constexpr auto name = "Linf";

    struct ConstParams {};

    template <typename FloatType>
    struct State
    {
        FloatType dist{};
    };

    template <typename ResultType>
    static void accumulate(State<ResultType> & state, ResultType x, ResultType y, const ConstParams &)
    {
        state.dist = std::fmax(state.dist, std::fabs(x - y));
    }

    template <typename ResultType>
    static void combine(State<ResultType> & state, const State<ResultType> & other_state, const ConstParams &)
    {
        state.dist = std::fmax(state.dist, other_state.dist);
    }

    template <typename ResultType>
    static ResultType finalize(const State<ResultType> & state, const ConstParams &)
    {
        return state.dist;
    }
};

struct CosineDistance
{
    static constexpr auto name = "Cosine";

    struct ConstParams {};

    template <typename FloatType>
    struct State
    {
        FloatType dot_prod{};
        FloatType x_squared{};
        FloatType y_squared{};
    };

    template <typename ResultType>
    static void accumulate(State<ResultType> & state, ResultType x, ResultType y, const ConstParams &)
    {
        state.dot_prod += x * y;
        state.x_squared += x * x;
        state.y_squared += y * y;
    }

    template <typename ResultType>
    static void combine(State<ResultType> & state, const State<ResultType> & other_state, const ConstParams &)
    {
        state.dot_prod += other_state.dot_prod;
        state.x_squared += other_state.x_squared;
        state.y_squared += other_state.y_squared;
    }

#if USE_X86_64_MULTITARGET_CODE
    template <typename ResultType>
    X86_64_V4_FUNCTION_SPECIFIC_ATTRIBUTE static void accumulateCombineF32F64(
        const ResultType * __restrict data_x,
        const ResultType * __restrict data_y,
        size_t i_max,
        size_t & i_x,
        size_t & i_y,
        State<ResultType> & state)
    {
        static constexpr bool is_float32 = std::is_same_v<ResultType, Float32>;

        __m512 dot_products;
        __m512 x_squareds;
        __m512 y_squareds;

        if constexpr (is_float32)
        {
            dot_products = _mm512_setzero_ps();
            x_squareds = _mm512_setzero_ps();
            y_squareds = _mm512_setzero_ps();
        }
        else
        {
            dot_products = _mm512_setzero_pd();
            x_squareds = _mm512_setzero_pd();
            y_squareds = _mm512_setzero_pd();
        }

        constexpr size_t n = sizeof(__m512) / sizeof(ResultType);

        for (; i_x + n <= i_max; i_x += n, i_y += n)
        {
            if constexpr (is_float32)
            {
                __m512 x = _mm512_loadu_ps(data_x + i_x);
                __m512 y = _mm512_loadu_ps(data_y + i_y);
                dot_products = _mm512_fmadd_ps(x, y, dot_products);
                x_squareds = _mm512_fmadd_ps(x, x, x_squareds);
                y_squareds = _mm512_fmadd_ps(y, y, y_squareds);
            }
            else
            {
                __m512 x = _mm512_loadu_pd(data_x + i_x);
                __m512 y = _mm512_loadu_pd(data_y + i_y);
                dot_products = _mm512_fmadd_pd(x, y, dot_products);
                x_squareds = _mm512_fmadd_pd(x, x, x_squareds);
                y_squareds = _mm512_fmadd_pd(y, y, y_squareds);
            }
        }

        if constexpr (is_float32)
        {
            state.dot_prod = _mm512_reduce_add_ps(dot_products);
            state.x_squared = _mm512_reduce_add_ps(x_squareds);
            state.y_squared = _mm512_reduce_add_ps(y_squareds);
        }
        else
        {
            state.dot_prod = _mm512_reduce_add_pd(dot_products);
            state.x_squared = _mm512_reduce_add_pd(x_squareds);
            state.y_squared = _mm512_reduce_add_pd(y_squareds);
        }
    }

    X86_64_V4_FUNCTION_SPECIFIC_ATTRIBUTE static State<Float32> accumulateCombineBF16(
        const BFloat16 * __restrict data_x,
        const BFloat16 * __restrict data_y,
        size_t i_max,
        size_t & i_x,
        size_t & i_y)
    {
        __m512 dot_products = _mm512_setzero_ps();
        __m512 x_squareds = _mm512_setzero_ps();
        __m512 y_squareds = _mm512_setzero_ps();

        constexpr size_t n = sizeof(__m512) / sizeof(Float32);

        for (; i_x + n <= i_max; i_x += n, i_y += n)
        {
            __m512 x = loadBFloat16AsFloat32(data_x + i_x);
            __m512 y = loadBFloat16AsFloat32(data_y + i_y);
            dot_products = _mm512_fmadd_ps(x, y, dot_products);
            x_squareds = _mm512_fmadd_ps(x, x, x_squareds);
            y_squareds = _mm512_fmadd_ps(y, y, y_squareds);
        }

        State<Float32> state;
        state.dot_prod = _mm512_reduce_add_ps(dot_products);
        state.x_squared = _mm512_reduce_add_ps(x_squareds);
        state.y_squared = _mm512_reduce_add_ps(y_squareds);
        return state;
    }
#endif

    template <typename ResultType>
    static ResultType finalize(const State<ResultType> & state, const ConstParams &)
    {
        /// Even finite squared norms can have an infinite, zero or subnormal product.
        /// Keep the original rounding for normal products.
        using Limits = std::numeric_limits<ResultType>;
        const auto product = state.x_squared * state.y_squared;
        if (product >= Limits::min() && product <= Limits::max())
            return ResultType{1} - state.dot_prod / std::sqrt(product);

        /// Avoid rounding sqrt(s) twice for equal norms, so identical vectors still have distance zero.
        const auto denominator = state.x_squared == state.y_squared
            ? state.x_squared
            : std::sqrt(state.x_squared) * std::sqrt(state.y_squared);
        return ResultType{1} - state.dot_prod / denominator;
    }
};

template <typename ResultType, typename LeftType, typename RightType>
constexpr bool is_native_distance_type = std::is_same_v<ResultType, LeftType> && std::is_same_v<ResultType, RightType>;

template <typename LeftType, typename RightType, typename A, typename B>
constexpr bool is_unordered_pair = (std::is_same_v<LeftType, A> && std::is_same_v<RightType, B>)
    || (std::is_same_v<LeftType, B> && std::is_same_v<RightType, A>);

/// Common mixed-type pairs that warrant SIMD specialisation. Selection mirrors
/// real-world vector-search workloads:
///   - UInt8 <-> Float32/Float64: quantised embeddings stored as UInt8 to save
///     space, queried against Float32/Float64 query vectors (typical for ANN).
///   - Float32 <-> Float64: cross-precision lookup (e.g. Float64 client query
///     against Float32 server-side storage).
/// Other mixed pairs do not have loops at all: the arrays are converted to the type
/// of the result, see `FunctionArrayDistance::executeWithConversion`. The set is
/// deliberately tiny: extending to the full 11x11 numeric Cartesian product would
/// explode MULTITARGET instantiations to 11*11*6*2*3 = 4356 .text copies and push
/// arrayDistance.o past the 50 MB CI object-size limit, and even the baseline
/// instantiations alone took 2.7 MB of the binary.
template <typename LeftType, typename RightType>
constexpr bool is_common_mixed_pair = is_unordered_pair<LeftType, RightType, UInt8, Float32>
    || is_unordered_pair<LeftType, RightType, UInt8, Float64>
    || is_unordered_pair<LeftType, RightType, Float32, Float64>;

/// Per-row accumulator unroll width for the four distance hot loops below.
///
/// Fixed at 8, not the wider `128 / sizeof(ResultType)`. These loops run once
/// per row, so the per-row fixed cost (scalar remainder tail + horizontal
/// reduction over the partial states) grows with the unroll width. For the
/// short vectors typical of vector search (e.g. 150 dims) a width of 32 leaves
/// ~15% of each row in the scalar tail and regresses L1/L2/Linf/cosine on both
/// x86 and ARM; widths >= 16 also overflow the register file for the
/// three-accumulator cosineDistance kernel. 8 was the measured sweet spot over
/// dims 150..1024 on both ISAs, matching the previous hand-tuned const-path
/// value. See PR #101310.
constexpr size_t distance_unroll_count = 8;

/// Multi-target hot loop for the native same-type path (LeftType == RightType == ResultType).
/// The MULTITARGET macro generates _x86_64_v4, _x86_64_v3, and default versions
/// so the compiler can auto-vectorize with the best available ISA.
///
/// Mixed-type pairs do NOT use this kernel; they go through `executeDistanceMixed` which casts
/// per element inside the hot loop instead of pre-converting full columns. Templating only on
/// <Kernel, ResultType> here keeps the LeftType x RightType x arch instantiation explosion bounded.
MULTITARGET_FUNCTION_X86_V4_V3(
MULTITARGET_FUNCTION_HEADER(
    template <typename Kernel, typename ResultType>
    void NO_INLINE
), executeDistanceImpl, MULTITARGET_FUNCTION_BODY((
    const ResultType * __restrict data_x,
    const ResultType * __restrict data_y,
    const ColumnArray::Offset * __restrict offsets,
    ResultType * __restrict result,
    size_t row_count,
    const typename Kernel::ConstParams & params)
{
    constexpr size_t unroll_count = distance_unroll_count;

    ColumnArray::Offset prev = 0;
    for (size_t row = 0; row < row_count; ++row)
    {
        const auto off = offsets[row];
        const size_t count = off - prev;

        typename Kernel::template State<ResultType> partial[unroll_count];
        size_t i = 0;
        const size_t unrolled_end = count / unroll_count * unroll_count;

        /// Keep this outer loop scalar: `clang-22` otherwise vectorizes it into a slow strided gather instead of letting the unrolled inner loop SLP-vectorize into contiguous loads (worst for `Linf`/`BFloat16`).
        _Pragma("clang loop vectorize(disable)")
        for (; i < unrolled_end; i += unroll_count)
            for (size_t s = 0; s < unroll_count; ++s)
                Kernel::template accumulate<ResultType>(
                    partial[s],
                    data_x[prev + i + s],
                    data_y[prev + i + s],
                    params);

        typename Kernel::template State<ResultType> state;
        for (const auto & p : partial)
            Kernel::template combine<ResultType>(state, p, params);

        for (; i < count; ++i)
            Kernel::template accumulate<ResultType>(
                state,
                data_x[prev + i],
                data_y[prev + i],
                params);

        result[row] = Kernel::finalize(state, params);
        prev = off;
    }
}))

template <typename Kernel, typename ResultType>
void executeDistance(
    const ResultType * __restrict data_x,
    const ResultType * __restrict data_y,
    const ColumnArray::Offset * __restrict offsets,
    ResultType * __restrict result,
    size_t row_count,
    const typename Kernel::ConstParams & params)
{
#if USE_X86_64_MULTITARGET_CODE
    if (isArchSupported(TargetArch::x86_64_v4))
        return executeDistanceImpl_x86_64_v4<Kernel, ResultType>(data_x, data_y, offsets, result, row_count, params);
    if (isArchSupported(TargetArch::x86_64_v3))
        return executeDistanceImpl_x86_64_v3<Kernel, ResultType>(data_x, data_y, offsets, result, row_count, params);
#endif
    executeDistanceImpl<Kernel, ResultType>(data_x, data_y, offsets, result, row_count, params);
}

/// Streaming mixed-type path. It casts individual elements inside the hot loop
/// and never materialises converted full-column buffers.
///
/// One MULTITARGET definition serves both kinds of pairs that get here:
///   - Common pairs (see is_common_mixed_pair) call executeDistanceMixedImpl_x86_64_v3/v4
///     for SIMD acceleration.
///   - Arrays of the same type that is not the type of the result (e.g. two `Array(Int32)`)
///     use the baseline (non-MULTITARGET) instantiation of executeDistanceMixedImpl,
///     keeping LeftType x RightType x ISA explosion bounded.
MULTITARGET_FUNCTION_X86_V4_V3(
MULTITARGET_FUNCTION_HEADER(
    template <typename Kernel, typename ResultType, typename LeftType, typename RightType>
    void NO_INLINE
), executeDistanceMixedImpl, MULTITARGET_FUNCTION_BODY((
    const LeftType * __restrict data_x,
    const RightType * __restrict data_y,
    const ColumnArray::Offset * __restrict offsets,
    ResultType * __restrict result,
    size_t row_count,
    const typename Kernel::ConstParams & params)
{
    constexpr size_t unroll_count = distance_unroll_count;

    ColumnArray::Offset prev = 0;
    for (size_t row = 0; row < row_count; ++row)
    {
        const auto off = offsets[row];
        const size_t count = off - prev;

        typename Kernel::template State<ResultType> partial[unroll_count];
        size_t i = 0;
        const size_t unrolled_end = count / unroll_count * unroll_count;

        _Pragma("clang loop vectorize(disable)")
        for (; i < unrolled_end; i += unroll_count)
            for (size_t s = 0; s < unroll_count; ++s)
                Kernel::template accumulate<ResultType>(
                    partial[s],
                    static_cast<ResultType>(data_x[prev + i + s]),
                    static_cast<ResultType>(data_y[prev + i + s]),
                    params);

        typename Kernel::template State<ResultType> state;
        for (const auto & p : partial)
            Kernel::template combine<ResultType>(state, p, params);

        for (; i < count; ++i)
            Kernel::template accumulate<ResultType>(
                state,
                static_cast<ResultType>(data_x[prev + i]),
                static_cast<ResultType>(data_y[prev + i]),
                params);

        result[row] = Kernel::finalize(state, params);
        prev = off;
    }
}))

template <typename Kernel, typename ResultType, typename LeftType, typename RightType>
void executeDistanceMixed(
    const LeftType * __restrict data_x,
    const RightType * __restrict data_y,
    const ColumnArray::Offset * __restrict offsets,
    ResultType * __restrict result,
    size_t row_count,
    const typename Kernel::ConstParams & params)
{
#if USE_X86_64_MULTITARGET_CODE
    if constexpr (is_common_mixed_pair<LeftType, RightType>)
    {
        if (isArchSupported(TargetArch::x86_64_v4))
            return executeDistanceMixedImpl_x86_64_v4<Kernel, ResultType, LeftType, RightType>(
                data_x, data_y, offsets, result, row_count, params);
        if (isArchSupported(TargetArch::x86_64_v3))
            return executeDistanceMixedImpl_x86_64_v3<Kernel, ResultType, LeftType, RightType>(
                data_x, data_y, offsets, result, row_count, params);
    }
#endif
    executeDistanceMixedImpl<Kernel, ResultType, LeftType, RightType>(data_x, data_y, offsets, result, row_count, params);
}


/// Multi-target hot loop for const x non-const path.
/// data_x is the constant array (repeated for every row), data_y varies per row.
MULTITARGET_FUNCTION_X86_V4_V3(
MULTITARGET_FUNCTION_HEADER(
    template <typename Kernel, typename ResultType>
    void NO_INLINE
), executeDistanceConstImpl, MULTITARGET_FUNCTION_BODY((
    const ResultType * __restrict data_x,
    size_t array_size,
    const ResultType * __restrict data_y,
    const ColumnArray::Offset * __restrict offsets,
    ResultType * __restrict result,
    size_t row_count,
    const typename Kernel::ConstParams & params)
{
    constexpr size_t unroll_count = distance_unroll_count;

    ColumnArray::Offset prev = 0;
    for (size_t row = 0; row < row_count; ++row)
    {
        const auto off = offsets[row];
        const size_t count = off - prev;
        chassert(count == array_size);

        typename Kernel::template State<ResultType> partial[unroll_count];
        size_t i = 0;
        const size_t unrolled_end = array_size / unroll_count * unroll_count;

        _Pragma("clang loop vectorize(disable)")
        for (; i < unrolled_end; i += unroll_count)
            for (size_t s = 0; s < unroll_count; ++s)
                Kernel::template accumulate<ResultType>(
                    partial[s],
                    data_x[i + s],
                    data_y[prev + i + s],
                    params);

        typename Kernel::template State<ResultType> state;
        for (const auto & p : partial)
            Kernel::template combine<ResultType>(state, p, params);

        for (; i < array_size; ++i)
            Kernel::template accumulate<ResultType>(
                state,
                data_x[i],
                data_y[prev + i],
                params);

        result[row] = Kernel::finalize(state, params);
        prev = off;
    }
}))

template <typename Kernel, typename ResultType>
void executeDistanceConst(
    const ResultType * __restrict data_x,
    size_t array_size,
    const ResultType * __restrict data_y,
    const ColumnArray::Offset * __restrict offsets,
    ResultType * __restrict result,
    size_t row_count,
    const typename Kernel::ConstParams & params)
{
#if USE_X86_64_MULTITARGET_CODE
    if (isArchSupported(TargetArch::x86_64_v4))
        return executeDistanceConstImpl_x86_64_v4<Kernel, ResultType>(data_x, array_size, data_y, offsets, result, row_count, params);
    if (isArchSupported(TargetArch::x86_64_v3))
        return executeDistanceConstImpl_x86_64_v3<Kernel, ResultType>(data_x, array_size, data_y, offsets, result, row_count, params);
#endif
    executeDistanceConstImpl<Kernel, ResultType>(data_x, array_size, data_y, offsets, result, row_count, params);
}

/// const-left mirror of executeDistanceMixedImpl. Same MULTITARGET strategy:
/// common pairs get x86_64_v3/v4 instances, arrays of the same type use the baseline.
MULTITARGET_FUNCTION_X86_V4_V3(
MULTITARGET_FUNCTION_HEADER(
    template <typename Kernel, typename ResultType, typename LeftType, typename RightType>
    void NO_INLINE
), executeDistanceConstMixedImpl, MULTITARGET_FUNCTION_BODY((
    const LeftType * __restrict data_x,
    size_t array_size,
    const RightType * __restrict data_y,
    const ColumnArray::Offset * __restrict offsets,
    ResultType * __restrict result,
    size_t row_count,
    const typename Kernel::ConstParams & params)
{
    constexpr size_t unroll_count = distance_unroll_count;

    ColumnArray::Offset prev = 0;
    for (size_t row = 0; row < row_count; ++row)
    {
        const auto off = offsets[row];
        const size_t count = off - prev;
        chassert(count == array_size);

        typename Kernel::template State<ResultType> partial[unroll_count];
        size_t i = 0;
        const size_t unrolled_end = array_size / unroll_count * unroll_count;

        _Pragma("clang loop vectorize(disable)")
        for (; i < unrolled_end; i += unroll_count)
            for (size_t s = 0; s < unroll_count; ++s)
                Kernel::template accumulate<ResultType>(
                    partial[s],
                    static_cast<ResultType>(data_x[i + s]),
                    static_cast<ResultType>(data_y[prev + i + s]),
                    params);

        typename Kernel::template State<ResultType> state;
        for (const auto & p : partial)
            Kernel::template combine<ResultType>(state, p, params);

        for (; i < array_size; ++i)
            Kernel::template accumulate<ResultType>(
                state,
                static_cast<ResultType>(data_x[i]),
                static_cast<ResultType>(data_y[prev + i]),
                params);

        result[row] = Kernel::finalize(state, params);
        prev = off;
    }
}))

template <typename Kernel, typename ResultType, typename LeftType, typename RightType>
void executeDistanceConstMixed(
    const LeftType * __restrict data_x,
    size_t array_size,
    const RightType * __restrict data_y,
    const ColumnArray::Offset * __restrict offsets,
    ResultType * __restrict result,
    size_t row_count,
    const typename Kernel::ConstParams & params)
{
#if USE_X86_64_MULTITARGET_CODE
    if constexpr (is_common_mixed_pair<LeftType, RightType>)
    {
        if (isArchSupported(TargetArch::x86_64_v4))
            return executeDistanceConstMixedImpl_x86_64_v4<Kernel, ResultType, LeftType, RightType>(
                data_x, array_size, data_y, offsets, result, row_count, params);
        if (isArchSupported(TargetArch::x86_64_v3))
            return executeDistanceConstMixedImpl_x86_64_v3<Kernel, ResultType, LeftType, RightType>(
                data_x, array_size, data_y, offsets, result, row_count, params);
    }
#endif
    executeDistanceConstMixedImpl<Kernel, ResultType, LeftType, RightType>(
        data_x, array_size, data_y, offsets, result, row_count, params);
}


/// `distance_unroll_count` lanes, one per partial sum of the loops above.
template <typename T>
using DistanceLanes = VectorType<T, distance_unroll_count>;

/// An output parameter: returning a vector wider than 128 bits to the `_x86_64_v*` bodies fails with `-Wpsabi`.
template <typename ResultType, typename T>
ALWAYS_INLINE inline void loadDistanceLanes(DistanceLanes<ResultType> & lanes, const T * __restrict data)
{
    if constexpr (std::is_same_v<T, BFloat16>)
    {
        /// A `BFloat16` is the upper half of the `Float32` with the same value.
        DistanceLanes<UInt16> raw{};
        __builtin_memcpy(&raw, data, sizeof(raw));
        const auto as_float32 = __builtin_bit_cast(DistanceLanes<Float32>, __builtin_convertvector(raw, DistanceLanes<UInt32>) << 16);
        lanes = __builtin_convertvector(as_float32, DistanceLanes<ResultType>);
    }
    else
    {
        DistanceLanes<T> raw{};
        __builtin_memcpy(&raw, data, sizeof(raw));
        lanes = __builtin_convertvector(raw, DistanceLanes<ResultType>);
    }
}

/// `CosineDistance` against a constant `x` with floating-point elements; lanes combine in the order of `executeDistanceConstImpl`.
MULTITARGET_FUNCTION_X86_V4_V3(
MULTITARGET_FUNCTION_HEADER(
    template <typename ResultType, typename LeftType, typename RightType>
    void NO_INLINE
), executeCosineDistanceConstImpl, MULTITARGET_FUNCTION_BODY((
    const LeftType * __restrict data_x,
    size_t array_size,
    const RightType * __restrict data_y,
    const ColumnArray::Offset * __restrict offsets,
    ResultType * __restrict result,
    size_t row_count)
{
    constexpr size_t unroll_count = distance_unroll_count;
    const size_t unrolled_end = array_size / unroll_count * unroll_count;

    ResultType x_squared{};
    {
        DistanceLanes<ResultType> x_squared_partial{};
        for (size_t i = 0; i < unrolled_end; i += unroll_count)
        {
            DistanceLanes<ResultType> x{};
            loadDistanceLanes<ResultType>(x, data_x + i);
            x_squared_partial += x * x;
        }
        for (size_t s = 0; s < unroll_count; ++s)
            x_squared += x_squared_partial[s];
        for (size_t i = unrolled_end; i < array_size; ++i)
        {
            const auto x = static_cast<ResultType>(data_x[i]);
            x_squared += x * x;
        }
    }

    ColumnArray::Offset prev = 0;
    for (size_t row = 0; row < row_count; ++row)
    {
        chassert(offsets[row] - prev == array_size);
        const RightType * __restrict data_y_row = data_y + prev;

        DistanceLanes<ResultType> dot_prod_partial{};
        DistanceLanes<ResultType> y_squared_partial{};
        for (size_t i = 0; i < unrolled_end; i += unroll_count)
        {
            DistanceLanes<ResultType> x{};
            DistanceLanes<ResultType> y{};
            loadDistanceLanes<ResultType>(x, data_x + i);
            loadDistanceLanes<ResultType>(y, data_y_row + i);
            dot_prod_partial += x * y;
            y_squared_partial += y * y;
        }

        CosineDistance::State<ResultType> state;
        state.x_squared = x_squared;
        for (size_t s = 0; s < unroll_count; ++s)
        {
            state.dot_prod += dot_prod_partial[s];
            state.y_squared += y_squared_partial[s];
        }
        for (size_t i = unrolled_end; i < array_size; ++i)
        {
            const auto x = static_cast<ResultType>(data_x[i]);
            const auto y = static_cast<ResultType>(data_y_row[i]);
            state.dot_prod += x * y;
            state.y_squared += y * y;
        }

        result[row] = CosineDistance::finalize(state, CosineDistance::ConstParams{});
        prev = offsets[row];
    }
}))

template <typename ResultType, typename LeftType, typename RightType>
void executeCosineDistanceConst(
    const LeftType * __restrict data_x,
    size_t array_size,
    const RightType * __restrict data_y,
    const ColumnArray::Offset * __restrict offsets,
    ResultType * __restrict result,
    size_t row_count)
{
#if USE_X86_64_MULTITARGET_CODE
    if constexpr (is_native_distance_type<ResultType, LeftType, RightType> || is_common_mixed_pair<LeftType, RightType>)
    {
        if (isArchSupported(TargetArch::x86_64_v4))
            return executeCosineDistanceConstImpl_x86_64_v4<ResultType, LeftType, RightType>(
                data_x, array_size, data_y, offsets, result, row_count);
        if (isArchSupported(TargetArch::x86_64_v3))
            return executeCosineDistanceConstImpl_x86_64_v3<ResultType, LeftType, RightType>(
                data_x, array_size, data_y, offsets, result, row_count);
    }
#endif
    executeCosineDistanceConstImpl<ResultType, LeftType, RightType>(data_x, array_size, data_y, offsets, result, row_count);
}

/// Converts `count` elements of a column of numbers, starting from `offset`, to `ResultType`.
/// Returns the pointer to the result: it is in `buffer`, or in the column itself if its elements already have this type.
template <typename ResultType>
const ResultType * convertElements(const IColumn & column, size_t offset, size_t count, PaddedPODArray<ResultType> & buffer);

template <typename Kernel>
class FunctionArrayDistance : public IFunction
{
public:
    [[nodiscard]] String getName() const override
    {
        static auto name = String("array") + Kernel::name + "Distance";
        return name;
    }
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionArrayDistance<Kernel>>(); }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {}; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] String getSignatureString() const override
    {
        /// Result is `Float32` when the common type of the two array element
        /// types is `BFloat16` or `Float32`, otherwise `Float64`. (We do not
        /// return `BFloat16` even for `Array(BFloat16)` pairs because SIMD
        /// support for BFloat16 is too limited to compute the distance.)
        /// `LpDistance` carries an extra `p` argument, which must be a numeric
        /// constant — covered by the trailing `[const Integer | Float]`.
        return "(Array(A : NativeNumber | BFloat16), Array(B : NativeNumber | BFloat16), [const Integer | Float])"
               " -> selectIf(isFloat32OrSmaller(leastSupertype(A, B)), Float32, Float64)";
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        /// The declarative signature above only constrains the *type* of `p`. Its value range
        /// `[1, inf)` is still validated here, so that analysis-only paths (e.g. `toTypeName`)
        /// reject an out-of-range `p` such as `0.5`, `nan` or `inf` instead of advertising a
        /// return type for a call that execution rejects with `ARGUMENT_OUT_OF_BOUND`.
        DataTypePtr result_type = IFunction::getReturnTypeImpl(arguments);
        if constexpr (std::is_same_v<Kernel, LpDistance>)
            checkLpNormPArgumentForAnalysis(arguments[2], getName());
        return result_type;
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        switch (result_type->getTypeId())
        {
            case TypeIndex::Float32:
                return executeWithResultType<Float32>(arguments, input_rows_count);
            case TypeIndex::Float64:
                return executeWithResultType<Float64>(arguments, input_rows_count);
            default:
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected result type {}", result_type->getName());
        }
    }


#define SUPPORTED_TYPES(ACTION) \
    ACTION(UInt8)   \
    ACTION(UInt16)  \
    ACTION(UInt32)  \
    ACTION(UInt64)  \
    ACTION(Int8)    \
    ACTION(Int16)   \
    ACTION(Int32)   \
    ACTION(Int64)   \
    ACTION(BFloat16) \
    ACTION(Float32) \
    ACTION(Float64)


private:
    /// Mirror of the getLeastSupertype-based mapping in getReturnTypeImpl: the result is Float32
    /// iff both operand types are representable in Float32 (small ints, BFloat16, Float32) and at
    /// least one of them is a small float (otherwise the supertype is an integer type, which maps
    /// to Float64). For every (left, right) pair exactly one ResultType is reachable, so guarding
    /// the kernel instantiations with this predicate halves the number of instantiations.
    template <typename T>
    static constexpr bool is_small_float = std::is_same_v<T, BFloat16> || std::is_same_v<T, Float32>;

    template <typename T>
    static constexpr bool fits_float32 = is_small_float<T>
        || std::is_same_v<T, UInt8> || std::is_same_v<T, UInt16> || std::is_same_v<T, Int8> || std::is_same_v<T, Int16>;

    template <typename ResultType, typename FirstArgType, typename SecondArgType>
    static constexpr bool isReachableResultType()
    {
        constexpr bool is_float32_result = fits_float32<FirstArgType> && fits_float32<SecondArgType>
            && (is_small_float<FirstArgType> || is_small_float<SecondArgType>);
        return std::is_same_v<ResultType, Float32> == is_float32_result;
    }

    /// The pairs of types that have their own loops: the same type on both sides, the common mixed pairs,
    /// and `Int8` or `BFloat16` with `Float32` or `Float64` (embeddings stored as `Int8` or `BFloat16` and compared
    /// with a vector of `Float32`, or with a literal, which is `Float64`; these loops are not MULTITARGET).
    /// Arrays of other pairs of types are converted to the type of the result, see `executeWithConversion`.
    /// It keeps the code size down: there are 101 pairs of types that have a common type, and every distance
    /// has its own loops for a pair, both for arrays in columns and for a constant array.
    template <typename LeftType, typename RightType>
    static constexpr bool has_own_loops = std::is_same_v<LeftType, RightType>
        || is_common_mixed_pair<LeftType, RightType>
        || is_unordered_pair<LeftType, RightType, Int8, Float32>
        || is_unordered_pair<LeftType, RightType, Int8, Float64>
        || is_unordered_pair<LeftType, RightType, BFloat16, Float32>
        || is_unordered_pair<LeftType, RightType, BFloat16, Float64>;

    template <typename ResultType>
    [[nodiscard]] ColumnPtr executeWithResultType(const ColumnsWithTypeAndName & arguments, size_t input_rows_count) const
    {
        DataTypePtr type_x = typeid_cast<const DataTypeArray *>(arguments[0].type.get())->getNestedType();

        switch (type_x->getTypeId())
        {
        #define ON_TYPE(type) \
            case TypeIndex::type: \
                return executeWithResultTypeAndLeftType<ResultType, type>(arguments, input_rows_count); \
                break;

            SUPPORTED_TYPES(ON_TYPE)
        #undef ON_TYPE

            default:
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Arguments of function {} have nested type {}. "
                    "Supported types: UInt8, UInt16, UInt32, UInt64, Int8, Int16, Int32, Int64, BFloat16, Float32, Float64.",
                    getName(),
                    type_x->getName());
        }
    }

    template <typename ResultType, typename LeftType>
    [[nodiscard]] ColumnPtr executeWithResultTypeAndLeftType(const ColumnsWithTypeAndName & arguments, size_t input_rows_count) const
    {
        DataTypePtr type_y = typeid_cast<const DataTypeArray *>(arguments[1].type.get())->getNestedType();

        switch (type_y->getTypeId())
        {
        #define ON_TYPE(type) \
            case TypeIndex::type: \
                if constexpr (!isReachableResultType<ResultType, LeftType, type>()) \
                    throw Exception( \
                        ErrorCodes::LOGICAL_ERROR, \
                        "Result type {} of function {} is impossible for operand types {} and {}", \
                        TypeName<ResultType>, getName(), TypeName<LeftType>, TypeName<type>); \
                else if constexpr (has_own_loops<LeftType, type>) \
                    return executeWithResultTypeAndLeftTypeAndRightType<ResultType, LeftType, type>(arguments[0].column, arguments[1].column, input_rows_count, arguments); \
                else \
                    return executeWithConversion<ResultType>(arguments, input_rows_count); \
                break;

            SUPPORTED_TYPES(ON_TYPE)
        #undef ON_TYPE

            default:
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Arguments of function {} have nested type {}. "
                    "Supported types: UInt8, UInt16, UInt32, UInt64, Int8, Int16, Int32, Int64, BFloat16, Float32, Float64.",
                    getName(),
                    type_y->getName());
        }
    }

    /// A rare pair of types. The loops for mixed types convert every element to the type of the result,
    /// so the result is the same if the arrays are converted to this type first, and the loops for this type are used.
    /// The arrays are converted by chunks of rows into small buffers, and an array that already has the type
    /// of the result is not copied.
    template <typename ResultType>
    [[nodiscard]] ColumnPtr executeWithConversion(const ColumnsWithTypeAndName & arguments, size_t input_rows_count) const
    {
        ColumnPtr col_x = arguments[0].column;
        ColumnPtr col_y = arguments[1].column;

        /// The distance is symmetric: if one of the arrays is constant, let it be `x`.
        if (col_y->isConst() && !col_x->isConst())
            std::swap(col_x, col_y);

        const bool is_x_const = col_x->isConst();
        if (is_x_const)
            col_x = assert_cast<const ColumnConst &>(*col_x).getDataColumnPtr();
        col_y = col_y->convertToFullColumnIfConst();

        const auto & array_x = assert_cast<const ColumnArray &>(*col_x);
        const auto & array_y = assert_cast<const ColumnArray &>(*col_y);

        const auto & offsets_x = array_x.getOffsets();
        const auto & offsets_y = array_y.getOffsets();

        const size_t const_array_size = is_x_const ? offsets_x[0] : 0;

        if (is_x_const)
        {
            ColumnArray::Offset prev_offset = 0;
            for (auto offset_y : offsets_y)
            {
                if (const_array_size != offset_y - prev_offset)
                    throw Exception(ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH, "Array arguments for function {} must have equal sizes", getName());
                prev_offset = offset_y;
            }
        }
        else if (!array_x.hasEqualOffsets(array_y))
            throw Exception(ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH, "Array arguments for function {} must have equal sizes", getName());

        const typename Kernel::ConstParams kernel_params = initConstParams(arguments);

        auto col_res = ColumnVector<ResultType>::create(input_rows_count);
        auto & result_data = col_res->getData();

        PaddedPODArray<ResultType> buffer_x;
        PaddedPODArray<ResultType> buffer_y;
        PaddedPODArray<ColumnArray::Offset> chunk_offsets;

        const ResultType * data_x = nullptr;
        if (is_x_const)
            data_x = convertElements<ResultType>(array_x.getData(), 0, const_array_size, buffer_x);

        /// The buffers must fit into the L1 cache: with larger ones the conversion takes more time than the distance.
        static constexpr size_t max_elements_in_chunk = 1024;

        size_t row = 0;
        size_t chunk_begin = 0;
        while (row < input_rows_count)
        {
            /// The chunk is at least one row, and more rows while their elements fit into the buffers.
            size_t chunk_end_row = row + 1;
            while (chunk_end_row < input_rows_count && offsets_y[chunk_end_row] - chunk_begin <= max_elements_in_chunk)
                ++chunk_end_row;

            const size_t chunk_rows = chunk_end_row - row;
            const size_t chunk_end = offsets_y[chunk_end_row - 1];
            const size_t chunk_elements = chunk_end - chunk_begin;

            chunk_offsets.resize(chunk_rows);
            for (size_t i = 0; i < chunk_rows; ++i)
                chunk_offsets[i] = offsets_y[row + i] - chunk_begin;

            const ResultType * data_y = convertElements<ResultType>(array_y.getData(), chunk_begin, chunk_elements, buffer_y);

            if (is_x_const)
            {
                executeRowsWithLeftArgConst<ResultType, ResultType, ResultType>(
                    data_x, const_array_size, data_y, chunk_offsets.data(), &result_data[row], chunk_rows, kernel_params);
            }
            else
            {
                data_x = convertElements<ResultType>(array_x.getData(), chunk_begin, chunk_elements, buffer_x);
                executeDistance<Kernel, ResultType>(data_x, data_y, chunk_offsets.data(), &result_data[row], chunk_rows, kernel_params);
            }

            row = chunk_end_row;
            chunk_begin = chunk_end;
        }

        return col_res;
    }

    template <typename ResultType, typename LeftType, typename RightType>
    [[nodiscard]] ColumnPtr executeWithResultTypeAndLeftTypeAndRightType(ColumnPtr col_x, ColumnPtr col_y, size_t input_rows_count, const ColumnsWithTypeAndName & arguments) const
    {
        if (col_x->isConst())
            return executeWithLeftArgConst<ResultType, LeftType, RightType>(col_x, col_y, input_rows_count, arguments);
        if (col_y->isConst())
            return executeWithLeftArgConst<ResultType, RightType, LeftType>(col_y, col_x, input_rows_count, arguments);

        const auto & array_x = *assert_cast<const ColumnArray *>(col_x.get());
        const auto & array_y = *assert_cast<const ColumnArray *>(col_y.get());

        const auto & data_x = typeid_cast<const ColumnVector<LeftType> &>(array_x.getData()).getData();
        const auto & data_y = typeid_cast<const ColumnVector<RightType> &>(array_y.getData()).getData();

        const auto & offsets_x = array_x.getOffsets();

        if (!array_x.hasEqualOffsets(array_y))
            throw Exception(ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH, "Array arguments for function {} must have equal sizes", getName());

        const typename Kernel::ConstParams kernel_params = initConstParams(arguments);

        auto col_res = ColumnVector<ResultType>::create(input_rows_count);
        auto & result_data = col_res->getData();

        if constexpr (is_native_distance_type<ResultType, LeftType, RightType>)
            executeDistance<Kernel, ResultType>(
                data_x.data(), data_y.data(), offsets_x.data(), result_data.data(), input_rows_count, kernel_params);
        else
            executeDistanceMixed<Kernel, ResultType, LeftType, RightType>(
                data_x.data(), data_y.data(), offsets_x.data(), result_data.data(), input_rows_count, kernel_params);

        return col_res;
    }

    /// Special case when the 1st parameter is Const
    template <typename ResultType, typename LeftType, typename RightType>
    [[nodiscard]] ColumnPtr executeWithLeftArgConst(ColumnPtr col_x, ColumnPtr col_y, size_t input_rows_count, const ColumnsWithTypeAndName & arguments) const
    {
        col_x = assert_cast<const ColumnConst *>(col_x.get())->getDataColumnPtr();
        col_y = col_y->convertToFullColumnIfConst();

        const auto & array_x = *assert_cast<const ColumnArray *>(col_x.get());
        const auto & array_y = *assert_cast<const ColumnArray *>(col_y.get());

        const auto & data_x = typeid_cast<const ColumnVector<LeftType> &>(array_x.getData()).getData();
        const auto & data_y = typeid_cast<const ColumnVector<RightType> &>(array_y.getData()).getData();

        const auto & offsets_x = array_x.getOffsets();
        const auto & offsets_y = array_y.getOffsets();

        ColumnArray::Offset prev_offset = 0;
        for (auto offset_y : offsets_y)
        {
            if (offsets_x[0] != offset_y - prev_offset)
                throw Exception(ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH, "Array arguments for function {} must have equal sizes", getName());
            prev_offset = offset_y;
        }

        const typename Kernel::ConstParams kernel_params = initConstParams(arguments);

        auto result = ColumnVector<ResultType>::create(input_rows_count);

        executeRowsWithLeftArgConst<ResultType, LeftType, RightType>(
            data_x.data(), offsets_x[0], data_y.data(), offsets_y.data(), result->getData().data(), input_rows_count, kernel_params);

        return result;
    }

    /// The distances between the constant array `data_x` of `array_size` elements and the arrays of `rows_count` rows in `data_y`.
    /// The offsets are relative to `data_y`.
    template <typename ResultType, typename LeftType, typename RightType>
    static void executeRowsWithLeftArgConst(
        const LeftType * data_x,
        size_t array_size,
        const RightType * data_y,
        const ColumnArray::Offset * offsets_y,
        ResultType * result_data,
        size_t rows_count,
        const typename Kernel::ConstParams & kernel_params)
    {
        /// Hand-written AVX-512 intrinsics for L2/Cosine with Float32/Float64/BFloat16.
        /// These outperform compiler auto-vectorization for these specific kernels.
#if USE_X86_64_MULTITARGET_CODE
        if constexpr (std::is_same_v<Kernel, L2Distance> || std::is_same_v<Kernel, CosineDistance>)
        {
            if constexpr ((std::is_same_v<ResultType, Float32> && std::is_same_v<LeftType, Float32> && std::is_same_v<RightType, Float32>)
                       || (std::is_same_v<ResultType, Float64> && std::is_same_v<LeftType, Float64> && std::is_same_v<RightType, Float64>))
            {
                if (isArchSupported(TargetArch::x86_64_v4))
                {
                    size_t prev = 0;
                    for (size_t row = 0; row < rows_count; ++row)
                    {
                        const auto off = offsets_y[row];
                        size_t i = 0;
                        size_t j = prev;
                        typename Kernel::template State<ResultType> state;
                        Kernel::template accumulateCombineF32F64<ResultType>(data_x, data_y, i + array_size, i, j, state);
                        for (; j < off; ++i, ++j)
                            Kernel::template accumulate<ResultType>(
                                state, data_x[i], data_y[j], kernel_params);
                        result_data[row] = Kernel::finalize(state, kernel_params);
                        prev = off;
                    }
                    return;
                }
            }
            else if constexpr (std::is_same_v<ResultType, Float32> && std::is_same_v<LeftType, BFloat16> && std::is_same_v<RightType, BFloat16>)
            {
                if (isArchSupported(TargetArch::x86_64_v4))
                {
                    size_t prev = 0;
                    for (size_t row = 0; row < rows_count; ++row)
                    {
                        const auto off = offsets_y[row];
                        size_t i = 0;
                        size_t j = prev;
                        /// By value: per-field stores of the cosine state would not forward to the wider two-field load that follows.
                        auto state = Kernel::accumulateCombineBF16(data_x, data_y, i + array_size, i, j);
                        for (; j < off; ++i, ++j)
                            Kernel::template accumulate<Float32>(
                                state, static_cast<Float32>(data_x[i]), static_cast<Float32>(data_y[j]), kernel_params);
                        result_data[row] = Kernel::finalize(state, kernel_params);
                        prev = off;
                    }
                    return;
                }
            }
        }
#endif

        if constexpr (std::is_same_v<Kernel, CosineDistance> && is_floating_point<LeftType> && is_floating_point<RightType>)
            executeCosineDistanceConst<ResultType, LeftType, RightType>(data_x, array_size, data_y, offsets_y, result_data, rows_count);
        else if constexpr (is_native_distance_type<ResultType, LeftType, RightType>)
            executeDistanceConst<Kernel, ResultType>(data_x, array_size, data_y, offsets_y, result_data, rows_count, kernel_params);
        else
            executeDistanceConstMixed<Kernel, ResultType, LeftType, RightType>(
                data_x, array_size, data_y, offsets_y, result_data, rows_count, kernel_params);
    }

    [[nodiscard]] typename Kernel::ConstParams initConstParams(const ColumnsWithTypeAndName &) const { return {}; }
};

template <typename ResultType>
const ResultType * convertElements(const IColumn & column, size_t offset, size_t count, PaddedPODArray<ResultType> & buffer)
{
    if (const auto * column_of_result_type = typeid_cast<const ColumnVector<ResultType> *>(&column))
        return column_of_result_type->getData().data() + offset;

    buffer.resize(count);
    ResultType * __restrict to = buffer.data();

    switch (column.getDataType())
    {
    #define ON_TYPE(type) \
        case TypeIndex::type: \
        { \
            const type * __restrict from = assert_cast<const ColumnVector<type> &>(column).getData().data() + offset; \
            for (size_t i = 0; i < count; ++i) \
                to[i] = static_cast<ResultType>(from[i]); \
            break; \
        }

        SUPPORTED_TYPES(ON_TYPE)
    #undef ON_TYPE

        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of array elements: {}", column.getName());
    }

    return buffer.data();
}


template <>
size_t FunctionArrayDistance<LpDistance>::getNumberOfArguments() const { return 3; }

template <>
ColumnNumbers FunctionArrayDistance<LpDistance>::getArgumentsThatAreAlwaysConstant() const { return {2}; }

template <>
LpDistance::ConstParams FunctionArrayDistance<LpDistance>::initConstParams(const ColumnsWithTypeAndName & arguments) const
{
    if (arguments.size() < 3)
        throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Argument p of function {} was not provided",
                    getName());

    if (!isColumnConst(*arguments[2].column) && arguments[2].column->size() != 1)
        throw Exception(
                    ErrorCodes::ILLEGAL_COLUMN,
                    "Argument p of function {} must be constant",
                    getName());

    Float64 p = extractLpNormPArgument(*arguments[2].column, getName());

    return LpDistance::ConstParams{p, 1 / p};
}

/// These functions are used by TupleOrArrayFunction
FunctionPtr createFunctionArrayL1Distance(ContextPtr context_);
FunctionPtr createFunctionArrayL2Distance(ContextPtr context_);
FunctionPtr createFunctionArrayL2SquaredDistance(ContextPtr context_);
FunctionPtr createFunctionArrayLpDistance(ContextPtr context_);
FunctionPtr createFunctionArrayLinfDistance(ContextPtr context_);
FunctionPtr createFunctionArrayCosineDistance(ContextPtr context_);
FunctionPtr createFunctionArrayL1Distance(ContextPtr context_) { return FunctionArrayDistance<L1Distance>::create(context_); }
FunctionPtr createFunctionArrayL2Distance(ContextPtr context_) { return FunctionArrayDistance<L2Distance>::create(context_); }
FunctionPtr createFunctionArrayL2SquaredDistance(ContextPtr context_) { return FunctionArrayDistance<L2SquaredDistance>::create(context_); }
FunctionPtr createFunctionArrayLpDistance(ContextPtr context_) { return FunctionArrayDistance<LpDistance>::create(context_); }
FunctionPtr createFunctionArrayLinfDistance(ContextPtr context_) { return FunctionArrayDistance<LinfDistance>::create(context_); }
FunctionPtr createFunctionArrayCosineDistance(ContextPtr context_) { return FunctionArrayDistance<CosineDistance>::create(context_); }

}
