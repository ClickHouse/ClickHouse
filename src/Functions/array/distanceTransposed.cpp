#include <Columns/ColumnArray.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnQBit.h>

#include <Core/Settings.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeQBit.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/Serializations/SerializationQBit.h>

#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Common/LloydMaxQuantizer.h>

#include <Interpreters/Context.h>
#include <Interpreters/castColumn.h>

#include <IO/WriteHelpers.h>

#include <Common/NaNUtils.h>
#include <Common/PODArray.h>
#include <Common/TargetSpecific.h>
#include <Common/VectorWithMemoryTracking.h>

#include <base/unaligned.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstring>
#include <optional>

#if USE_SIMSIMD
#    include <simsimd/simsimd.h>
#endif

namespace DB
{
namespace Setting
{
extern const SettingsBool qbit_one_bit_symmetric_distance;
}

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
extern const int TOO_FEW_ARGUMENTS_FOR_FUNCTION;
extern const int TOO_MANY_ARGUMENTS_FOR_FUNCTION;
}

namespace
{

/// The levels of two adjacent codes, see `dequantizeCodes`.
struct DequantizedPair
{
    Float32 levels[2];
};

/// For `precision <= 4` the level of a raw code byte depends only on its top nibble (every retained prefix covers whole
/// 16-code blocks of `transposedDequantLUT`), so the levels of two adjacent codes are one of 256 pairs, indexed by both top nibbles.
void buildDequantizedPairs(const std::array<Float32, 256> & dequant, std::array<DequantizedPair, 256> & pairs)
{
    for (size_t high = 0; high < 16; ++high)
        for (size_t low = 0; low < 16; ++low)
            pairs[(high << 4) | low] = DequantizedPair{{dequant[low << 4], dequant[high << 4]}};
}

/// dst[i] = dequant[codes[i]] for i < count. `pairs` (precision <= 4, else nullptr) gives two levels per table load.
ALWAYS_INLINE void dequantizeCodes(
    const uint8_t * __restrict codes,
    size_t count,
    const std::array<Float32, 256> & dequant,
    const DequantizedPair * __restrict pairs,
    Float32 * __restrict dst)
{
    size_t i = 0;
    if (pairs)
    {
        for (; i + 8 <= count; i += 8)
        {
            const UInt64 word = unalignedLoadLittleEndian<UInt64>(codes + i);
            /// Pair index of the 16-bit lane `k`: `(codes[i + 2k] >> 4) | (codes[i + 2k + 1] & 0xF0)`.
            const UInt64 index = ((word >> 4) & 0x000F000F000F000FULL) | ((word >> 8) & 0x00F000F000F000F0ULL);
            const DequantizedPair levels[4]
                = {pairs[index & 0xFF], pairs[(index >> 16) & 0xFF], pairs[(index >> 32) & 0xFF], pairs[(index >> 48) & 0xFF]};
            memcpy(dst + i, levels, sizeof(levels));
        }
    }
    else
    {
        for (; i + 8 <= count; i += 8)
        {
            const UInt64 word = unalignedLoadLittleEndian<UInt64>(codes + i);
            Float32 levels[8];
            for (size_t k = 0; k < 8; ++k)
                levels[k] = dequant[(word >> (8 * k)) & 0xFF];
            memcpy(dst + i, levels, sizeof(levels));
        }
    }
    for (; i < count; ++i)
        dst[i] = dequant[codes[i]];
}

/// Number of differing bits between two byte strings of `bytes` bytes.
ALWAYS_INLINE size_t hammingDistance(const UInt8 * __restrict a, const UInt8 * __restrict b, size_t bytes)
{
    size_t result = 0;
    size_t i = 0;
    for (; i + sizeof(UInt64) <= bytes; i += sizeof(UInt64))
        result += static_cast<size_t>(std::popcount(unalignedLoad<UInt64>(a + i) ^ unalignedLoad<UInt64>(b + i)));
    for (; i < bytes; ++i)
        result += static_cast<size_t>(std::popcount(static_cast<uint8_t>(a[i] ^ b[i])));
    return result;
}

/// The per-plane kernel costs about `precision * bytes_per_group`, `untransposeBitPlanes` about `batch_cost` per batch of 8 planes and
/// 16-byte chunk, where a partial chunk counts as two.
template <typename Word>
bool untransposeAllPlanesIsFaster(size_t precision, size_t bytes_per_group)
{
    if (bytes_per_group < 8)
        return false;
    const size_t batches = (precision + 7) / 8;
    size_t chunks = bytes_per_group / 16;
    if (bytes_per_group % 16 != 0)
        chunks += 2;
    return precision * bytes_per_group >= QBitUntranspose::batch_cost<Word> * batches * chunks;
}

}

/// Base kernel pattern for distance functions.
/// Each kernel must provide:
///   - static constexpr auto name: function name
///   - static constexpr simsimd_metric_kind_t metric_kind (under USE_SIMSIMD): SimSIMD metric to resolve and call
///   - static void distance<T>(...): scalar distance, used when no SimSIMD kernel is available
///   - static void distanceScalar<InputType, AccumulatorType>(...): fallback scalar implementation
///   - static Float64 fromSignedSum(signed_sum, squared_norm, dims, scale): the distance between a sign vector with elements
///     +-scale and a full-precision reference y, given sum s_i * y_i and sum y_i^2, for the default one-bit path
///     (executeOneBitAsymmetricDistanceCalculation)
///   - static Float64 fromHammingDistance(hamming, dims, scale): the distance between two sign vectors with elements +-scale
///     that differ in sign in `hamming` of their `dims` dimensions, for the symmetric one-bit path
///     (executeOneBitSymmetricDistanceCalculation)

struct L2DistanceTransposed
{
    static constexpr auto name = "L2DistanceTransposed";
#if USE_SIMSIMD
    static constexpr simsimd_metric_kind_t metric_kind = simsimd_metric_l2_k;
    /// Largest term the SimSIMD i8 kernel adds per element (max (a - b)^2 = 255^2). Used to bound the
    /// dimension before that kernel's int32 accumulator overflows; beyond it we use the scalar path.
    static constexpr UInt64 max_int8_simd_term = 255 * 255;
#endif

    template <typename T>
    static void distance(const T * __restrict x, const T * __restrict y, std::size_t array_size, Float64 * result)
    {
        if constexpr (std::is_same_v<T, Int8>)
            distanceScalar<Int8, Float64>(x, y, array_size, result);
        else if constexpr (std::is_same_v<T, BFloat16>)
            distanceScalar<BFloat16, Float32>(x, y, array_size, result);
        else if constexpr (std::is_same_v<T, Float32>)
            distanceScalar<Float32, Float32>(x, y, array_size, result);
        else if constexpr (std::is_same_v<T, Float64>)
            distanceScalar<Float64, Float64>(x, y, array_size, result);
    }

    template <typename InputType, typename AccumulatorType>
    static void distanceScalar(const InputType * __restrict x, const InputType * __restrict y, std::size_t array_size, Float64 * result)
    {
        /// This could be vectorized, but we consider this a fallback code path, so no need to optimize it heavily
        AccumulatorType d2 = 0;
        for (size_t i = 0; i != array_size; ++i)
        {
            AccumulatorType xi = static_cast<AccumulatorType>(*(x + i));
            AccumulatorType yi = static_cast<AccumulatorType>(*(y + i));
            d2 += (xi - yi) * (xi - yi);
        }
        *result = static_cast<Float64>(std::sqrt(d2));
    }

    /// Every dimension whose signs differ contributes (2 * scale)^2 to the squared distance, the rest contribute nothing.
    static Float64 fromHammingDistance(size_t hamming, size_t /*dims*/, Float64 scale)
    {
        return 2.0 * scale * std::sqrt(static_cast<Float64>(hamming));
    }

    /// sum (scale * s_i - y_i)^2 = dims * scale^2 - 2 * scale * signed_sum + squared_norm; clamped because rounding may make it negative.
    static Float64 fromSignedSum(Float64 signed_sum, Float64 squared_norm, size_t dims, Float64 scale)
    {
        return std::sqrt(std::max(0.0, static_cast<Float64>(dims) * scale * scale - 2.0 * scale * signed_sum + squared_norm));
    }
};

struct CosineDistanceTransposed
{
    static constexpr auto name = "cosineDistanceTransposed";
#if USE_SIMSIMD
    static constexpr simsimd_metric_kind_t metric_kind = simsimd_metric_cos_k;
    /// Largest term the SimSIMD i8 kernel adds per element (max a^2 = 128^2). Used to bound the
    /// dimension before that kernel's int32 accumulator overflows; beyond it we use the scalar path.
    static constexpr UInt64 max_int8_simd_term = 128 * 128;
#endif

    template <typename T>
    static void distance(const T * __restrict x, const T * __restrict y, std::size_t array_size, Float64 * result)
    {
        if constexpr (std::is_same_v<T, Int8>)
            distanceScalar<Int8, Float64>(x, y, array_size, result);
        else if constexpr (std::is_same_v<T, BFloat16>)
            distanceScalar<BFloat16, Float32>(x, y, array_size, result);
        else if constexpr (std::is_same_v<T, Float32>)
            distanceScalar<Float32, Float32>(x, y, array_size, result);
        else if constexpr (std::is_same_v<T, Float64>)
            distanceScalar<Float64, Float64>(x, y, array_size, result);
    }

    template <typename InputType, typename AccumulatorType>
    static void distanceScalar(const InputType * __restrict x, const InputType * __restrict y, std::size_t array_size, Float64 * result)
    {
        /// This could be vectorized, but we consider this a fallback code path, so no need to optimize it heavily
        AccumulatorType ab = 0;
        AccumulatorType a2 = 0;
        AccumulatorType b2 = 0;
        for (size_t i = 0; i != array_size; ++i)
        {
            AccumulatorType xi = static_cast<AccumulatorType>(*(x + i));
            AccumulatorType yi = static_cast<AccumulatorType>(*(y + i));
            ab += xi * yi;
            a2 += xi * xi;
            b2 += yi * yi;
        }
        if (a2 == 0 && b2 == 0)
        {
            *result = 0;
        }
        else if (ab == 0)
        {
            *result = 1;
        }
        else
        {
            const auto unclipped_result = AccumulatorType(1) - ab / (std::sqrt(a2) * std::sqrt(b2));
            *result = unclipped_result > 0 ? static_cast<Float64>(unclipped_result) : Float64{0};
        }
    }

    /// Both sign vectors have the norm scale * sqrt(dims) and their dot product is scale^2 * (dims - 2 * hamming), so the
    /// cosine distance is 2 * hamming / dims whatever the scale.
    static Float64 fromHammingDistance(size_t hamming, size_t dims, Float64 /*scale*/)
    {
        return 2.0 * static_cast<Float64>(hamming) / static_cast<Float64>(dims);
    }

    /// The sign vector has the norm scale * sqrt(dims) and the dot product scale * signed_sum, so the scale cancels. The corner
    /// cases follow distanceScalar: a zero reference (or a zero dot product) gives 1, and the result is clipped at 0.
    static Float64 fromSignedSum(Float64 signed_sum, Float64 squared_norm, size_t dims, Float64 /*scale*/)
    {
        if (squared_norm == 0 || signed_sum == 0)
            return 1;
        const Float64 unclipped = 1.0 - signed_sum / std::sqrt(static_cast<Float64>(dims) * squared_norm);
        return unclipped > 0 ? unclipped : 0;
    }
};

struct DotProductTransposed
{
    static constexpr auto name = "dotProductTransposed";
#if USE_SIMSIMD
    static constexpr simsimd_metric_kind_t metric_kind = simsimd_metric_dot_k;
    /// Largest term the SimSIMD i8 kernel adds per element (max |a * b| = 128 * 128, both equal to -128). Used to
    /// bound the dimension before that kernel's int32 accumulator overflows; beyond it we use the scalar path.
    static constexpr UInt64 max_int8_simd_term = 128 * 128;
#endif

    template <typename T>
    static void distance(const T * __restrict x, const T * __restrict y, std::size_t array_size, Float64 * result)
    {
        if constexpr (std::is_same_v<T, Int8>)
            distanceScalar<Int8, Float64>(x, y, array_size, result);
        else if constexpr (std::is_same_v<T, BFloat16>)
            distanceScalar<BFloat16, Float32>(x, y, array_size, result);
        else if constexpr (std::is_same_v<T, Float32>)
            distanceScalar<Float32, Float32>(x, y, array_size, result);
        else if constexpr (std::is_same_v<T, Float64>)
            distanceScalar<Float64, Float64>(x, y, array_size, result);
    }

    template <typename InputType, typename AccumulatorType>
    static void distanceScalar(const InputType * __restrict x, const InputType * __restrict y, std::size_t array_size, Float64 * result)
    {
        /// Independent partials, so the reduction is not one dependent add chain. This changes the summation
        /// order: with a floating-point accumulator, same-signed products that overflow only once grouped
        /// reduce to a non-finite value where a sequential sum stays finite.
        constexpr size_t unroll_count = 4;
        AccumulatorType partial[unroll_count]{};
        size_t i = 0;
        const size_t unrolled_end = array_size / unroll_count * unroll_count;
        _Pragma("clang loop vectorize(disable)")
        for (; i < unrolled_end; i += unroll_count)
            for (size_t j = 0; j < unroll_count; ++j)
                partial[j] += static_cast<AccumulatorType>(x[i + j]) * static_cast<AccumulatorType>(y[i + j]);

        AccumulatorType ab = 0;
        for (const auto & p : partial)
            ab += p;
        for (; i != array_size; ++i)
            ab += static_cast<AccumulatorType>(x[i]) * static_cast<AccumulatorType>(y[i]);
        *result = static_cast<Float64>(ab);
    }

    /// Each dimension with agreeing signs contributes scale^2, each dimension with differing signs contributes -scale^2.
    static Float64 fromHammingDistance(size_t hamming, size_t dims, Float64 scale)
    {
        return scale * scale * (static_cast<Float64>(dims) - 2.0 * static_cast<Float64>(hamming));
    }

    static Float64 fromSignedSum(Float64 signed_sum, Float64 /*squared_norm*/, size_t /*dims*/, Float64 scale)
    {
        return scale * signed_sum;
    }
};

/** Each [L2/cosine/...]DistanceTransposed has two calling conventions:
  * 1. User-facing (documented): DistanceTransposed(qbit, ref_vec, precision)
  * 2. Internal (undocumented): DistanceTransposed(vec.1, ..., vec.precision, qbit_size, ref_vec)
  *
  * The second form is generated by ...DistanceTransposedPartialReadsPass for partial column reads.
  * It is not exposed in documentation and users should not call it directly.
  *
  * IMPORTANT: In the second form, ref_vec type must match the original QBit element type
  * (Int8/BFloat16/Float32/Float64). This is the only way to determine the QBit type since we
  * only receive individual bit planes. Type mismatches will produce incorrect results.
  */

/// When `Quantized` is true the function operates on a `QBit(Int8)` whose codes were produced by the `quantizeBFloat16ToInt8`
/// Lloyd-Max codec. Because that quantizer is non-linear, the distance cannot be computed on the `Int8` codes directly: each
/// reconstructed code is dequantized to a precision-specific Float32 prefix centroid on the fly (the conditional mean of the
/// retained prefix interval for `p < 8`, or the exact BFloat16 reconstruction at `p = 8`) and the distance is
/// computed against the reference (query) vector. The reference vector is polymorphic: a `Float` reference is the query, compared
/// directly (asymmetric distance) and cast to `Float32` -- the reconstruction precision of the dequantized codes -- exactly as the
/// non-quantized transposed functions cast the reference to the QBit element type (so a `BFloat16` query widens to `Float32`
/// losslessly and a `Float64` query is narrowed to the `Float32` compute precision, since the stored side reconstructs only to
/// `Float32`). An `Array(Int8)` reference is instead treated as `quantizeBFloat16ToInt8` codes and dequantized to its exact Lloyd-Max
/// levels (equivalent to `dequantizeInt8ToBFloat16`). Note that `p` truncates only the stored `QBit` codes; the `Array(Int8)`
/// reference is a complete query and is always reconstructed at full 8-bit precision (row 8 of the LUT), so the comparison is a
/// symmetric quantized-vs-quantized distance only at `p = 8` -- for `p < 8` only the stored side is read at coarser precision. The
/// function is registered under the `...Quantized` name (e.g. `cosineDistanceTransposedQuantized`).
template <typename Kernel, bool Quantized = false>
class FunctionArrayDistance : public IFunction
{
public:
    [[nodiscard]] String getName() const override
    {
        if constexpr (Quantized)
            return String(Kernel::name) + "Quantized";
        else
            return Kernel::name;
    }
    static FunctionPtr create(ContextPtr context)
    {
        return std::make_shared<FunctionArrayDistance>(context && context->getSettingsRef()[Setting::qbit_one_bit_symmetric_distance]);
    }

    explicit FunctionArrayDistance(bool one_bit_symmetric_) : one_bit_symmetric(one_bit_symmetric_) { }

    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {}; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    /// Two call shapes:
    ///   `<Kernel>DistanceTransposed(qbit, ref_vec, precision)`             — 3 args
    ///   `<Kernel>DistanceTransposed(vec.1, ..., vec.p, qbit_size, ref_vec)` — 2 + p args
    /// The second shape is an internal compiler-generated optimisation and
    /// is not normally written by users; the runtime validates the exact
    /// shape and the QBit/element types. Result is always `Float64`.
    [[nodiscard]] String getSignatureString() const override
    {
        return "(QBit, Array, const UInt8) -> Float64"
               " OR (FixedString, ..., UInt, Array) -> Float64";
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        if (arguments.size() < 3)
            throw Exception(
                ErrorCodes::TOO_FEW_ARGUMENTS_FOR_FUNCTION,
                "Number of arguments for function {} can't be {}, should be at least 3",
                getName(),
                arguments.size());

        /// Check if we are in the optimised internal calling convention generated by DistanceTransposedPartialReadsPass:
        ///   non-strided: DistanceTransposed(vec.1, ..., vec.p, qbit_size, ref_vec)
        ///   strided:     DistanceTransposed(plane..., stride, used_dims, ref_vec)
        /// If something goes wrong, we fallback to the original DistanceTransposed(qbit, ref_vec, precision[, used_dims]) handling. The
        /// arguments in optimised case are generated by us and are almost certainly correct. It is extremely unlikely that a user will
        /// write the optimised case manually. Thus, any error in arguments is treated as user error from the original case.
        if (parseInternalArguments(arguments).has_value())
            return make_intrusive<DataTypeFloat64>();

        if (arguments.size() > 4)
            throw Exception(
                ErrorCodes::TOO_MANY_ARGUMENTS_FOR_FUNCTION,
                "Number of arguments for function {} is {}. Expected 3 or 4",
                getName(),
                arguments.size());

        /// Check the first two arguments
        const auto * zeroth_arg_type = checkAndGetDataType<DataTypeQBit>(arguments[0].type.get());
        const auto * first_arg_type = checkAndGetDataType<DataTypeArray>(arguments[1].type.get());

        if (!zeroth_arg_type)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "First argument of function {} must be a QBit", getName());

        if constexpr (Quantized)
        {
            if (!WhichDataType(zeroth_arg_type->getElementType()).isInt8())
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "First argument of function {} must be a QBit(Int8) holding quantizeBFloat16ToInt8 codes, got QBit({})",
                    getName(),
                    zeroth_arg_type->getElementType()->getName());
        }

        if (!first_arg_type)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Second argument of function {} must be an Array", getName());

        /// Check that precision (third argument) is valid
        const auto & precision_col = arguments[2];
        WhichDataType which(precision_col.type);

        if (!which.isUInt8())
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "The third argument of function {} must be a UInt8 constant, got {}",
                getName(),
                precision_col.type->getName());

        if (!(precision_col.column && precision_col.column->isConst()))
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "The third argument of function {} must be a UInt8 constant, got {} (not constant)",
                getName(),
                precision_col.type->getName());

        const auto precision = precision_col.column->getUInt(0);
        const auto element_size = zeroth_arg_type->getElementSize();

        if (precision == 0 || precision > element_size)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The third argument (precision) of function {} must be in range [1, {}] for {} QBit, got {}",
                getName(),
                element_size,
                zeroth_arg_type->getElementType()->getName(),
                precision);

        /// Optional fourth argument: the number of dimensions to read (for Matryoshka-style partial-dimension search).
        if (arguments.size() == 4)
        {
            const auto & used_dims_col = arguments[3];
            if (!WhichDataType(used_dims_col.type).isUInt() || !(used_dims_col.column && used_dims_col.column->isConst()))
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "The fourth argument (used_dims) of function {} must be a UInt constant, got {}",
                    getName(),
                    used_dims_col.type->getName());

            const auto used_dims = used_dims_col.column->getUInt(0);
            const auto dimension = zeroth_arg_type->getDimension();
            const auto stride = zeroth_arg_type->getStride();

            if (used_dims == 0 || used_dims > dimension || used_dims % stride != 0)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "The fourth argument (used_dims) of function {} must be a positive multiple of the QBit stride {} not exceeding the "
                    "dimension {}, got {}",
                    getName(),
                    stride,
                    dimension,
                    used_dims);
        }

        return make_intrusive<DataTypeFloat64>();
    }

    /// Parameters parsed from the internal (optimised) calling convention.
    struct InternalArguments
    {
        size_t num_planes; /// Number of bit-plane FixedString columns at the front of the argument list.
        size_t precision; /// Number of bit planes per stride group.
        size_t stride; /// Number of dimensions per stride group.
        size_t used_dims; /// Total number of reconstructed dimensions (num_groups * stride).
    };

    /// Detects and validates the internal forms:
    ///   non-strided: (plane_0, ..., plane_{p-1}, qbit_size, ref_vec)              -- one trailing UInt size
    ///   strided:     (plane_0, ..., plane_{g*p-1}, stride, used_dims, ref_vec)         -- two trailing UInt sizes, planes group-major
    /// Returns std::nullopt if `arguments` is not a (valid) internal form (e.g. it is the user-facing form).
    ///
    /// `require_const_sizes` must be true during type inference (the sizes are constants generated by the optimiser pass), but false
    /// during execution: `useDefaultImplementationForConstants` may have unwrapped the all-constant case into non-const single-row
    /// columns by the time `executeImpl` runs, while the values read via `getUInt(0)` are still correct.
    [[nodiscard]] std::optional<InternalArguments> parseInternalArguments(const ColumnsWithTypeAndName & arguments, bool require_const_sizes = true) const
    {
        constexpr size_t max_precision = 64;

        if (arguments.size() < 3)
            return {};

        const auto * ref_vec_type = checkAndGetDataType<DataTypeArray>(arguments.back().type.get());
        if (!ref_vec_type)
            return {};

        if (!DataTypeQBit::isSupportedElementType(ref_vec_type->getNestedType()))
            return {};

        auto is_uint_size = [require_const_sizes](const ColumnWithTypeAndName & arg)
        { return arg.column && (!require_const_sizes || arg.column->isConst()) && WhichDataType(arg.type).isUInt(); };

        /// The element right before the reference vector is always a UInt size (qbit_size for non-strided, used_dims for strided).
        if (!is_uint_size(arguments[arguments.size() - 2]))
            return {};

        /// The sizes are user-controllable constants: reject anything above the maximum QBit dimension up front, so impossible sizes
        /// fall through to the user-facing path with a clear error and later arithmetic on them cannot overflow.
        auto is_valid_dimension = [](size_t n) { return n != 0 && n <= DataTypeQBit::MAX_DIMENSION; };

        InternalArguments res{};

        /// Strided form has a second UInt size (the stride) right before the used_dims size.
        const bool strided = arguments.size() >= 4 && is_uint_size(arguments[arguments.size() - 3]);
        if (strided)
        {
            res.stride = arguments[arguments.size() - 3].column->getUInt(0);
            res.used_dims = arguments[arguments.size() - 2].column->getUInt(0);
            res.num_planes = arguments.size() - 3;

            if (!is_valid_dimension(res.stride) || !is_valid_dimension(res.used_dims) || res.used_dims % res.stride != 0)
                return {};
            const size_t num_groups = res.used_dims / res.stride;
            if (res.num_planes == 0 || res.num_planes % num_groups != 0)
                return {};
            res.precision = res.num_planes / num_groups;
        }
        else
        {
            res.used_dims = arguments[arguments.size() - 2].column->getUInt(0);
            res.stride = res.used_dims;
            res.num_planes = arguments.size() - 2;
            res.precision = res.num_planes;

            if (!is_valid_dimension(res.used_dims))
                return {};
        }

        if (res.precision == 0 || res.precision > max_precision)
            return {};

        /// All bit-plane arguments must be FixedString of the per-group size.
        const auto plane_bytes = DataTypeQBit::bitsToBytes(res.stride);
        for (size_t i = 0; i < res.num_planes; ++i)
        {
            const auto * arg_type = checkAndGetDataType<DataTypeFixedString>(arguments[i].type.get());
            if (!arg_type || arg_type->getN() != plane_bytes)
                return {};
        }

        /// For the quantized form the QBit is always Int8 (8 bit planes) and the reference vector is either the full-precision
        /// Float32 query or a quantized Array(Int8) query, so the reference type no longer encodes the QBit element type; cap the
        /// precision at 8 directly.
        if constexpr (Quantized)
        {
            /// The quantized internal form is only ever generated with an Array(Float32) reference (DistanceTransposedPartialReadsPass
            /// casts a Float query to Array(Float32)) or an Array(Int8) reference (a quantized query, passed through unchanged), and
            /// executeQuantizedDistanceCalculation reads it as ColumnVector<Float32> or dequantizes it from ColumnVector<Int8>
            /// accordingly. Reject any other element type so a hand-written internal call with e.g. an Array(Float64) or Array(BFloat16)
            /// reference falls through to the user-facing path and gets a clean ILLEGAL_TYPE_OF_ARGUMENT instead of reinterpreting the
            /// reference vector's memory as Float32.
            const WhichDataType ref_which(ref_vec_type->getNestedType());
            if (!ref_which.isFloat32() && !ref_which.isInt8())
                return {};

            if (res.precision > 8)
                return {};
        }
        else
        {
            /// The type of reference vector dictates what type QBit had before we sliced it into bit planes.
            /// Check that the precision doesn't exceed the maximum for the reference vector type.
            const size_t max_precision_for_type = ref_vec_type->getNestedType()->getSizeOfValueInMemory() * 8;
            if (res.precision > max_precision_for_type)
                return {};
        }

        return res;
    }


    [[nodiscard]] ColumnPtr
    executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /* result_type */, size_t input_rows_count) const override
    {
        const auto & last_arg = arguments.back();

        /// The user-facing form DistanceTransposed(qbit, ref_vec, precision[, used_dims]) has a QBit as the first argument.
        if (checkAndGetDataType<DataTypeQBit>(arguments[0].type.get()))
            return executeWithQBitColumnConverted(arguments, input_rows_count);

        /// Otherwise we are in the internal form generated by the optimiser pass (or written manually):
        ///   non-strided: (vec.1, ..., vec.p, qbit_size, ref_vec)
        ///   strided:     (plane..., stride, used_dims, ref_vec)   -- planes group-major
        /// The sizes may have been unwrapped from constants by useDefaultImplementationForConstants, so don't require them to be const.
        const auto parsed = parseInternalArguments(arguments, /*require_const_sizes=*/false);
        chassert(parsed.has_value());
        const size_t precision = parsed->precision;
        const size_t stride = parsed->stride;
        const size_t used_dims = parsed->used_dims;
        const size_t num_planes = parsed->num_planes;

        /// Check that the reference vector has at least as many elements as the reconstructed dimension.
        /// A larger reference vector is allowed: only its first `used_dims` elements are used and the rest are truncated.
        /// This lets a full-size query vector be reused for Matryoshka-style partial-dimension search (a smaller `used_dims`)
        /// without having to slice it first.
        const auto reference_column = extractFromConst(arguments.back().column);
        const ColumnArray & reference_vector = assert_cast<const ColumnArray &>(*reference_column);
        const auto & offsets = reference_vector.getOffsets();

        /// In dry run, the offsets can be empty with non-constant reference vector
        if (!offsets.empty())
        {
            for (size_t i = 0; i < reference_vector.size(); ++i)
            {
                if (offsets[i] - offsets[static_cast<ssize_t>(i) - 1] < used_dims)
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "The reference vector in the last argument of function {} is too small. Got: {}, expected at least: {}",
                        getName(),
                        offsets[i] - offsets[static_cast<ssize_t>(i) - 1],
                        used_dims);
            }
        }

        /// Continue with execution
        auto type_y = checkAndGetDataType<DataTypeArray>(last_arg.type.get())->getNestedType()->getTypeId();

        /// Expand constant bit plane columns to input_rows_count rows so executeDistanceCalculation doesn't need to handle constants
        ColumnsWithTypeAndName expanded_planes;
        expanded_planes.reserve(num_planes);
        for (size_t i = 0; i < num_planes; ++i)
        {
            const auto & arg = arguments[i];
            if (arg.column->isConst())
                expanded_planes.emplace_back(arg.column->convertToFullColumnIfConst(), arg.type, arg.name);
            else
                expanded_planes.emplace_back(arg);
        }

        if constexpr (Quantized)
        {
            const bool ref_is_const = arguments.back().column->isConst();

            /// A single bit plane reconstructs every code to the symmetric +-m prefix centroid of row 1 of the Lloyd-Max LUT, so the
            /// one-bit paths apply with the scale m. The Float32 reference is used verbatim and an Int8 reference of codes is
            /// dequantized at full precision, exactly as executeQuantizedDistanceCalculation does (for the symmetric path only the
            /// signs of the dequantized values matter, and they are the sign bits of the codes).
            if (precision == 1)
            {
                const Float64 scale = static_cast<Float64>(LloydMax::transposedDequantLUT()[1][0]);
                if (one_bit_symmetric)
                {
                    auto execute_symmetric = [&]<typename RefT>() -> ColumnPtr
                    {
                        return ref_is_const
                            ? executeOneBitSymmetricDistanceCalculation<RefT, true>(
                                  reference_vector, expanded_planes, stride, used_dims, input_rows_count, scale)
                            : executeOneBitSymmetricDistanceCalculation<RefT, false>(
                                  reference_vector, expanded_planes, stride, used_dims, input_rows_count, scale);
                    };
                    return type_y == TypeIndex::Int8 ? execute_symmetric.template operator()<Int8>()
                                                     : execute_symmetric.template operator()<Float32>();
                }

                PaddedPODArray<Float32> ref_dequantized;
                std::optional<PaddedSpan<const Float32>> ref_values;
                if (type_y == TypeIndex::Int8)
                {
                    const auto & ref_codes = assert_cast<const ColumnVector<Int8> &>(reference_vector.getData()).getData();
                    const std::array<Float32, 256> & dequant_ref = LloydMax::transposedDequantLUT()[8];
                    ref_dequantized.resize(ref_codes.size());
                    for (size_t i = 0; i < ref_codes.size(); ++i)
                        ref_dequantized[i] = dequant_ref[static_cast<uint8_t>(ref_codes[i])];
                    ref_values = ref_dequantized;
                }
                else
                {
                    ref_values = assert_cast<const ColumnVector<Float32> &>(reference_vector.getData()).getData();
                }
                return ref_is_const
                    ? executeOneBitAsymmetricDistanceCalculation<Float32, true>(
                          *ref_values, reference_vector.getOffsets(), expanded_planes, stride, used_dims, input_rows_count, scale)
                    : executeOneBitAsymmetricDistanceCalculation<Float32, false>(
                          *ref_values, reference_vector.getOffsets(), expanded_planes, stride, used_dims, input_rows_count, scale);
            }

            /// The QBit is Int8 (Lloyd-Max codes) and the reference vector is Float32. Reconstruct each code with the
            /// precision-specific prefix centroid and compute the distance against the reference. See
            /// executeQuantizedDistanceCalculation.
            return ref_is_const
                ? executeQuantizedDistanceCalculation<true>(reference_vector, expanded_planes, precision, stride, used_dims, input_rows_count)
                : executeQuantizedDistanceCalculation<false>(reference_vector, expanded_planes, precision, stride, used_dims, input_rows_count);
        }

        /// We need to find two types: the type of the reference vector and the type of the calculation.
        /// The type of calculation is determined by the value of `precision. For example, if col_x is Float32 and p = 16, we will only have
        /// 16 meaningful bits to calculate the distance. So we can downcast the reference vector to BFloat16 and do calculations faster.
        auto dispatch_by_accum_type = [&]<typename RefT>(auto func)
        {
            /// Int8 has only 8 bits and cannot be downcasted to a narrower type, so calculations are always done in Int8.
            if constexpr (std::is_same_v<RefT, Int8>)
            {
                return func.template operator()<Int8, Int8>();
            }
            else
            {
                /// Downcast only while the centre-fill midpoint (the most significant dropped bit) stays representable in the
                /// narrower calculation word, i.e. `precision` is strictly below the narrow width. At `precision == 16` a Float32
                /// element still drops 16 mantissa bits and its midpoint is the bit just below a BFloat16 word, so that boundary
                /// case must keep the full Float32 width; a BFloat16 element at `precision == 16` drops nothing and stays BFloat16.
                auto calc_type
                    = (precision < 16 || std::is_same_v<RefT, BFloat16>
                           ? TypeToTypeIndex<BFloat16>
                           : (precision <= 32 ? TypeToTypeIndex<Float32> : TypeToTypeIndex<Float64>));

                /// Float64 cannot be downcasted to Float32 or BFloat16 in an easy way by reordering bits. That is why with it we always do
                /// calculations in full width. Alternatively, we could static_cast each element when calculating, but it is slower.
                if (std::is_same_v<RefT, Float64>)
                    return func.template operator()<RefT, Float64>();
                else if (calc_type == TypeToTypeIndex<Float32>)
                    return func.template operator()<RefT, Float32>();
                else if (calc_type == TypeToTypeIndex<BFloat16>)
                    return func.template operator()<RefT, BFloat16>();
                else
                    UNREACHABLE();
            }
        };

        const bool ref_is_const = arguments.back().column->isConst();

        auto execute_with_type = [&]<typename T>() -> ColumnPtr
        {
            /// A single bit plane keeps only the sign, and the general path would reconstruct every element to the `centre_fill`
            /// of its sign cell: +-64 (0x40) for a raw Int8 and +-2.0 (the top exponent bit) for a float. The one-bit paths
            /// reproduce these magnitudes without untransposing the plane.
            if (precision == 1)
            {
                constexpr Float64 scale = std::is_same_v<T, Int8> ? 64.0 : 2.0;
                if (one_bit_symmetric)
                    return ref_is_const
                        ? executeOneBitSymmetricDistanceCalculation<T, true>(
                              reference_vector, expanded_planes, stride, used_dims, input_rows_count, scale)
                        : executeOneBitSymmetricDistanceCalculation<T, false>(
                              reference_vector, expanded_planes, stride, used_dims, input_rows_count, scale);

                const auto & ref_values = assert_cast<const ColumnVector<T> &>(reference_vector.getData()).getData();
                return ref_is_const
                    ? executeOneBitAsymmetricDistanceCalculation<T, true>(
                          ref_values, reference_vector.getOffsets(), expanded_planes, stride, used_dims, input_rows_count, scale)
                    : executeOneBitAsymmetricDistanceCalculation<T, false>(
                          ref_values, reference_vector.getOffsets(), expanded_planes, stride, used_dims, input_rows_count, scale);
            }

            return dispatch_by_accum_type.template operator()<T>(
                [&]<typename RefT, typename CalcT>()
                {
                    return ref_is_const
                        ? executeDistanceCalculation<RefT, CalcT, true>(
                              reference_vector, expanded_planes, precision, stride, used_dims, input_rows_count)
                        : executeDistanceCalculation<RefT, CalcT, false>(
                              reference_vector, expanded_planes, precision, stride, used_dims, input_rows_count);
                });
        };

        /// Dispatch to type-specific implementation based on reference vector type
        switch (type_y)
        {
            case TypeIndex::Int8:
                return execute_with_type.template operator()<Int8>();
            case TypeIndex::BFloat16:
                return execute_with_type.template operator()<BFloat16>();
            case TypeIndex::Float32:
                return execute_with_type.template operator()<Float32>();
            case TypeIndex::Float64:
                return execute_with_type.template operator()<Float64>();
            default:
                UNREACHABLE();
        }
    }


private:
    /// The setting `qbit_one_bit_symmetric_distance`: at precision 1, reduce the reference vector to its signs as well.
    const bool one_bit_symmetric;

    static ColumnPtr extractFromConst(const ColumnPtr & column)
    {
        return column->isConst() ? assert_cast<const ColumnConst *>(column.get())->getDataColumnPtr() : column;
    }

    /// DistanceTransposed(qbit, ref_vec, precision[, used_dims]) case. Convert arguments to the internal bit-plane form before executing.
    /// For non-strided QBit this produces (qbit.1, ..., qbit.p, dimension, ref_vec); for strided QBit it produces the group-major
    /// (plane..., stride, used_dims, ref_vec) form covering only the first `used_dims / stride` stride groups.
    [[nodiscard]] ColumnPtr executeWithQBitColumnConverted(const ColumnsWithTypeAndName & arguments, size_t input_rows_count) const
    {
        ColumnsWithTypeAndName converted_arguments;

        const auto * qbit_type = assert_cast<const DataTypeQBit *>(arguments[0].type.get());
        const auto qbit_column = extractFromConst(arguments[0].column);
        const auto * qbit_ptr = assert_cast<const ColumnQBit *>(qbit_column.get());
        const auto & qbit_tuple = assert_cast<const ColumnTuple &>(qbit_ptr->getTupleColumn());
        const auto precision = arguments[2].column->getUInt(0);
        const auto qbit_is_const = arguments[0].column->isConst();
        const auto element_size = qbit_type->getElementSize();
        const auto stride = qbit_type->getStride();
        const auto dimension = qbit_type->getDimension();
        const auto bit_plane_type = qbit_type->getNestedTupleElementType();
        const bool is_strided = qbit_type->getNumStrides() > 1;

        /// The number of dimensions to read. Defaults to the full dimension when the optional 4th argument is absent.
        const size_t used_dims = (arguments.size() == 4) ? arguments[3].column->getUInt(0) : dimension;

        auto add_plane = [&](size_t tuple_idx)
        {
            auto bit_plane_col = qbit_tuple.getColumn(tuple_idx).getPtr();
            /// If QBit was constant, wrap the bit plane in ColumnConst to preserve const-ness for downstream handling
            if (qbit_is_const)
                bit_plane_col = ColumnConst::create(std::move(bit_plane_col), input_rows_count);
            converted_arguments.emplace_back(std::move(bit_plane_col), bit_plane_type, toString(tuple_idx + 1));
        };

        if (is_strided)
        {
            const size_t num_groups = used_dims / stride;
            /// Group-major order: for each stride group, its first `precision` bit planes (tuple index = group * element_size + bit).
            for (size_t group = 0; group < num_groups; ++group)
                for (size_t bit = 0; bit < precision; ++bit)
                    add_plane(group * element_size + bit);

            converted_arguments.emplace_back(
                DataTypeUInt64().createColumnConst(1, stride), make_intrusive<DataTypeUInt64>(), "stride");
            converted_arguments.emplace_back(DataTypeUInt64().createColumnConst(1, used_dims), make_intrusive<DataTypeUInt64>(), "used_dims");
        }
        else
        {
            for (size_t bit = 0; bit < precision; ++bit)
                add_plane(bit);

            converted_arguments.emplace_back(
                DataTypeUInt64().createColumnConst(1, dimension), make_intrusive<DataTypeUInt64>(), "dimension");
        }

        /// Cast reference vector to match QBit element type to ensure correct dispatch. For the quantized form the QBit codes are
        /// dequantized to Float32 levels on the fly, so a Float reference (query) is cast to Array(Float32); a quantized Array(Int8)
        /// reference is passed through unchanged and dequantized on the fly exactly like the QBit codes.
        auto ref_vec_type = arguments[1].type;
        auto expected_ref_vec_type = [&]() -> boost::intrusive_ptr<DataTypeArray>
        {
            if constexpr (Quantized)
            {
                if (const auto * ref_array = checkAndGetDataType<DataTypeArray>(ref_vec_type.get());
                    ref_array && WhichDataType(ref_array->getNestedType()).isInt8())
                    return make_intrusive<DataTypeArray>(make_intrusive<DataTypeInt8>());
                return make_intrusive<DataTypeArray>(make_intrusive<DataTypeFloat32>());
            }
            else
                return make_intrusive<DataTypeArray>(qbit_type->getElementType());
        }();

        if (ref_vec_type->equals(*expected_ref_vec_type))
        {
            converted_arguments.emplace_back(arguments[1]);
        }
        else
        {
            auto casted_column = castColumn(arguments[1], expected_ref_vec_type);
            converted_arguments.emplace_back(casted_column, expected_ref_vec_type, arguments[1].name);
        }

        /// We go back to the function that called us, but now with converted arguments
        return executeImpl(converted_arguments, nullptr, input_rows_count);
    }

#if USE_SIMSIMD
    template <typename CalcT>
    using SimdScalar = std::conditional_t<std::is_same_v<CalcT, Int8>, simsimd_i8_t,
        std::conditional_t<std::is_same_v<CalcT, BFloat16>, simsimd_bf16_t,
            std::conditional_t<std::is_same_v<CalcT, Float32>, simsimd_f32_t, simsimd_f64_t>>>;

    /// The exact type of the kernel: calling it through a punned type fails Clang CFI (`cfi-icall`).
    template <typename CalcT>
    using SimdKernel = void (*)(const SimdScalar<CalcT> *, const SimdScalar<CalcT> *, simsimd_size_t, simsimd_distance_t *);

    template <typename CalcT>
    static void callSimdKernel(SimdKernel<CalcT> kernel, const CalcT * a, const CalcT * b, size_t n, Float64 * res)
    {
        kernel(reinterpret_cast<const SimdScalar<CalcT> *>(a), reinterpret_cast<const SimdScalar<CalcT> *>(b), n, res);
    }

    /// Resolve the SimSIMD kernel for this distance metric and calculation type, or nullptr if none exists.
    template <typename CalcT>
    static SimdKernel<CalcT> resolveSimdKernel()
    {
        const simsimd_datatype_t datatype = std::is_same_v<CalcT, Int8>
            ? simsimd_datatype_i8_k
            : (std::is_same_v<CalcT, BFloat16> ? simsimd_datatype_bf16_k
                                               : (std::is_same_v<CalcT, Float32> ? simsimd_datatype_f32_k : simsimd_datatype_f64_k));
        simsimd_kernel_punned_t simd_kernel = nullptr;
        simsimd_capability_t used_capability = simsimd_cap_any_k;
        simsimd_find_kernel_punned(Kernel::metric_kind, datatype, simsimd_capabilities(), simsimd_cap_any_k, &simd_kernel, &used_capability);
        /// SimSIMD does not implement every (metric, datatype) pair for every ISA, so a `serial` capability means
        /// it has no vector kernel for this host. Its serial `dot` is the same sum in the same accumulator width
        /// as `distanceScalar` above, while its `l2` and `cos` are not.
        if (Kernel::metric_kind == simsimd_metric_dot_k && is_floating_point<CalcT> && used_capability == simsimd_cap_serial_k)
            return nullptr;
        return std::bit_cast<SimdKernel<CalcT>>(simd_kernel); /// NOLINT(bugprone-bitwise-pointer-cast)
    }
#endif

    /// The rows of the default one-bit path for a constant reference vector: the signed sum of every row from the tables
    /// (see `executeOneBitAsymmetricDistanceCalculation`) and the distance from it.
    ///
    /// A function of its own that takes what the loop reads by value. The rest of the path is inlined into `executeImpl`,
    /// where this loop would share the registers with everything else that is alive in that function: a change in another
    /// place of it then decides whether the number of rows is read from the stack for every row, and how much padding
    /// is executed between the parts of the loop (`qbit_distance_transposed_micro`).
    template <typename TableT, typename AccT>
    static NO_INLINE void oneBitDistancesToConstReference(
        const UInt8 * const * plane_data,
        const TableT * table,
        const size_t num_groups,
        const size_t bytes_per_group,
        const Float64 y2,
        const size_t used_dims,
        const Float64 scale,
        Float64 * out,
        const size_t rows)
    {
        for (size_t row = 0; row < rows; ++row)
        {
            /// Four independent partial sums, so the lookups are not one dependent add chain. They are named scalars
            /// rather than an array indexed by `byte % 4`: an indexed array lives in memory, and the 128-bit reload of
            /// two partials at the end of a row, straddling the 64-bit store that last updated one of them, cannot be
            /// forwarded from the store buffer and stalls every row (`qbit_distance_transposed_micro`).
            AccT partial0{};
            AccT partial1{};
            AccT partial2{};
            AccT partial3{};
            for (size_t group = 0; group < num_groups; ++group)
            {
                const UInt8 * stored = plane_data[group] + row * bytes_per_group;
                const TableT * entries = table + group * bytes_per_group * 256;
                size_t byte = 0;
                for (; byte + 4 <= bytes_per_group; byte += 4)
                {
                    partial0 += entries[(byte + 0) * 256 + stored[byte + 0]];
                    partial1 += entries[(byte + 1) * 256 + stored[byte + 1]];
                    partial2 += entries[(byte + 2) * 256 + stored[byte + 2]];
                    partial3 += entries[(byte + 3) * 256 + stored[byte + 3]];
                }
                /// The tail keeps the `byte % 4` assignment of the loop above, so every partial sum receives the same
                /// addends in the same order as before and the result is unchanged.
                switch (bytes_per_group - byte)
                {
                    case 3:
                        partial2 += entries[(byte + 2) * 256 + stored[byte + 2]];
                        [[fallthrough]];
                    case 2:
                        partial1 += entries[(byte + 1) * 256 + stored[byte + 1]];
                        [[fallthrough]];
                    case 1:
                        partial0 += entries[byte * 256 + stored[byte]];
                        break;
                    default:
                        break;
                }
            }
            const Float64 signed_sum = static_cast<Float64>(partial0 + partial1 + partial2 + partial3);
            out[row] = Kernel::fromSignedSum(signed_sum, y2, used_dims, scale);
        }
    }

    /// Default one-bit (`precision == 1`) path: the reference vector keeps its full precision (asymmetric distance), so the
    /// results are those of the general path for the sign-only reconstruction, computed without untransposing anything.
    ///
    /// Every stored element is known only as a sign s_i and reconstructed as scale * s_i, so all three kernels are functions of
    /// the signed sum S = sum s_i * y_i, of the squared norm of the reference and of the dimension (`Kernel::fromSignedSum`).
    /// S is computed straight from the packed sign plane: for a constant reference, a 256-entry table per plane byte holds the
    /// partial sum of +-y over the 8 dimensions of that byte for every bit pattern, so a row costs one table lookup per byte of
    /// its sign plane instead of an untranspose of the plane into `used_dims` words followed by a distance kernel.
    template <typename YT, bool ref_is_const>
    [[nodiscard]] ColumnPtr executeOneBitAsymmetricDistanceCalculation(
        PaddedSpan<const YT> ref_values,
        IColumn::OffsetsView ref_offsets,
        const ColumnsWithTypeAndName & planes,
        const size_t stride,
        const size_t used_dims,
        const size_t input_rows_count,
        const Float64 scale) const
    {
        const size_t num_groups = used_dims / stride;
        const size_t bytes_per_group = DataTypeQBit::bitsToBytes(stride);
        const size_t plane_bytes = num_groups * bytes_per_group;

        /// Sums of Int8 elements stay exact in integers; float sums use the width of the reference element.
        using TableT = std::conditional_t<std::is_same_v<YT, Int8>, Int32, std::conditional_t<std::is_same_v<YT, Float64>, Float64, Float32>>;
        using AccT = std::conditional_t<std::is_same_v<YT, Int8>, Int64, TableT>;

        auto stored_plane = [&](size_t group) -> const UInt8 *
        {
            return reinterpret_cast<const UInt8 *>(assert_cast<const ColumnFixedString &>(*planes[group].column).getChars().data());
        };

        /// Dimension `d` of a group lives in bit `d % 8` of byte `bytes_per_group - 1 - d / 8` (see SerializationQBit::transposeBits);
        /// bits above `stride % 8` of byte 0 are padding and get a zero weight.
        auto dimension_of = [&](size_t byte, size_t bit) -> std::optional<size_t>
        {
            const size_t d = 8 * (bytes_per_group - 1 - byte) + bit;
            return d < stride ? std::optional<size_t>(d) : std::nullopt;
        };

        auto squared_norm = [&](const YT * y) -> Float64
        {
            AccT sum = 0;
            for (size_t d = 0; d < used_dims; ++d)
                sum += static_cast<AccT>(y[d]) * static_cast<AccT>(y[d]);
            return static_cast<Float64>(sum);
        };

        auto col_res = ColumnVector<Float64>::create(input_rows_count);
        auto & result_data = col_res->getData();

        if constexpr (ref_is_const)
        {
            const YT * y = ref_values.data();
            const Float64 y2 = squared_norm(y);

            /// table[(group * bytes_per_group + byte) * 256 + pattern] = sum over the 8 dimensions of that byte of +-y_d, where the
            /// sign is negative for the dimensions whose bit is set in `pattern`.
            PODArray<TableT> table(plane_bytes * 256);
            for (size_t group = 0; group < num_groups; ++group)
            {
                for (size_t byte = 0; byte < bytes_per_group; ++byte)
                {
                    TableT weights[8];
                    for (size_t bit = 0; bit < 8; ++bit)
                    {
                        const auto d = dimension_of(byte, bit);
                        weights[bit] = d ? static_cast<TableT>(y[group * stride + *d]) : TableT(0);
                    }
                    TableT * entries = table.data() + (group * bytes_per_group + byte) * 256;
                    for (size_t pattern = 0; pattern < 256; ++pattern)
                    {
                        TableT sum = 0;
                        for (size_t bit = 0; bit < 8; ++bit)
                            sum += ((pattern >> bit) & 1) ? -weights[bit] : weights[bit];
                        entries[pattern] = sum;
                    }
                }
            }

            /// The plane pointers do not change between rows.
            PODArray<const UInt8 *> plane_data(num_groups);
            for (size_t group = 0; group < num_groups; ++group)
                plane_data[group] = stored_plane(group);

            oneBitDistancesToConstReference<TableT, AccT>(
                plane_data.data(), table.data(), num_groups, bytes_per_group, y2, used_dims, scale, result_data.data(), input_rows_count);
        }
        else
        {
            /// One reference vector per row: no table pays off, so add the +-y_d up directly from the bits.
            for (size_t row = 0; row < input_rows_count; ++row)
            {
                const YT * y = ref_values.data() + (row == 0 ? 0 : ref_offsets[row - 1]);
                AccT sum = 0;
                for (size_t group = 0; group < num_groups; ++group)
                {
                    const UInt8 * stored = stored_plane(group) + row * bytes_per_group;
                    for (size_t byte = 0; byte < bytes_per_group; ++byte)
                        for (size_t bit = 0; bit < 8; ++bit)
                            if (const auto d = dimension_of(byte, bit))
                            {
                                const AccT value = static_cast<AccT>(y[group * stride + *d]);
                                sum += ((stored[byte] >> bit) & 1) ? -value : value;
                            }
                }
                result_data[row] = Kernel::fromSignedSum(static_cast<Float64>(sum), squared_norm(y), used_dims, scale);
            }
        }

        return col_res;
    }

    /// Symmetric one-bit (`precision == 1`) path, enabled by the setting `qbit_one_bit_symmetric_distance`.
    ///
    /// With a single bit plane only the sign of every stored element is known, and the general path would reconstruct each
    /// element as +-scale (`centre_fill` gives +-2.0 for a float and +-64 for a raw Int8; the Lloyd-Max path gives the +-m prefix
    /// centroid of row 1 of its LUT). The reference vector is reduced to its signs the same way, so both sides are sign vectors
    /// of magnitude `scale` and the distance depends only on the number of dimensions whose signs differ: the Hamming distance
    /// between the stored sign bit plane and the sign bit plane of the reference. It is computed with XOR and popcount directly
    /// on the packed plane bytes, without untransposing anything, and the kernel's distance for every possible Hamming
    /// distance in `[0, used_dims]` is precomputed once into a lookup table (`Kernel::fromHammingDistance`).
    ///
    /// This is a symmetric binary distance: unlike the default path, which compares the sign-only reconstruction against the
    /// reference at full precision, the magnitudes of the reference elements take no part, so it is not the same function; it is
    /// several times cheaper still, since popcount handles 64 dimensions per instruction where the default path needs a table
    /// lookup per 8 dimensions.
    ///
    /// `planes` holds one sign bit plane per stride group: `num_groups` FixedString columns of `bytes_per_group` bytes per row.
    template <typename RefT, bool ref_is_const>
    [[nodiscard]] ColumnPtr executeOneBitSymmetricDistanceCalculation(
        const ColumnArray & col_y,
        const ColumnsWithTypeAndName & planes,
        const size_t stride,
        const size_t used_dims,
        const size_t input_rows_count,
        const Float64 scale) const
    {
        const size_t num_groups = used_dims / stride;
        const size_t bytes_per_group = DataTypeQBit::bitsToBytes(stride);
        const size_t plane_bytes = num_groups * bytes_per_group;

        /// The distance as a function of the Hamming distance, which cannot exceed the number of compared dimensions.
        PODArray<Float64> lut(used_dims + 1);
        for (size_t hamming = 0; hamming <= used_dims; ++hamming)
            lut[hamming] = Kernel::fromHammingDistance(hamming, used_dims, scale);

        /// Dimension `d` of a group lives in bit `d % 8` of byte `bytes_per_group - 1 - d / 8` of that group's plane (see
        /// SerializationQBit::transposeBits). When `stride` is not a multiple of 8 (a non-strided QBit of such a dimension) the
        /// upper bits of byte 0 are padding. The serialization never sets them and the reference plane below leaves them zero,
        /// but the internal calling convention accepts arbitrary FixedString planes, so a set padding bit of a stored plane is
        /// explicitly kept out of the count.
        const uint8_t padding_mask = stride % 8 == 0 ? 0 : static_cast<uint8_t>(0xFFu << (stride % 8));

        const auto & ref_values = assert_cast<const ColumnVector<RefT> &>(col_y.getData()).getData();
        [[maybe_unused]] const auto & ref_offsets = col_y.getOffsets();

        /// The sign bit plane of the first `used_dims` elements of a reference vector, in the layout of the stored planes. The sign
        /// is the one of the element's representation, i.e. the bit its own top bit plane would hold: `-0.0` counts as negative.
        PODArray<UInt8> ref_plane(plane_bytes);
        auto binarize_reference = [&](const RefT * ref)
        {
            memset(ref_plane.data(), 0, plane_bytes);
            for (size_t group = 0; group < num_groups; ++group)
                for (size_t d = 0; d < stride; ++d)
                    if (signBit(ref[group * stride + d]))
                        ref_plane[group * bytes_per_group + (bytes_per_group - 1 - d / 8)] |= static_cast<UInt8>(1u << (d % 8));
        };

        auto stored_plane = [&](size_t group) -> const UInt8 *
        {
            return reinterpret_cast<const UInt8 *>(assert_cast<const ColumnFixedString &>(*planes[group].column).getChars().data());
        };

        /// The Hamming distance over one stride group. The reference plane has zero padding bits, so the set padding bits of the
        /// stored plane are exactly the bits of the XOR that must not be counted.
        auto group_hamming = [&](const UInt8 * stored, const UInt8 * ref) -> size_t
        {
            return hammingDistance(stored, ref, bytes_per_group)
                - static_cast<size_t>(std::popcount(static_cast<uint8_t>(stored[0] & padding_mask)));
        };

        PODArray<size_t> hamming(input_rows_count, 0);
        if constexpr (ref_is_const)
        {
            binarize_reference(ref_values.data());
            /// Group-major, so that every stored plane is streamed sequentially.
            for (size_t group = 0; group < num_groups; ++group)
            {
                const UInt8 * stored = stored_plane(group);
                const UInt8 * ref = ref_plane.data() + group * bytes_per_group;
                for (size_t row = 0; row < input_rows_count; ++row)
                    hamming[row] += group_hamming(stored + row * bytes_per_group, ref);
            }
        }
        else
        {
            for (size_t row = 0; row < input_rows_count; ++row)
            {
                binarize_reference(ref_values.data() + (row == 0 ? 0 : ref_offsets[row - 1]));
                for (size_t group = 0; group < num_groups; ++group)
                    hamming[row] += group_hamming(stored_plane(group) + row * bytes_per_group, ref_plane.data() + group * bytes_per_group);
            }
        }

        auto col_res = ColumnVector<Float64>::create(input_rows_count);
        auto & result_data = col_res->getData();
        for (size_t row = 0; row < input_rows_count; ++row)
            result_data[row] = lut[hamming[row]];
        return col_res;
    }

    /// RefT is the type of the reference vector, CalcT is the type used for calculation.
    /// `planes` holds `num_groups * precision` FixedString bit-plane columns in group-major order (plane[g * precision + b]).
    /// Each stride group is untransposed into its own contiguous slice of the reconstructed `used_dims`-element vector.
    /// A value truncated to `precision` bit planes is reconstructed to the centre of its coarse cell (the most significant dropped
    /// bit is set) for this generic bit-pattern path. The quantized Lloyd-Max path uses conditional-mean prefix centroids instead;
    /// this centre remains a bounded, value-space-meaningful estimate here: for a float that is sign-only truncation
    /// (`precision == 1`) or mantissa truncation
    /// (`precision > exponent_bits`); once `precision` truncates exponent bits the bounded lower edge is kept instead of a
    /// centre that would jump across binades. See the reconstruction block below for the full reasoning.
    template <typename RefT, typename CalcT, bool ref_is_const>
    [[nodiscard]] ColumnPtr executeDistanceCalculation(
        const ColumnArray & col_y,
        const ColumnsWithTypeAndName & planes,
        const size_t precision,
        const size_t stride,
        const size_t used_dims,
        size_t input_rows_count) const
    {
        const size_t num_groups = used_dims / stride;
        const size_t bytes_per_group = DataTypeQBit::bitsToBytes(stride);
        /// Number of floats one group untransposes into. When strided, stride % 8 == 0, so this equals `stride` and groups pack
        /// contiguously into a `used_dims`-element buffer. For the non-strided single group it may be padded above `used_dims`.
        const size_t padded_group = bytes_per_group * 8;
        const size_t padded_array_size = num_groups * padded_group;

        /// For the sake of speed, downcast the reference vector to CalcT if `precision` is low enough
        const auto & array_data = static_cast<const ColumnVector<RefT> &>(col_y.getData()).getData();
        std::optional<PaddedSpan<const CalcT>> data_ptr;
        PaddedPODArray<CalcT> array_data_downcasted;
        if constexpr (!std::is_same_v<RefT, CalcT>)
        {
            array_data_downcasted.resize(array_data.size());
            for (size_t i = 0; i < array_data.size(); ++i)
                array_data_downcasted[i] = static_cast<CalcT>(array_data[i]);
            data_ptr = array_data_downcasted;
        }
        else
        {
            data_ptr = array_data;
        }

        /// Only needed for non-const reference vectors
        [[maybe_unused]] const auto & ref_offsets = col_y.getOffsets();

        auto col_res = ColumnVector<Float64>::create(input_rows_count);
        auto & result_data = col_res->getData();

        /// Note: the 8-bit word is `uint8_t` (not ClickHouse's `UInt8`, which is `char8_t` and does not satisfy `std::countr_zero`).
        using Word = std::conditional_t<
            sizeof(CalcT) == 1,
            uint8_t,
            std::conditional_t<sizeof(CalcT) == 2, UInt16, std::conditional_t<sizeof(CalcT) == 4, UInt32, UInt64>>>;

        /// We process 32 rows per iteration. It's a magic number, but gives a good trade-off between memory usage and performance
        constexpr size_t block_size = 32;
        VectorWithMemoryTracking<CalcT> block(block_size * padded_array_size);
        auto block_row = [&](size_t r) -> CalcT * { return block.data() + r * padded_array_size; };

        /// A value truncated to `precision` bit planes is rounded to the centre of its coarse cell by setting the most significant
        /// dropped bit. Zero-filling the dropped bits would instead reconstruct the cell's lower edge, which biases every value
        /// towards zero and degenerates at low precision: e.g. for BFloat16 at precision 1 only the sign bit survives, so every
        /// value would be reconstructed as +-0.0 and the distance would be the same for every row. When `precision` covers the
        /// whole word, the fill is zero; the dispatch in
        /// `executeImpl` downcasts to a narrower CalcT only while `precision` is strictly below the narrow width, so this happens
        /// exactly when `precision` covers the whole *element* and no bits are dropped at all. `centre_fill` is a single bit strictly
        /// below the `precision` kept planes.
        const Word centre_fill = precision < sizeof(Word) * 8 ? static_cast<Word>(Word(1) << (sizeof(Word) * 8 - 1 - precision)) : Word(0);

#if USE_SIMSIMD
        SimdKernel<CalcT> simd_kernel = resolveSimdKernel<CalcT>();
        /// SimSIMD's i8 kernels accumulate in int32, which overflows for large dimensions (the scalar
        /// fallback accumulates in Float64). Use the scalar path beyond the overflow-safe dimension.
        if constexpr (std::is_same_v<CalcT, Int8>)
            if (used_dims > static_cast<size_t>(std::numeric_limits<Int32>::max()) / Kernel::max_int8_simd_term)
                simd_kernel = nullptr;
#endif

        VectorWithMemoryTracking<const UInt8 *> plane_data(num_groups * precision);
        for (size_t i = 0; i < plane_data.size(); ++i)
            plane_data[i] = reinterpret_cast<const UInt8 *>(assert_cast<const ColumnFixedString &>(*planes[i].column).getChars().data());

#if USE_X86_64_MULTITARGET_CODE
        const auto untranspose_kernel = SerializationQBit::resolveUntransposeBitPlane<Word>();
        const bool per_plane_kernel_is_fast
            = sizeof(Word) > 1 && isArchSupported(TargetArch::x86_64_v4) && (bytes_per_group % 16 != 0 || precision < 8);
#else
        constexpr auto untranspose_kernel = TargetSpecific::Default::untransposeBitPlaneImpl<Word>;
        constexpr bool per_plane_kernel_is_fast = false;
#endif
        const bool untranspose_one_plane_at_a_time
            = per_plane_kernel_is_fast || !untransposeAllPlanesIsFaster<Word>(precision, bytes_per_group);

        for (size_t base_row = 0; base_row < input_rows_count; base_row += block_size)
        {
            const size_t rows_in_block = std::min(block_size, input_rows_count - base_row);

            if (untranspose_one_plane_at_a_time)
            {
                memset(block.data(), 0, rows_in_block * padded_array_size * sizeof(CalcT));

                /// Untranspose, for each stride group, its `precision` bit planes into that group's slice of every row of the block
                for (size_t group = 0; group < num_groups; ++group)
                {
                    for (size_t bit = 0; bit < precision; ++bit)
                    {
                        Word bit_mask = static_cast<Word>(Word(1) << (sizeof(Word) * 8 - 1 - bit));

                        for (size_t r = 0; r < rows_in_block; ++r)
                            untranspose_kernel(
                                plane_data[group * precision + bit] + (base_row + r) * bytes_per_group,
                                reinterpret_cast<Word *>(block_row(r) + group * padded_group),
                                padded_group,
                                bit_mask);
                    }
                }
            }
            else
            {
                for (size_t r = 0; r < rows_in_block; ++r)
                    for (size_t group = 0; group < num_groups; ++group)
                        untransposeBitPlanes(
                            plane_data.data() + group * precision,
                            (base_row + r) * bytes_per_group,
                            precision,
                            reinterpret_cast<Word *>(block_row(r) + group * padded_group),
                            padded_group);
            }

            /// Reconstruct each truncated cell by setting the most significant dropped bit (`centre_fill`), rounding to the coarse
            /// cell's centre - but only where that is a bounded, value-space-meaningful approximation. This generic reconstruction
            /// is separate from the conditional-mean prefix centroids used by the explicit quantized path. The centre is applied:
            ///
            ///  - `Int8` element type (the raw sibling of `...TransposedQuantized`): the code is a linear integer, so its centre
            ///    is the bounded midpoint of the code range. It is applied to every word (including exact `0`).
            ///
            ///  - `precision == 1` for a float: only the sign bit is kept (pure sign quantization). The single dropped bit set is
            ///    the top exponent bit, reconstructing a bounded +-2.0, so every value keeps just its sign as +-2.0. This is the
            ///    fix for the degenerate 1-bit reconstruction; it is applied to every word - including exact `0`, whose sign bit
            ///    is `0`, so it takes `+2.0` and stays distinguishable from a genuine positive instead of collapsing every
            ///    positive back to `0` and defeating the sign quantization.
            ///
            ///  - `precision > exponent_bits` for a float: the whole exponent is kept and only mantissa bits are dropped, so the
            ///    centre is the bounded midpoint within the value's own binade. A word whose exponent and kept mantissa bits are
            ///    all zero is the zero cell (a genuine `+0`/`-0` or subnormal), so it is left at exact zero rather than a tiny fake
            ///    magnitude; this keeps a stored `0` at `0` and avoids injecting a spurious direction that would otherwise make
            ///    reduced-precision cosine distance report identical zero vectors as maximally dissimilar. A word is in this zero
            ///    cell exactly when it is still zero *after masking off the sign bit* - so both `+0.0` (an all-zero word) and
            ///    `-0.0` (only the sign bit kept) stay zero; `centre_fill` lies strictly below the kept planes, so any word
            ///    outside the zero cell keeps at least one non-sign bit and is centred. The non-finite cell (all exponent bits
            ///    set) is carved out for the same reason: `+-inf` has a zero kept mantissa, so OR-ing `centre_fill` would flip it
            ///    to a `NaN` and change the IEEE category of a legitimate input; it is left untouched so `+-inf` stays exactly
            ///    infinite. The policy for this inherently ambiguous cell is explicit and lossy: a stored `NaN` keeps its `NaN`
            ///    category only if at least one of its set mantissa bits survives the `precision` truncation (the truncated word
            ///    then still has a non-zero kept mantissa and reads back as a `NaN`); a `NaN` whose payload sits entirely in the
            ///    dropped mantissa bits truncates to the `+-inf` encoding and is indistinguishable from a genuine `+-inf` at this
            ///    precision, so it reconstructs to `+-inf`. We preserve the canonical infinity encoding exactly rather than
            ///    fabricate a `NaN` here, because doing so would corrupt a genuinely stored `+-inf`; either way the value stays
            ///    non-finite.
            ///
            /// For a float at `2 <= precision <= exponent_bits` the most significant dropped bit is an *exponent* bit, so setting
            /// it is a multiplicative jump across many binades - not a usable approximation in value space, and (once squared in
            /// the kernel) architecture-sensitive. There the bounded lower edge of the coarse exponent cell is kept instead (no
            /// centre), as before this reconstruction change: a smaller `precision` then trades accuracy for speed without blowing
            /// magnitudes up by orders of magnitude, as the function contract requires.
            constexpr bool is_int8 = std::is_same_v<CalcT, Int8>;
            /// BFloat16 and Float32 both carry an 8-bit exponent; Float64 carries 11. Unused for Int8.
            constexpr size_t exponent_bits = std::is_same_v<CalcT, Float64> ? 11 : 8;

            const bool apply_centre = is_int8 || precision == 1 || precision > exponent_bits;
            const bool collapse_zero_cell = !is_int8 && precision > exponent_bits;

            if (centre_fill && apply_centre)
            {
                Word * words = reinterpret_cast<Word *>(block.data());
                /// Centre only the `used_dims` real lanes of each row. A non-strided `QBit` whose `dimension` is not a multiple
                /// of 8 leaves a padded tail (`[used_dims, padded_array_size)`) in every row; it is zero and the
                /// distance kernel is asked for exactly `used_dims` elements, so leaving the tail zero (instead of OR-ing
                /// `centre_fill` into it) keeps the padding unable to contribute to any distance, independent of how a given
                /// kernel handles trailing lanes.
                if constexpr (is_int8)
                {
                    /// Int8 has no exponent; every truncated code is centred unconditionally. The explicit quantized path
                    /// instead uses its Gaussian prefix-centroid LUT.
                    for (size_t r = 0; r < rows_in_block; ++r)
                    {
                        Word * row = words + r * padded_array_size;
                        for (size_t d = 0; d < used_dims; ++d)
                            row[d] |= centre_fill;
                    }
                }
                else if (collapse_zero_cell)
                {
                    /// Two IEEE categories are carved out of the midpoint rule (the quantized LUT likewise only reconstructs
                    /// finite cells), both detected after masking off the sign bit:
                    ///  - the zero cell: `+0.0` (an all-zero word) and `-0.0` (only the sign bit kept) must stay zero rather than
                    ///    gain a spurious tiny magnitude from `centre_fill`, which would otherwise turn a stored `-0.0` into a
                    ///    non-zero negative subnormal;
                    ///  - the non-finite cell (all exponent bits set): `+-inf` has a zero kept mantissa, so OR-ing `centre_fill`
                    ///    would flip it to a `NaN` and change the IEEE category of a legitimate input. Leaving it untouched keeps
                    ///    `+-inf` exactly infinite, and keeps a `NaN` a `NaN` whenever a set mantissa bit survives the truncation;
                    ///    a `NaN` whose payload lies entirely in the dropped bits truncates to the `+-inf` encoding and therefore
                    ///    reconstructs to `+-inf` (see the reconstruction-policy comment above - this cell is inherently ambiguous
                    ///    at reduced precision, and preserving the canonical infinity avoids corrupting a genuine `+-inf`).
                    /// Only the finite, non-zero words in between are centred. `exponent_bits` is only meaningful for a float, so
                    /// this branch (and its `exponent_mask`) is guarded from the `Int8` instantiation by `is_int8` above.
                    constexpr Word non_sign_mask = static_cast<Word>(~(Word(1) << (sizeof(Word) * 8 - 1)));
                    constexpr Word exponent_mask
                        = static_cast<Word>(((Word(1) << exponent_bits) - 1) << (sizeof(Word) * 8 - 1 - exponent_bits));
                    for (size_t r = 0; r < rows_in_block; ++r)
                    {
                        Word * row = words + r * padded_array_size;
                        for (size_t d = 0; d < used_dims; ++d)
                        {
                            const Word magnitude = row[d] & non_sign_mask;
                            if (magnitude != 0 && (magnitude & exponent_mask) != exponent_mask)
                                row[d] |= centre_fill;
                        }
                    }
                }
                else
                {
                    for (size_t r = 0; r < rows_in_block; ++r)
                    {
                        Word * row = words + r * padded_array_size;
                        for (size_t d = 0; d < used_dims; ++d)
                            row[d] |= centre_fill;
                    }
                }
            }

            /// Calculate distance
            for (size_t r = 0; r < rows_in_block; ++r)
            {
                /// The branching in `else` is fine performance-wise since multiple reference vectors per QBit is rare
                const CalcT * ref_data = [&]()
                {
                    if constexpr (ref_is_const)
                        return data_ptr->data();
                    else
                        return data_ptr->data() + (base_row + r == 0 ? 0 : ref_offsets[static_cast<ssize_t>(base_row + r) - 1]);
                }();

                auto * dst = block_row(r);
                Float64 * res = &result_data[base_row + r];

#if USE_SIMSIMD
                /// Branch is scary, but clang hoists it out of the loop.
                if (simd_kernel)
                    callSimdKernel(simd_kernel, dst, ref_data, used_dims, res);
                else
#endif
                    Kernel::distance(dst, ref_data, used_dims, res);
            }
        }

        return col_res;
    }

    /// Quantized variant: the QBit holds Int8 Lloyd-Max codes and the reference vector is either the full-precision Float32 query or
    /// a quantized Array(Int8) query.
    /// `planes` holds `num_groups * precision` FixedString bit-plane columns in group-major order (plane[g * precision + b]).
    /// Each stride group is untransposed into a contiguous slice of a `used_dims`-element buffer of raw code bytes, which is then
    /// dequantized to Float32 prefix centroids before the Float32 distance kernel runs. For `p < 8`, each centroid is the
    /// Gaussian conditional mean over the union of fine Lloyd-Max cells represented by the retained prefix; at `p = 8` the
    /// existing `dequantizeInt8ToBFloat16` reconstruction is preserved exactly.
    /// An Array(Int8) reference is a complete (not partially read) quantized query, so it is dequantized at full precision (row 8 of
    /// the LUT, i.e. `dequantizeInt8ToBFloat16`) before the kernel runs; a Float32 reference is used verbatim.
    template <bool ref_is_const>
    [[nodiscard]] ColumnPtr executeQuantizedDistanceCalculation(
        const ColumnArray & col_y,
        const ColumnsWithTypeAndName & planes,
        const size_t precision,
        const size_t stride,
        const size_t used_dims,
        size_t input_rows_count) const
    {
        const size_t num_groups = used_dims / stride;
        const size_t bytes_per_group = DataTypeQBit::bitsToBytes(stride);
        /// Number of code bytes one group untransposes into. When strided, stride % 8 == 0, so this equals `stride` and groups pack
        /// contiguously into a `used_dims`-element buffer. For the non-strided single group it may be padded above `used_dims`.
        const size_t padded_group = bytes_per_group * 8;
        const size_t padded_array_size = num_groups * padded_group;

        /// The reference (query) vector is either the full-precision Float32 query (an Array(Float32), used verbatim) or a quantized
        /// Array(Int8) query, whose codes are dequantized at full precision (row 8 of the LUT, i.e. `dequantizeInt8ToBFloat16`) into a
        /// Float32 buffer once, up front. `parseInternalArguments` guarantees the reference element type is exactly Float32 or Int8.
        const IColumn & ref_data_column = col_y.getData();
        PaddedPODArray<Float32> ref_dequantized;
        std::optional<PaddedSpan<const Float32>> ref_data_ptr;
        if (const auto * ref_f32 = checkAndGetColumn<ColumnVector<Float32>>(&ref_data_column))
        {
            ref_data_ptr = ref_f32->getData();
        }
        else
        {
            const auto & ref_codes = assert_cast<const ColumnVector<Int8> &>(ref_data_column).getData();
            const std::array<Float32, 256> & dequant_ref = LloydMax::transposedDequantLUT()[8];
            ref_dequantized.resize(ref_codes.size());
            for (size_t i = 0; i < ref_codes.size(); ++i)
                ref_dequantized[i] = dequant_ref[static_cast<uint8_t>(ref_codes[i])];
            ref_data_ptr = ref_dequantized;
        }
        const auto & ref_array_data = *ref_data_ptr;
        [[maybe_unused]] const auto & ref_offsets = col_y.getOffsets();

        auto col_res = ColumnVector<Float64>::create(input_rows_count);
        auto & result_data = col_res->getData();

        /// Reconstruction table for this precision: maps a raw code byte to its Float32 prefix centroid (or the exact
        /// BFloat16 Lloyd-Max reconstruction at precision 8).
        const std::array<Float32, 256> & dequant = LloydMax::transposedDequantLUT()[precision];
        std::array<DequantizedPair, 256> dequant_pairs{};
        if (precision <= 4)
            buildDequantizedPairs(dequant, dequant_pairs);
        const DequantizedPair * dequant_pairs_ptr = precision <= 4 ? dequant_pairs.data() : nullptr;

        /// We process 32 rows per iteration, mirroring executeDistanceCalculation.
        constexpr size_t block_size = 32;
        /// Reconstructed raw code bytes for the block; the Int8 QBit untransposes into 8-bit words.
        VectorWithMemoryTracking<uint8_t> codes(block_size * padded_array_size);
        /// The dequantized Float32 vectors for the block.
        VectorWithMemoryTracking<Float32> block(block_size * padded_array_size);
        auto codes_row = [&](size_t r) -> uint8_t * { return codes.data() + r * padded_array_size; };
        auto block_row = [&](size_t r) -> Float32 * { return block.data() + r * padded_array_size; };

#if USE_SIMSIMD
        SimdKernel<Float32> simd_kernel = resolveSimdKernel<Float32>();
#endif

        VectorWithMemoryTracking<const UInt8 *> plane_data(num_groups * precision);
        for (size_t i = 0; i < plane_data.size(); ++i)
            plane_data[i] = reinterpret_cast<const UInt8 *>(assert_cast<const ColumnFixedString &>(*planes[i].column).getChars().data());

#if USE_X86_64_MULTITARGET_CODE
        const auto untranspose_kernel = SerializationQBit::resolveUntransposeBitPlane<uint8_t>();
#else
        constexpr auto untranspose_kernel = TargetSpecific::Default::untransposeBitPlaneImpl<uint8_t>;
#endif
        const bool untranspose_one_plane_at_a_time = !untransposeAllPlanesIsFaster<uint8_t>(precision, bytes_per_group);

        for (size_t base_row = 0; base_row < input_rows_count; base_row += block_size)
        {
            const size_t rows_in_block = std::min(block_size, input_rows_count - base_row);

            /// Untranspose, for each stride group, its `precision` bit planes (MSB first) into that group's code-byte slice.
            if (untranspose_one_plane_at_a_time)
            {
                memset(codes.data(), 0, rows_in_block * padded_array_size * sizeof(uint8_t));

                for (size_t group = 0; group < num_groups; ++group)
                {
                    for (size_t bit = 0; bit < precision; ++bit)
                    {
                        const uint8_t bit_mask = static_cast<uint8_t>(1u << (8 - 1 - bit));

                        for (size_t r = 0; r < rows_in_block; ++r)
                            untranspose_kernel(
                                plane_data[group * precision + bit] + (base_row + r) * bytes_per_group,
                                codes_row(r) + group * padded_group,
                                padded_group,
                                bit_mask);
                    }
                }
            }
            else
            {
                for (size_t r = 0; r < rows_in_block; ++r)
                    for (size_t group = 0; group < num_groups; ++group)
                        untransposeBitPlanes(
                            plane_data.data() + group * precision,
                            (base_row + r) * bytes_per_group,
                            precision,
                            codes_row(r) + group * padded_group,
                            padded_group);
            }

            /// Dequantize the reconstructed codes to precision-specific Float32 prefix centroids. Only the first `used_dims`
            /// entries are meaningful:
            /// strided groups pack contiguously, and for the single non-strided group the trailing entries are padding.
            for (size_t r = 0; r < rows_in_block; ++r)
                dequantizeCodes(codes_row(r), used_dims, dequant, dequant_pairs_ptr, block_row(r));

            /// Calculate distance
            for (size_t r = 0; r < rows_in_block; ++r)
            {
                /// The branching in `else` is fine performance-wise since multiple reference vectors per QBit is rare
                const Float32 * ref_data = [&]()
                {
                    if constexpr (ref_is_const)
                        return ref_array_data.data();
                    else
                        return ref_array_data.data() + (base_row + r == 0 ? 0 : ref_offsets[static_cast<ssize_t>(base_row + r) - 1]);
                }();

                Float32 * dst = block_row(r);
                Float64 * res = &result_data[base_row + r];

#if USE_SIMSIMD
                /// Branch is scary, but clang hoists it out of the loop.
                if (simd_kernel)
                    callSimdKernel(simd_kernel, dst, ref_data, used_dims, res);
                else
#endif
                    Kernel::distance(dst, ref_data, used_dims, res);
            }
        }

        return col_res;
    }
};

/// Used by TupleOrArrayFunction
FunctionPtr createFunctionArrayL2DistanceTransposed(ContextPtr context_);
FunctionPtr createFunctionArrayCosineDistanceTransposed(ContextPtr context_);
FunctionPtr createFunctionArrayDotProductTransposed(ContextPtr context_);
FunctionPtr createFunctionArrayL2DistanceTransposedQuantized(ContextPtr context_);
FunctionPtr createFunctionArrayCosineDistanceTransposedQuantized(ContextPtr context_);
FunctionPtr createFunctionArrayDotProductTransposedQuantized(ContextPtr context_);

FunctionPtr createFunctionArrayL2DistanceTransposed(ContextPtr context_)
{
    return FunctionArrayDistance<L2DistanceTransposed>::create(context_);
}

FunctionPtr createFunctionArrayCosineDistanceTransposed(ContextPtr context_)
{
    return FunctionArrayDistance<CosineDistanceTransposed>::create(context_);
}

FunctionPtr createFunctionArrayDotProductTransposed(ContextPtr context_)
{
    return FunctionArrayDistance<DotProductTransposed>::create(context_);
}

FunctionPtr createFunctionArrayL2DistanceTransposedQuantized(ContextPtr context_)
{
    return FunctionArrayDistance<L2DistanceTransposed, true>::create(context_);
}

FunctionPtr createFunctionArrayCosineDistanceTransposedQuantized(ContextPtr context_)
{
    return FunctionArrayDistance<CosineDistanceTransposed, true>::create(context_);
}

FunctionPtr createFunctionArrayDotProductTransposedQuantized(ContextPtr context_)
{
    return FunctionArrayDistance<DotProductTransposed, true>::create(context_);
}
}
