#pragma once

#include <Core/TypeId.h>
#include <DataTypes/IDataType.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBuffer.h>
#include <Common/JSONBuilder.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <base/EnumReflection.h>
#include <base/demangle.h>

#include <bit>

/// Include this last — see the reason inside
#include <AggregateFunctions/AggregateFunctionGroupBitmapData.h>
#include <roaring/containers/containers.h>
#include <Common/PaddedSpan.h>

namespace DB
{

namespace ErrorCodes
{
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
extern const int LOGICAL_ERROR;
extern const int BAD_ARGUMENTS;
extern const int INCORRECT_DATA;
}

namespace BSINumericIndexedVectorDetail
{

/// output[i] = buffer[positions[i]], which is a fixed-point number, as a number of the type `ValueType`, divided by `divisor`.
/// The cast to `ValueType` is what makes a value of a narrow integer type wrap around, and what makes `Float32` lose precision.
template <typename ValueType>
void scaledValuesToFloat64(const UInt64 * buffer, const UInt32 * positions, size_t size, Float64 divisor, Float64 * output)
{
    for (size_t i = 0; i < size; ++i)
        output[i] = static_cast<Float64>(static_cast<ValueType>(static_cast<Int64>(buffer[positions[i]]))) / divisor;
}

/// The same for the type of the values that is known at run time.
inline void scaledValuesToFloat64(
    TypeIndex value_type_id, const UInt64 * buffer, const UInt32 * positions, size_t size, Float64 divisor, Float64 * output)
{
    switch (value_type_id)
    {
#define DISPATCH(TYPE) \
        case TypeIndex::TYPE: \
            scaledValuesToFloat64<TYPE>(buffer, positions, size, divisor, output); \
            return;
        FOR_BASIC_NUMERIC_TYPES(DISPATCH)
#undef DISPATCH
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of the values of NumericIndexedVector: {}", value_type_id);
    }
}

}

/** The following example demonstrates the Bit-Sliced Index (BSI) storage mechanism.
 * This is implementation of https://dl.acm.org/doi/10.14778/3685800.3685823.
 * Less dense explanation is here: https://github.com/ClickHouse/ClickHouse/issues/70582.
 * Original Vector:
 *  Suppose we have a sparse vector with:
 *  - Length: 4294967295 (UINT32_MAX).
 *  - Value range: [0, 15] with 3 non-zero elements and 2 zero element. other elements do not exists.
 *  - Non-zero indexes: 1000, 2000, 3000.
 *  - zero indexes: 1, 2.
 *           index           value
 *               0               -
 *               1               0
 *               2               0
 *             ...             ...
 *            1000            5.25
 *             ...             ...
 *            2000             8.5
 *             ...             ...
 *            3000           7.625
 *             ...             ...
 *           10000               -
 *             ...             ...
 *      4294967295               -
 * Binary Conversion
 *  (Because value range in [0, 15], 4 bits for integer is enough),
 *  (For the decimal part, a fixed number of bits is used to represent it, we use 3 in this example),
 *      index      value      binary(value)
 *       1000       5.25           0101.010 (5.25 = 5 + 0.25)
 *       2000        8.5           1000.100 (8.5 = 8 + 0.5)
 *       3000      7.625           0111.101 (7.625 = 7 + 0.625)
 * From right to left(LSB -> MSB), each bit using RoargingBitmap to stores indexes which value is 1
 *      Bit position            Roaring Bitmap                  Converge
 *        bm0 (bit0)       bitmapBuild([3000])        Fractional 1st bit
 *        bm1 (bit1)       bitmapBuild([1000])        Fractional 2nd bit
 *        bm2 (bit2) bitmapBuild([2000, 3000])        Fractional 3rd bit
 *        bm3 (bit3) bitmapBuild([1000, 3000])           Integer 1st bit
 *        bm4 (bit4)       bitmapBuild([3000])           Integer 2nd bit
 *        bm5 (bit5) bitmapBuild([1000, 3000])           Integer 3rd bit
 *        bm6 (bit6)       bitmapBuild([2000])           Integer 4th bit
 * Data array organization
 *      zero_indexes = bitmapBuild([1, 2])
 *      data_array = [bm0, bm1, bm2, bm3, bm4, bm5, bm6]
 *                    \___________/  \________________/
 *             fraction_bit_num = 3  interger_bit_num = 4
 * In subsequent comments, we denote the original vector v stored in a NumericIndexedVector object obj as
 *      v = original_vector(obj).
 *
 * `BSINumericIndexedVectorBase` is everything that does not depend on the type of the values: the storage and
 * the operations on the bit slices. The values are fixed-point numbers of up to 64 bits there, and the type of
 * the values is known at run time (`value_type_id`), for the few places that need it: the default numbers of bits,
 * the signedness, and the conversion of the values in `valueToColumn`. So this code is compiled for every type of
 * the index, and not for every pair of the types of the index and of the value.
 * `BSINumericIndexedVector` adds the methods that take or return a value.
 */
template <typename IT>
class BSINumericIndexedVectorBase
{
public:
    using IndexType = IT;

    static_assert(sizeof(IndexType) <= 4, "IndexType must be at most 32 bits in BSI format");

    static constexpr auto type = "BSI";

    /** For Float ValueType:
     * - Use 40-bit fixed-point representation for integer part.
     *   Which means supported value range is [-2^39, 2^39 - 1] in the signed scenario.
     * - Use 24-bit represent decimal part, provides about 10^-7~10^-8(2^-24) resolution.
     */
    static constexpr UInt32 DEFAULT_INTEGER_BIT_NUM = 40;
    static constexpr UInt32 DEFAULT_FRACTION_BIT_NUM = 24;

    static constexpr UInt32 MAX_INTEGER_BIT_NUM = 64;
    static constexpr UInt32 MAX_FRACTION_BIT_NUM = 24;

    /// Another constraint: integer_bit_num + fraction_bit_num <= MAX_TOTAL_BIT_NUM.
    static constexpr UInt32 MAX_TOTAL_BIT_NUM = 64;

    static constexpr size_t max_size = 10_GiB;

    static constexpr UInt32 multiply_op_code = 2;
    static constexpr UInt32 divide_op_code = 3;

protected:
    UInt32 integer_bit_num;
    UInt32 fraction_bit_num;

    /// The type of the values. The vectors that take part in one operation have the same type of the values.
    TypeIndex value_type_id;

    using Roaring = RoaringBitmapWithSmallSet<IT, 32>;

    /** We distinguish between the cases where index's value does not exist and index's value is 0.
     * zero_indexes is used to store all indexes whose value equal 0.
     * data_array stores all indexes and values whose value is not 0 using roaringBitmap and Bit-Sliced Index.
     */
    std::shared_ptr<Roaring> zero_indexes = std::make_shared<Roaring>();
    VectorWithMemoryTracking<std::shared_ptr<Roaring>> data_array;

    explicit BSINumericIndexedVectorBase(TypeIndex value_type_id_)
        : value_type_id(value_type_id_)
    {
        integer_bit_num = defaultIntegerBitNum(value_type_id);
        WhichDataType second_which(value_type_id);
        fraction_bit_num = (second_which.isUInt() or second_which.isInt()) ? 0 : DEFAULT_FRACTION_BIT_NUM;
        initialize(integer_bit_num, fraction_bit_num);
    }

public:
    /// The integer bits of a vector of the type that is not declared with other parameters.
    static UInt32 defaultIntegerBitNum(TypeIndex value_type_id)
    {
        WhichDataType which(value_type_id);
        if (!which.isUInt() && !which.isInt())
            return DEFAULT_INTEGER_BIT_NUM;
        switch (which.idx)
        {
            case TypeIndex::UInt8:
                return 8;
            case TypeIndex::UInt16:
                return 16;
            case TypeIndex::UInt32:
                return 32;
            case TypeIndex::UInt64:
                return 64;
            case TypeIndex::Int8:
                return 8;
            case TypeIndex::Int16:
                return 16;
            case TypeIndex::Int32:
                return 32;
            case TypeIndex::Int64:
                return 64;
            default:
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Unsupported ValueType: {}", value_type_id);
        }
    }

    /// The most integer bits that the result of an operation gets: the width of an integer type (or the declared width,
    /// if it is wider), and the rest of the 64-bit fixed-point form for a floating-point type.
    static UInt32 capacityIntegerBitNum(TypeIndex value_type_id, UInt32 integer_bit_num_, UInt32 fraction_bit_num_)
    {
        WhichDataType which(value_type_id);
        if (which.isUInt() || which.isInt())
            return std::max(integer_bit_num_, defaultIntegerBitNum(value_type_id));
        return MAX_TOTAL_BIT_NUM - fraction_bit_num_;
    }

    [[nodiscard]] UInt32 capacityIntegerBitNum() const { return capacityIntegerBitNum(value_type_id, integer_bit_num, fraction_bit_num); }

    /// The number of bits of the two's complement (signed) or binary (unsigned) form of `value`.
    static UInt32 significantBitNum(Int64 value, bool is_signed)
    {
        if (is_signed)
            return 65 - static_cast<UInt32>(std::countl_zero(static_cast<UInt64>(value ^ (value >> 63))));
        return 64 - static_cast<UInt32>(std::countl_zero(static_cast<UInt64>(value)));
    }

    /// `shortDebugString` of `BSINumericIndexedVector`, which knows the name of the type of the values.
    [[nodiscard]] std::string shortDebugStringImpl(const std::string & value_type_name) const
    {
        JSONBuilder::JSONMap debug_info_map;

        /// Basic information.
        debug_info_map.add("vector_type", type);
        debug_info_map.add("index_type", demangle(typeid(IndexType).name()));
        debug_info_map.add("value_type", value_type_name);
        debug_info_map.add("integer_bit_num", integer_bit_num);
        debug_info_map.add("fraction_bit_num", fraction_bit_num);
        /// Zero indexes information.
        auto zero_indexes_info_map = std::make_unique<JSONBuilder::JSONMap>();
        zero_indexes_info_map->add("cardinality", zero_indexes->size());

        debug_info_map.add("zero_indexes_info", std::move(zero_indexes_info_map));

        /// Non-zero indexes information.
        auto non_zero_indexes_info_map = std::make_unique<JSONBuilder::JSONMap>();
        non_zero_indexes_info_map->add("total_cardinality", getAllIndex()->size());
        non_zero_indexes_info_map->add("all_value_sum", getAllValueSum());
        non_zero_indexes_info_map->add("number_of_bitmaps", data_array.size());

        auto data_array_info_map = std::make_unique<JSONBuilder::JSONMap>();
        auto bitmap_cardinality_map = std::make_unique<JSONBuilder::JSONMap>();
        for (size_t i = 0; i < data_array.size(); ++i)
        {
            bitmap_cardinality_map->add(fmt::format("{}", i), getDataArrayAt(i)->size());
        }
        data_array_info_map->add("cardinality", std::move(bitmap_cardinality_map));

        non_zero_indexes_info_map->add("bitmap_info", std::move(data_array_info_map));

        debug_info_map.add("non_zero_indexes_info", std::move(non_zero_indexes_info_map));

        WriteBufferFromOwnString buf;

        JSONBuilder::FormatSettings settings = {{}, 2, true, true};
        JSONBuilder::FormatContext context = {buf, 0};
        debug_info_map.format(settings, context);
        return buf.str();
    }

    static void checkIntergerFractionBitNum(UInt32 integer_bit_num, UInt32 fraction_bit_num)
    {
        if (integer_bit_num > MAX_INTEGER_BIT_NUM || fraction_bit_num > MAX_FRACTION_BIT_NUM)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "integer_bit_num({}) and fraction_bit_num({}) must <= {} and {} respectively",
                integer_bit_num,
                fraction_bit_num,
                MAX_INTEGER_BIT_NUM,
                MAX_FRACTION_BIT_NUM);
        if (integer_bit_num + fraction_bit_num > MAX_TOTAL_BIT_NUM)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "integer_bit_num({}) + fraction_bit_num({}) must <= {}",
                integer_bit_num,
                fraction_bit_num,
                MAX_TOTAL_BIT_NUM);
    }

    [[nodiscard]] bool isEmpty() const
    {
        if (zero_indexes->size() > 0)
            return false;
        UInt32 total_bit_num = getTotalBitNum();
        for (size_t i = 0; i < total_bit_num; ++i)
        {
            if (getDataArrayAt(i)->size() > 0)
                return false;
        }
        return true;
    }

    [[nodiscard]] bool isValueTypeSigned() const
    {
        WhichDataType second_which(value_type_id);
        if (second_which.isInt() || second_which.isFloat())
            return true;
        return false;
    }
    void initialize(UInt32 new_integer_bit_num, UInt32 new_fraction_bit_num)
    {
        checkIntergerFractionBitNum(new_integer_bit_num, new_fraction_bit_num);
        integer_bit_num = new_integer_bit_num;
        fraction_bit_num = new_fraction_bit_num;

        zero_indexes = std::make_shared<Roaring>();

        data_array.clear();
        const UInt32 total_bit_num = getTotalBitNum();
        for (size_t i = 0; i < total_bit_num; ++i)
        {
            data_array.push_back(std::make_shared<Roaring>());
        }
    }

    /// The two outcomes of `initializeFromVectorAndValue` of `BSINumericIndexedVector`: the vector, which is initialized
    /// and empty, gets all indexes of `rhs`, with a value of zero or with a value that is not zero.
    /// `scaled_value` is the value in the fixed-point representation of this vector.
    void setZeroForAllIndexesOf(const BSINumericIndexedVectorBase & rhs)
    {
        zero_indexes->rb_or(*rhs.getAllIndex());
    }

    void setScaledValueForAllIndexesOf(const BSINumericIndexedVectorBase & rhs, Int64 scaled_value)
    {
        auto all_index = rhs.getAllIndex();
        const UInt32 total_bit_num = getTotalBitNum();
        for (size_t i = 0; i < total_bit_num; ++i)
        {
            if (scaled_value & (1ULL << i))
            {
                getDataArrayAt(i)->rb_or(*all_index);
            }
        }
    }

    [[nodiscard]] std::shared_ptr<Roaring> getAllNonZeroIndex() const
    {
        auto bm = std::make_shared<Roaring>();
        const UInt32 total_bit_num = getTotalBitNum();
        for (size_t i = 0; i < total_bit_num; ++i)
        {
            bm->rb_or(*getDataArrayAt(i));
        }
        return bm;
    }

    [[nodiscard]] std::shared_ptr<Roaring> getAllIndex() const
    {
        auto bm = getAllNonZeroIndex();
        bm->rb_or(*zero_indexes);
        return bm;
    }

    /// Whether any bit slice holds the index, that is, whether its value is not zero. `lookup` is the
    /// index mapped through `make_unsigned`, the domain in which `rb_contains` compares it.
    [[nodiscard]] bool hasNonZeroValue(UInt64 lookup) const
    {
        const UInt32 total_bit_num = getTotalBitNum();
        for (size_t i = 0; i < total_bit_num; ++i)
            if (getDataArrayAt(i)->rb_contains(lookup))
                return true;
        return false;
    }

    void deepCopyFrom(const BSINumericIndexedVectorBase & rhs)
    {
        integer_bit_num = rhs.integer_bit_num;
        fraction_bit_num = rhs.fraction_bit_num;
        zero_indexes = std::make_shared<Roaring>();
        zero_indexes->rb_or(*rhs.zero_indexes);
        const UInt32 total_bit_num = rhs.getTotalBitNum();
        data_array.clear();
        for (size_t i = 0; i < total_bit_num; ++i)
        {
            data_array.push_back(std::make_shared<Roaring>());
            getDataArrayAt(i)->rb_or(*rhs.getDataArrayAt(i));
        }
    }

    void shallowCopyFrom(const BSINumericIndexedVectorBase & rhs)
    {
        integer_bit_num = rhs.integer_bit_num;
        fraction_bit_num = rhs.fraction_bit_num;
        zero_indexes = rhs.zero_indexes;
        data_array.clear();
        data_array = rhs.data_array;
    }

    [[nodiscard]] inline UInt32 getTotalBitNum() const
    {
        checkIntergerFractionBitNum(integer_bit_num, fraction_bit_num);
        return integer_bit_num + fraction_bit_num;
    }

    void changeSchema(UInt32 new_integer_bit_num, UInt32 new_fraction_bit_num)
    {
        if (new_integer_bit_num == integer_bit_num && new_fraction_bit_num == fraction_bit_num)
            return;
        const UInt32 total_bit_num = getTotalBitNum();
        const UInt32 new_total_bit_num = new_integer_bit_num + new_fraction_bit_num;

        auto tmp_data_array = data_array;

        data_array.clear();
        for (size_t i = 0; i < new_total_bit_num; ++i)
        {
            data_array.push_back(std::make_shared<Roaring>());
        }

        Int32 new_fraction_idx = static_cast<Int32>(new_fraction_bit_num) - 1;
        Int32 old_fraction_idx = static_cast<Int32>(fraction_bit_num) - 1;
        while (new_fraction_idx >= 0)
        {
            if (old_fraction_idx >= 0)
            {
                data_array[new_fraction_idx] = tmp_data_array[old_fraction_idx];
                --old_fraction_idx;
            }
            --new_fraction_idx;
        }

        UInt32 new_integer_idx = new_fraction_bit_num;
        UInt32 old_integer_idx = fraction_bit_num;
        while (new_integer_idx < new_total_bit_num)
        {
            if (old_integer_idx < total_bit_num)
            {
                data_array[new_integer_idx] = tmp_data_array[old_integer_idx];
                ++old_integer_idx;
            }
            else if (isValueTypeSigned() and total_bit_num > 0)
            {
                data_array[new_integer_idx]->rb_or(*tmp_data_array[total_bit_num - 1]);
            }
            ++new_integer_idx;
        }
        integer_bit_num = new_integer_bit_num;
        fraction_bit_num = new_fraction_bit_num;
    }

    static UInt32 promoteBitPrecisionInplace(BSINumericIndexedVectorBase & lhs, BSINumericIndexedVectorBase & rhs)
    {
        if (lhs.integer_bit_num == rhs.integer_bit_num && lhs.fraction_bit_num == rhs.fraction_bit_num)
        {
            return lhs.integer_bit_num + lhs.fraction_bit_num;
        }
        if (lhs.integer_bit_num <= rhs.integer_bit_num && lhs.fraction_bit_num <= rhs.fraction_bit_num)
        {
            lhs.changeSchema(rhs.integer_bit_num, rhs.fraction_bit_num);
            return rhs.integer_bit_num + rhs.fraction_bit_num;
        }
        if (lhs.integer_bit_num >= rhs.integer_bit_num && lhs.fraction_bit_num >= rhs.fraction_bit_num)
        {
            rhs.changeSchema(lhs.integer_bit_num, lhs.fraction_bit_num);
            return lhs.integer_bit_num + lhs.fraction_bit_num;
        }

        UInt32 max_integer_bit_num = std::max(lhs.integer_bit_num, rhs.integer_bit_num);
        UInt32 max_fraction_bit_num = std::max(lhs.fraction_bit_num, rhs.fraction_bit_num);

        /// Integer bits that no value uses do not count against the limit of 64 bits.
        if (max_integer_bit_num + max_fraction_bit_num > MAX_TOTAL_BIT_NUM)
        {
            lhs.trimIntegerBits(0);
            rhs.trimIntegerBits(0);
            max_integer_bit_num = std::max(lhs.integer_bit_num, rhs.integer_bit_num);
        }

        checkIntergerFractionBitNum(max_integer_bit_num, max_fraction_bit_num);

        lhs.changeSchema(max_integer_bit_num, max_fraction_bit_num);
        rhs.changeSchema(max_integer_bit_num, max_fraction_bit_num);
        return max_integer_bit_num + max_fraction_bit_num;
    }

    /// Whether the top one of the first `bits` integer bit slices can be dropped without changing a value: it only
    /// repeats the bit below (signed), or it is empty (unsigned, or the only slice).
    [[nodiscard]] bool isRedundantIntegerSlice(UInt32 bits) const
    {
        const UInt32 top = fraction_bit_num + bits - 1;
        const auto & bm = getDataArrayAt(top);
        if (!isValueTypeSigned() || top == 0)
            return bm->size() == 0;
        return bm->rb_xor_cardinality(*getDataArrayAt(top - 1)) == 0;
    }

    [[nodiscard]] UInt32 usedIntegerBitNum() const
    {
        UInt32 bits = integer_bit_num;
        while (bits > 0 && isRedundantIntegerSlice(bits))
            --bits;
        return bits;
    }

    /// Drops the integer bits that no value needs, keeping at least `min_integer_bit_num` of them.
    void trimIntegerBits(UInt32 min_integer_bit_num)
    {
        while (integer_bit_num > min_integer_bit_num && isRedundantIntegerSlice(integer_bit_num))
        {
            data_array.pop_back();
            --integer_bit_num;
        }
    }

    /// The throw path is kept out of line: `getDataArrayAt` is inlined into thousands of call
    /// sites across all template instantiations, and inlining the exception construction into
    /// each of them bloats the object file and slows down compilation.
    [[noreturn]] NO_INLINE void throwDataArrayIndexOutOfBounds(size_t index) const
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Array index out of bounds. index: {}; integer_bit_num: {}; fraction_bit_num: {}; data_array_size: {}",
            index,
            integer_bit_num,
            fraction_bit_num,
            data_array.size());
    }
    std::shared_ptr<Roaring> & getDataArrayAt(size_t index)
    {
        if (index >= data_array.size())
            throwDataArrayIndexOutOfBounds(index);
        return data_array[index];
    }
    [[nodiscard]] const std::shared_ptr<Roaring> & getDataArrayAt(size_t index) const
    {
        if (index >= data_array.size())
            throwDataArrayIndexOutOfBounds(index);
        return data_array[index];
    }

    /** Performs pointwise addition between two origin vectors directly on the BSI bitmap data_array.
     * The result is stored in the current object. (original_vector(this) += original_vector(rhs))
     * Reference full adder implementation: https://en.wikipedia.org/wiki/Adder_(electronics)#Full_adder
     * - An index that exists in only one operand will be considered to have a value of 0 in the other operand.
     */
    void pointwiseAddInplace(const BSINumericIndexedVectorBase & rhs)
    {
        /// Self-addition requires a deep copy because the full adder logic below
        /// performs in-place XOR on shared bitmaps (`sum->rb_xor(*addend)` where
        /// `sum` and `addend` alias the same Roaring bitmap via `shallowCopyFrom`),
        /// which triggers an assertion in CRoaring (`assert(x1 != x2)`) and would
        /// produce incorrect results (A XOR A = 0) in release builds.
        if (this == &rhs)
        {
            BSINumericIndexedVectorBase copy(value_type_id);
            copy.deepCopyFrom(rhs);
            pointwiseAddInplace(copy);
            return;
        }

        if (isEmpty())
        {
            deepCopyFrom(rhs);
            return;
        }

        if (rhs.isEmpty())
        {
            return;
        }

        auto total_indexes = getAllIndex();
        total_indexes->rb_or(*rhs.getAllIndex());

        BSINumericIndexedVectorBase rhs_ref(rhs.value_type_id);
        rhs_ref.shallowCopyFrom(rhs);
        promoteBitPrecisionInplace(*this, rhs_ref);

        /// One more integer bit holds any sum of two vectors; it is dropped when no sum needs it.
        const UInt32 promoted_integer_bit_num = integer_bit_num;
        const bool extended = integer_bit_num < capacityIntegerBitNum();
        if (extended)
        {
            changeSchema(integer_bit_num + 1, fraction_bit_num);
            rhs_ref.changeSchema(rhs_ref.integer_bit_num + 1, rhs_ref.fraction_bit_num);
        }
        const UInt32 total_bit_num = getTotalBitNum();

        Roaring cin;
        for (size_t i = 0; i < total_bit_num; ++i)
        {
            auto & augend = getDataArrayAt(i);
            const auto & addend = rhs_ref.getDataArrayAt(i);

            Roaring x_xor_y;
            x_xor_y.rb_or(*augend);
            x_xor_y.rb_xor(*addend);

            Roaring x_and_y;
            x_and_y.rb_or(*augend);
            x_and_y.rb_and(*addend);

            auto & sum = augend;

            sum->rb_xor(*addend);
            sum->rb_xor(cin);

            cin.rb_and(x_xor_y);
            cin.rb_or(x_and_y);
        }

        if (extended)
            trimIntegerBits(promoted_integer_bit_num);

        /// For any of the total_indexes, if it is not in the non-zero index of the result, the result is 0.
        total_indexes->rb_andnot(*getAllNonZeroIndex());
        zero_indexes = total_indexes;
    }

    static void pointwiseAdd(const BSINumericIndexedVectorBase & lhs, const BSINumericIndexedVectorBase & rhs, BSINumericIndexedVectorBase & res)
    {
        res.deepCopyFrom(lhs);
        res.pointwiseAddInplace(rhs);
    }

    void merge(const BSINumericIndexedVectorBase & rhs) { pointwiseAddInplace(rhs); }

    /** Performs pointwise subtraction between two origin vectors directly on the BSI structure.
     * The result is stored in the current object. (original_vector(this) -= original_vector(rhs))
     * Reference full subtractor implementation: https://en.wikipedia.org/wiki/Subtractor#Full_subtractor
     */
    void pointwiseSubtractInplace(const BSINumericIndexedVectorBase & rhs)
    {
        /// Self-subtraction requires a deep copy for the same reason as
        /// `pointwiseAddInplace`: in-place XOR on aliased bitmaps is undefined.
        if (this == &rhs)
        {
            BSINumericIndexedVectorBase copy(value_type_id);
            copy.deepCopyFrom(rhs);
            pointwiseSubtractInplace(copy);
            return;
        }

        auto total_indexes = getAllIndex();
        total_indexes->rb_or(*rhs.getAllIndex());

        BSINumericIndexedVectorBase rhs_ref(rhs.value_type_id);
        rhs_ref.shallowCopyFrom(rhs);
        promoteBitPrecisionInplace(*this, rhs_ref);

        /// One more integer bit holds any difference of two vectors, as for the addition.
        const UInt32 promoted_integer_bit_num = integer_bit_num;
        const bool extended = integer_bit_num < capacityIntegerBitNum();
        if (extended)
        {
            changeSchema(integer_bit_num + 1, fraction_bit_num);
            rhs_ref.changeSchema(rhs_ref.integer_bit_num + 1, rhs_ref.fraction_bit_num);
        }
        const UInt32 total_bit_num = getTotalBitNum();

        Roaring bin;
        for (size_t i = 0; i < total_bit_num; ++i)
        {
            auto & minuend = getDataArrayAt(i);
            auto & subtrahend = rhs_ref.getDataArrayAt(i);

            Roaring subtrahend_or_bin;
            subtrahend_or_bin.rb_or(*subtrahend);
            subtrahend_or_bin.rb_or(bin);

            subtrahend_or_bin.rb_andnot(*minuend);

            minuend->rb_xor(*subtrahend);
            minuend->rb_xor(bin);

            bin.rb_and(*subtrahend);
            bin.rb_or(subtrahend_or_bin);
        }

        if (extended)
        {
            /// For unsigned values the extra bit is the borrow of a negative difference, which wraps at the capacity.
            const auto borrow = getDataArrayAt(total_bit_num - 1);
            if (!isValueTypeSigned() && borrow->size() > 0)
            {
                const UInt32 capacity = capacityIntegerBitNum();
                while (integer_bit_num < capacity)
                {
                    data_array.push_back(std::make_shared<Roaring>());
                    data_array.back()->rb_or(*borrow);
                    ++integer_bit_num;
                }
            }
            else
                trimIntegerBits(promoted_integer_bit_num);
        }

        /// For any of the total_indexes, if it is not in the non-zero index of the result, the result is 0.
        total_indexes->rb_andnot(*getAllNonZeroIndex());
        zero_indexes = total_indexes;
    }

    static void pointwiseSubtract(const BSINumericIndexedVectorBase & lhs, const BSINumericIndexedVectorBase & rhs, BSINumericIndexedVectorBase & res)
    {
        res.deepCopyFrom(lhs);
        res.pointwiseSubtractInplace(rhs);
    }

    [[nodiscard]] bool allValuesEqualOne() const
    {
        if (zero_indexes->size() > 0)
            return false;

        const UInt32 total_bit_num = getTotalBitNum();
        if (total_bit_num == 0)
            return false;

        /// The value 1 is represented by the single set bit at index `fraction_bit_num`
        /// (the lowest integer bit). When `integer_bit_num == 0` that bit lies outside
        /// `data_array` (which has `total_bit_num` entries), so the vector cannot represent
        /// the value 1, and `getDataArrayAt(fraction_bit_num)` in `pointwiseMultiply` would
        /// read out of bounds. Such a vector is therefore never all-ones.
        if (fraction_bit_num >= total_bit_num)
            return false;

        /// With one signed integer bit, that bit is the sign, and the vector holds -1 instead of 1.
        if (isValueTypeSigned() && integer_bit_num == 1)
            return false;

        /// An empty vector carries no values, so it is not all-ones. The value 1 is the single
        /// bit at index `fraction_bit_num`, hence at least one index must carry that bit. Without
        /// this check an empty (but initialized) vector would be misclassified as all-ones and the
        /// fast path in `pointwiseMultiply` would drop the other operand instead of zeroing it.
        if (getDataArrayAt(fraction_bit_num)->size() == 0)
            return false;

        for (size_t i = 0; i < total_bit_num; ++i)
        {
            if (i == fraction_bit_num)
                continue;
            if (getDataArrayAt(i)->size() > 0)
            {
                return false;
            }
        }
        return true;
    }

    void andBitmap(const Roaring & bm, BSINumericIndexedVectorBase & res) const
    {
        res.initialize(integer_bit_num, fraction_bit_num);
        const UInt32 total_bit_num = getTotalBitNum();
        for (size_t i = 0; i < total_bit_num; ++i)
        {
            res.getDataArrayAt(i)->merge(*getDataArrayAt(i));
            res.getDataArrayAt(i)->rb_and(bm);
        }

        res.zero_indexes->merge(*zero_indexes);
        res.zero_indexes->rb_and(bm);
    }

    /// Records an explicit zero for every index the result carries without a non-zero value. Both
    /// operands keep all of their indexes: `pointwiseRawBinaryOperate` computes only the intersection
    /// of the non-zero indexes and treats a missing value as zero, while the all-ones fast path uses
    /// `andBitmap`, which keeps only the intersection. So the indexes left over, together with those
    /// whose result came out as zero, are explicit zeros - the rule `pointwiseAddInplace` applies as
    /// well. `res` already holds the (non-zero) results.
    static void addUnionZeroIndexes(const BSINumericIndexedVectorBase & lhs, const BSINumericIndexedVectorBase & rhs, BSINumericIndexedVectorBase & res)
    {
        auto result_zero_indexes = lhs.getAllIndex();
        result_zero_indexes->rb_or(*rhs.getAllIndex());
        result_zero_indexes->rb_andnot(*res.getAllNonZeroIndex());
        res.zero_indexes = result_zero_indexes;
    }

    /// Set Roaring containers to RoaringBitmapWithSmallSet
    static inline void setContainers(
        VectorWithMemoryTracking<roaring::internal::container_t *> & ctns,
        VectorWithMemoryTracking<UInt8> & types,
        UInt32 container_id,
        BSINumericIndexedVectorBase & vector)
    {
        const UInt32 total_bit_num = vector.getTotalBitNum();
        for (size_t i = 0; i < total_bit_num; ++i)
        {
            vector.getDataArrayAt(i)->ra_set_container(ctns[i], static_cast<UInt16>(container_id), types[i]);
        }
    }

    /// Convert Float64 to UInt64. If it is negative, convert to Int64 first and then to UInt64 for correct bit representation.
    static inline UInt64 float64ToUInt64(Float64 d)
    {
        if (d >= static_cast<Float64>(std::numeric_limits<UInt64>::max()))
            return std::numeric_limits<UInt64>::max();
        if (d < static_cast<Float64>(std::numeric_limits<Int64>::lowest()))
            return std::numeric_limits<UInt64>::lowest();
        if (d >= 0)
            return static_cast<UInt64>(d);
        return static_cast<UInt64>(static_cast<Int64>(d));
    }

    /** There are three main types of containers in Roaring Bitmap: array, bitset and run.
     * This function converts the specified indexes and values (belonging to container_id) into BSI format and
     *  saves them in the container of each bitmap of data_array of NumericIndexedVector vector.
     *  The format of container is Array.
     **/
    static void toVectorCompactArray(
        PaddedSpan<const UInt32> indexes,
        PaddedSpan<const Float64> values,
        const UInt32 & length,
        const UInt32 & container_id,
        PaddedPODArray<UInt64> & buffer,
        BSINumericIndexedVectorBase & vector)
    {
        const UInt32 total_bit_num = vector.getTotalBitNum();

        if (total_bit_num > 64)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "total_bit_num must less than or equal 64");
        if (length > roaring::internal::DEFAULT_MAX_SIZE)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "keys size ({}) must be less than or equal roaring::internal::DEFAULT_MAX_SIZE({})",
                length,
                static_cast<UInt32>(roaring::internal::DEFAULT_MAX_SIZE));

        VectorWithMemoryTracking<roaring::internal::container_t *> ctns(total_bit_num);
        VectorWithMemoryTracking<UInt8> types(total_bit_num);
        for (size_t i = 0; i < total_bit_num; ++i)
        {
            ctns[i] = roaring::internal::array_container_create_given_capacity(length);
            types[i] = ARRAY_CONTAINER_TYPE;
        }

        UInt64 mask = 0xFFFFFFFFFFFFFFFFULL;
        if (total_bit_num < 64)
        {
            mask = (1ULL << total_bit_num) - 1;
        }
        Float64 ratio = static_cast<Float64>(1ULL << vector.fraction_bit_num);
        for (size_t i = 0; i < length; ++i)
        {
            buffer[i] = float64ToUInt64(values[i] * ratio);
            buffer[i] &= mask;
        }

        constexpr UInt32 k_batch_size = 256;
        VectorWithMemoryTracking<VectorWithMemoryTracking<UInt16>> bit_buffer(64, VectorWithMemoryTracking<UInt16>(k_batch_size, 0));
        /// number of keys in each bitmap of vector.
        VectorWithMemoryTracking<UInt16> cnt(64);

        for (UInt32 offset = 0; offset < length; offset += k_batch_size)
        {
            memset(cnt.data(), 0, sizeof(UInt16) * total_bit_num);
            UInt32 len = std::min(k_batch_size, length - offset);
            for (size_t j = 0; j < len; ++j)
            {
                UInt64 w = buffer[offset + j];
                while (w)
                {
                    /// on x64, should compile to BLSI (careful: the Intel compiler seems to fail)
                    UInt64 t = w & (~w + 1);
                    /// on x64, should compile to TZCNT
                    int i = __builtin_ctzll(w);
                    bit_buffer[i][cnt[i]] = static_cast<UInt16>(indexes[offset + j]);
                    ++cnt[i];
                    w ^= t;
                }
            }
            for (size_t i = 0; i < total_bit_num; ++i)
            {
                if (cnt[i] == 0)
                {
                    continue;
                }
                auto * ctn = static_cast<roaring::internal::array_container_t *>(ctns[i]);
                memcpy(ctn->array + ctn->cardinality, bit_buffer[i].data(), cnt[i] * sizeof(UInt16));
                ctn->cardinality += cnt[i];
            }
        }
        setContainers(ctns, types, container_id, vector);
    }

    static UInt32 prepareBuffer(
        PaddedSpan<const Float64> values,
        const UInt32 length,
        const UInt32 fraction_bit_num,
        const UInt32 total_bit_num,
        PaddedPODArray<UInt64> & buffer,
        UInt32 & nonzero_cnt)
    {
        UInt64 mask = 0xFFFFFFFFFFFFFFFFULL;
        if (total_bit_num < 64)
        {
            mask = (1ULL << total_bit_num) - 1;
        }
        Float64 ratio = static_cast<Float64>(1ULL << fraction_bit_num);
        UInt32 number_of_1s = 0;
        nonzero_cnt = 0;
        for (size_t i = 0; i < length; ++i)
        {
            UInt64 tmp = float64ToUInt64(values[i] * ratio);
            tmp &= mask;
            buffer[i] = tmp;
            number_of_1s += __builtin_popcountll(tmp);
            if (tmp != 0)
            {
                nonzero_cnt++;
            }
        }
        return number_of_1s;
    }

    /** There are three main types of containers in Roaring Bitmap: array, bitset and run.
     * This function converts the specified indexes and values (belonging to container_id) into BSI format and
     *  saves them in the container of each bitmap of data_array of NumericIndexedVector vector.
     *  The format of container is BitsetDense.
     **/
    static void toVectorCompactBitsetDense(
        PaddedSpan<const UInt32> indexes,
        PaddedSpan<const Float64> values,
        const UInt32 & length,
        const UInt32 container_id,
        PaddedPODArray<UInt64> & buffer,
        BSINumericIndexedVectorBase & vector)
    {
        if (vector.getTotalBitNum() > 64)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "vector.total_bit_num must less than or equal 64");
        if (indexes.size() != values.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "keys and values size must be equal. ");
        if (length <= roaring::internal::DEFAULT_MAX_SIZE)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "keys size ({}) must be large than roaring::internal::DEFAULT_MAX_SIZE", length);

        const UInt32 total_bit_num = vector.getTotalBitNum();

        VectorWithMemoryTracking<roaring::internal::container_t *> ctns(total_bit_num);
        VectorWithMemoryTracking<UInt8> types(total_bit_num);

        for (size_t i = 0; i < total_bit_num; ++i)
        {
            ctns[i] = array_container_create_given_capacity(roaring::internal::DEFAULT_MAX_SIZE);
            types[i] = ARRAY_CONTAINER_TYPE;
        }

        constexpr UInt32 k_batch_size = 256;
        VectorWithMemoryTracking<UInt32> bit_buffer(64 * k_batch_size, 0);
        size_t cnt = 0;
        constexpr UInt64 shift = 6;
        for (UInt32 offset = 0; offset < length; offset += k_batch_size)
        {
            UInt32 len = std::min(k_batch_size, length - offset);

#if defined(__AVX512__)
            cnt = roaring::internal::bitset_extract_setbits_avx512(buffer.data() + offset, len, bit_buffer.data(), k_batch_size * 64, 0);
#elif defined(__AVX2__) && !defined(__e2k__)
            cnt = roaring::internal::bitset_extract_setbits_avx2(buffer.data() + offset, len, bit_buffer.data(), k_batch_size * 64, 0);
#else
            cnt = roaring::internal::bitset_extract_setbits(buffer.data() + offset, len, bit_buffer.data(), 0);
#endif
            for (size_t i = 0; i < cnt; ++i)
            {
                UInt64 val = bit_buffer[i];
                UInt64 row = 0;
                UInt64 col = val & 0x3f;
#if defined(__BMI2__) && !defined(__e2k__)
                CROARING_ASM_SHIFT_RIGHT(val, shift, row);
#else
                row = val >> shift;
#endif
                UInt64 index = indexes[offset + row];

                if (types[col] == ARRAY_CONTAINER_TYPE
                    && static_cast<roaring::internal::array_container_t *>(ctns[col])->cardinality + 1
                        > roaring::internal::DEFAULT_MAX_SIZE)
                {
                    auto * c = roaring::internal::bitset_container_from_array(
                        reinterpret_cast<roaring::internal::array_container_t *>(ctns[col]));
                    roaring::internal::container_free(ctns[col], types[col]);
                    ctns[col] = c;
                    types[col] = BITSET_CONTAINER_TYPE;
                }

                if (types[col] == ARRAY_CONTAINER_TYPE)
                {
                    auto * ctn = reinterpret_cast<roaring::internal::array_container_t *>(ctns[col]);
                    ctn->array[ctn->cardinality] = static_cast<UInt16>(index);
                    ctn->cardinality += 1;
                    continue;
                }
                auto * ctn = reinterpret_cast<roaring::internal::bitset_container_t *>(ctns[col]);
                roaring::internal::bitset_container_set(ctn, static_cast<UInt16>(index));
            }
        }

        setContainers(ctns, types, container_id, vector);
    }

    /** There are three main types of containers in Roaring Bitmap: array, bitset and run.
     * This function converts the specified indexes and values (belonging to container_id) into BSI format and
     *  saves them in the container of each bitmap of data_array of NumericIndexedVector vector.
     *  The format of container is Bitset.
     **/
    static void toVectorCompactBitset(
        PaddedSpan<const UInt32> indexes,
        PaddedSpan<const Float64> values,
        const UInt32 & length,
        const UInt32 container_id,
        PaddedPODArray<UInt64> & buffer,
        BSINumericIndexedVectorBase & vector)
    {
        if (vector.getTotalBitNum() > 64)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "vector.total_bit_num must less than or equal 64");
        if (indexes.size() != values.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "keys and values size must be equal. ");
        if (length <= roaring::internal::DEFAULT_MAX_SIZE)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "keys size ({}) must be large than roaring::internal::DEFAULT_MAX_SIZE", length);

        const UInt32 total_bit_num = vector.getTotalBitNum();

        VectorWithMemoryTracking<roaring::internal::container_t *> ctns(total_bit_num);
        VectorWithMemoryTracking<UInt8> types(total_bit_num);
        for (size_t i = 0; i < total_bit_num; ++i)
        {
            ctns[i] = array_container_create_given_capacity(roaring::internal::DEFAULT_MAX_SIZE);
            types[i] = ARRAY_CONTAINER_TYPE;
        }

        constexpr UInt32 k_batch_size = 256;
        VectorWithMemoryTracking<VectorWithMemoryTracking<UInt16>> bit_buffer(total_bit_num, VectorWithMemoryTracking<UInt16>(k_batch_size, 0));
        VectorWithMemoryTracking<UInt16> cnt(total_bit_num);
        for (UInt32 offset = 0; offset < length; offset += k_batch_size)
        {
            memset(cnt.data(), 0, sizeof(UInt16) * total_bit_num);
            UInt32 len = std::min(k_batch_size, length - offset);
            for (UInt32 j = 0; j < len; ++j)
            {
                UInt64 w = buffer[offset + j];
                UInt16 key = static_cast<UInt16>(indexes[offset + j]);
                while (w)
                {
                    /// on x64, should compile to BLSI (careful: the Intel compiler seems to fail)
                    UInt64 t = w & (~w + 1);
                    /// on x64, should compile to TZCNT
                    int i = __builtin_ctzll(w);
                    bit_buffer[i][cnt[i]] = key;
                    ++cnt[i];
                    w ^= t;
                }
            }
            for (size_t i = 0; i < total_bit_num; ++i)
            {
                if (cnt[i] == 0)
                {
                    continue;
                }
                if (types[i] == ARRAY_CONTAINER_TYPE
                    && static_cast<roaring::internal::array_container_t *>(ctns[i])->cardinality + cnt[i]
                        > roaring::internal::DEFAULT_MAX_SIZE)
                {
                    auto * c
                        = roaring::internal::bitset_container_from_array(reinterpret_cast<roaring::internal::array_container_t *>(ctns[i]));
                    roaring::internal::container_free(ctns[i], types[i]);
                    ctns[i] = c;
                    types[i] = BITSET_CONTAINER_TYPE;
                }

                if (types[i] == ARRAY_CONTAINER_TYPE)
                {
                    auto * ctn = reinterpret_cast<roaring::internal::array_container_t *>(ctns[i]);
                    memcpy(ctn->array + ctn->cardinality, bit_buffer[i].data(), cnt[i] * sizeof(UInt16));
                    ctn->cardinality += cnt[i];
                    continue;
                }

                auto * ctn = reinterpret_cast<roaring::internal::bitset_container_t *>(ctns[i]);
                constexpr UInt64 shift = 6;
                for (int j = 0; j < cnt[i]; ++j)
                {
                    UInt64 tmp_offset = 0;
                    UInt64 p = bit_buffer[i][j];
#if defined(__BMI2__) && !defined(__e2k__)
                    CROARING_ASM_SHIFT_RIGHT(p, shift, tmp_offset);
#else
                    tmp_offset = p >> shift;
#endif
                    ctn->words[tmp_offset] |= 1ULL << (p & 0x3f);
                }
                ctn->cardinality += cnt[i];
            }
        }

        setContainers(ctns, types, container_id, vector);
    }

    static void toVectorCompact(
        PaddedSpan<const UInt32> indexes,
        PaddedSpan<const Float64> values,
        const UInt32 & length,
        const UInt32 & container_id,
        PaddedPODArray<UInt64> & buffer,
        BSINumericIndexedVectorBase & vector)
    {
        if (length <= roaring::internal::DEFAULT_MAX_SIZE)
        {
            return toVectorCompactArray(indexes, values, length, container_id, buffer, vector);
        }
        else
        {
            UInt32 nonzero_cnt = 0;
            UInt32 number_of_1s = prepareBuffer(values, length, vector.fraction_bit_num, vector.getTotalBitNum(), buffer, nonzero_cnt);
            if (number_of_1s * 8 > nonzero_cnt * 64)
            {
                /// 1/8 of the bits are filled with 1s in nonzero elements, we use Dense version for acceleration
                return toVectorCompactBitsetDense(indexes, values, length, container_id, buffer, vector);
            }
            return toVectorCompactBitset(indexes, values, length, container_id, buffer, vector);
        }
    }

    /** This function converts the specified indexes and values (belonging to container_id) into BSI format and
     *  saves them in the container of each bitmap of data_array of NumericIndexedVector vector.
     * Only convert the target container_id.
     */
    static void toVector(
        PaddedSpan<const UInt32> indexes,
        PaddedSpan<const Float64> values,
        const UInt32 & length,
        const UInt32 & container_id,
        BSINumericIndexedVectorBase & vector)
    {
        PaddedPODArray<UInt64> buffer(65536);
        toVectorCompact(indexes, values, length, container_id, buffer, vector);
    }


    /** Extract index and value from the vector.
     *  The selected index belongs to the container_id and in mask bitmap.
     *  The results are sorted from small to large by index and saved in the output array.
     * Returns the number of extracted values. Since a container has a maximum of 2^16 elements,
     *  return type UInt16 is sufficient.
     */
    static UInt16 valueToColumn(
        const BSINumericIndexedVectorBase & vector, const std::shared_ptr<Roaring> & mask, const UInt32 & container_id, Float64 * output)
    {
        PaddedPODArray<UInt64> buffer(65536);
        PaddedPODArray<UInt32> bit_buffer(65536);
        UInt16 mask_container_cardinality = mask->ra_get_container_cardinality(static_cast<UInt16>(container_id));
        if (mask_container_cardinality == 0)
            return 0;
        memset(buffer.data(), 0, buffer.size() * sizeof(UInt64));

        const UInt32 total_bit_num = vector.getTotalBitNum();
        for (size_t i = 0; i < total_bit_num; ++i)
        {
            auto & lhs_bm = vector.getDataArrayAt(i);
            auto bit_cnt = lhs_bm->container_and_to_uint32_array(mask.get(), static_cast<UInt16>(container_id), 0, &bit_buffer);
            for (size_t j = 0; j < bit_cnt; ++j)
            {
                if (bit_buffer[j] >= 65536)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "bit_buffer index out of bounds. bit_buffer[j]: {}", bit_buffer[j]);
                buffer[bit_buffer[j]] |= (1ULL << i);
            }
        }
        auto result_cnt = mask->container_to_uint32_array(static_cast<UInt16>(container_id), 0, bit_buffer);
        for (size_t i = 0; i < result_cnt; ++i)
        {
            if (bit_buffer[i] >= 65536)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "bit_buffer index out of bounds. bit_buffer[i]: {}", bit_buffer[i]);
        }
        if (vector.isValueTypeSigned() && total_bit_num < 64)
        {
            UInt64 bit_mask = ~((1ULL << total_bit_num) - 1);
            for (size_t i = 0; i < result_cnt; ++i)
            {
                if ((buffer[bit_buffer[i]] & (1ULL << (total_bit_num - 1))) != 0)
                {
                    /// sign extend
                    buffer[bit_buffer[i]] |= bit_mask;
                }
            }
        }
        BSINumericIndexedVectorDetail::scaledValuesToFloat64(
            vector.value_type_id,
            buffer.data(),
            bit_buffer.data(),
            result_cnt,
            static_cast<Float64>(1ULL << vector.fraction_bit_num),
            output);
        return result_cnt;
    }

    /** Addition and subtraction are implemented directly in the compressed domain of BSI using
     *      hardware full adders and full subtractors.
     *  The simulation of hardware multiplication and division is relatively inefficient. Here we
     *      convert NumericIndexedVector to the original vectors and then do multiplication and division.
     */
    static void pointwiseRawBinaryOperate(
        const BSINumericIndexedVectorBase & lhs, const BSINumericIndexedVectorBase & rhs, const UInt32 op_code, BSINumericIndexedVectorBase & res)
    {
        auto lhs_non_zero_indexes = lhs.getAllNonZeroIndex();
        auto rhs_non_zero_indexes = rhs.getAllNonZeroIndex();

        auto and_non_zero_indexes = std::make_shared<Roaring>();
        and_non_zero_indexes->rb_or(*lhs_non_zero_indexes);
        and_non_zero_indexes->rb_and(*rhs_non_zero_indexes);

        PaddedPODArray<UInt32> indexes(65536);
        PaddedPODArray<Float64> lhs_values(65536);
        PaddedPODArray<Float64> rhs_values(65536);
        PaddedPODArray<Float64> res_values(65536);

        SetWithMemoryTracking<UInt16> container_ids = and_non_zero_indexes->ra_get_all_container_ids();
        for (const auto & container_id : container_ids)
        {
            UInt32 indexes_size = and_non_zero_indexes->container_to_uint32_array(container_id, container_id << 16, indexes);
            if (indexes_size == 0)
                continue;
            UInt32 lhs_size = valueToColumn(lhs, and_non_zero_indexes, container_id, lhs_values.data());
            UInt32 rhs_size = valueToColumn(rhs, and_non_zero_indexes, container_id, rhs_values.data());
            if (indexes_size != lhs_size || lhs_size != rhs_size)
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "{} keys_size({}), lhs_size({}), rhs_size({}) must equal in valueToColumn",
                    __func__,
                    indexes_size,
                    lhs_size,
                    rhs_size);

            switch (op_code)
            {
                case multiply_op_code:
                    for (size_t i = 0; i < indexes_size; ++i)
                    {
                        res_values[i] = lhs_values[i] * rhs_values[i];
                    }
                    break;
                case divide_op_code:
                    for (size_t i = 0; i < indexes_size; ++i)
                    {
                        res_values[i] = lhs_values[i] / rhs_values[i];
                    }
                    break;
                /// If you want to add other operations such as subtraction, please pay attention to the handling of 0.
                default:
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unsupported op_code: {}", op_code);
            }
            toVector(indexes, res_values, indexes_size, container_id, res);
        }
        /// Deriving the zero indexes from the result, rather than from the indexes the operands
        /// disagree on, also keeps an index whose result came out as zero - `1 / 2` in an integer
        /// type, or `UInt8(128) * 2`, which wraps around. Such an index is present with a value of
        /// zero, and dropping it made it indistinguishable from an index that was never there.
        addUnionZeroIndexes(lhs, rhs, res);
    }

    /** Performs pointwise multiplication and division of the original vector and a scalar.
     *  res = lhs * rhs(Example: v_res = v * 3; v_res = v / 3).
     *  The scalar is not zero, and it is checked by `pointwiseRawBinaryOperate` of `BSINumericIndexedVector`.
     */
    static void pointwiseRawBinaryOperateWithScalar(
        const BSINumericIndexedVectorBase & lhs, const Float64 rhs, const UInt32 op_code, BSINumericIndexedVectorBase & res)
    {
        auto lhs_non_zero_indexes = lhs.getAllNonZeroIndex();

        PaddedPODArray<UInt32> indexes(65536);
        PaddedPODArray<Float64> lhs_values(65536);
        PaddedPODArray<Float64> res_values(65536);

        SetWithMemoryTracking<UInt16> container_ids = lhs_non_zero_indexes->ra_get_all_container_ids();
        for (const auto & container_id : container_ids)
        {
            UInt32 indexes_size = lhs_non_zero_indexes->container_to_uint32_array(container_id, container_id << 16, indexes);
            if (indexes_size == 0)
                continue;
            UInt32 lhs_size = valueToColumn(lhs, lhs_non_zero_indexes, container_id, lhs_values.data());
            if (indexes_size != lhs_size)
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "{} keys_size({}), lhs_size({}) must equal in valueToColumn",
                    __func__,
                    indexes_size,
                    lhs_size);
            switch (op_code)
            {
                case multiply_op_code:
                    for (size_t i = 0; i < indexes_size; ++i)
                    {
                        res_values[i] = lhs_values[i] * rhs;
                    }
                    break;
                case divide_op_code:
                    for (size_t i = 0; i < indexes_size; ++i)
                    {
                        res_values[i] = lhs_values[i] / rhs;
                    }
                    break;
                /// If you want to add other operations such as subtraction, please pay attention to the handling of 0.
                default:
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unsupported op_code: {}", op_code);
            }
            toVector(indexes, res_values, indexes_size, container_id, res);
        }

        /// Every index of `lhs` is still present in the result, so the ones whose result came out as
        /// zero - `1 / 2` in an integer type, or `UInt8(128) * 2`, which wraps around - are explicit
        /// zeros and not indexes that dropped out.
        auto result_zero_indexes = lhs.getAllIndex();
        result_zero_indexes->rb_andnot(*res.getAllNonZeroIndex());
        res.zero_indexes = result_zero_indexes;
    }

    /** Performs pointwise multiplication of two original vectors.
     * The result is stored in the res.
     */
    static void pointwiseMultiply(const BSINumericIndexedVectorBase & lhs, const BSINumericIndexedVectorBase & rhs, BSINumericIndexedVectorBase & res)
    {
        if (lhs.allValuesEqualOne())
        {
            rhs.andBitmap(*lhs.getDataArrayAt(lhs.fraction_bit_num), res);
            addUnionZeroIndexes(lhs, rhs, res);
            return;
        }
        else if (rhs.allValuesEqualOne())
        {
            lhs.andBitmap(*rhs.getDataArrayAt(rhs.fraction_bit_num), res);
            addUnionZeroIndexes(lhs, rhs, res);
            return;
        }
        const UInt32 operands_integer_bit_num = initializeResultAtCapacity(lhs, rhs, res);
        pointwiseRawBinaryOperate(lhs, rhs, multiply_op_code, res);
        res.trimIntegerBits(operands_integer_bit_num);
    }

    /// Initializes `res` at the capacity and returns the integer bits of the operands, which the result keeps at least.
    static UInt32 initializeResultAtCapacity(const BSINumericIndexedVectorBase & lhs, const BSINumericIndexedVectorBase & rhs, BSINumericIndexedVectorBase & res)
    {
        UInt32 max_integer_bit_num = std::max(lhs.integer_bit_num, rhs.integer_bit_num);
        UInt32 max_fraction_bit_num = std::max(lhs.fraction_bit_num, rhs.fraction_bit_num);

        /// Integer bits that no value uses do not count against the limit of 64 bits.
        if (max_integer_bit_num + max_fraction_bit_num > MAX_TOTAL_BIT_NUM)
            max_integer_bit_num = std::max(lhs.usedIntegerBitNum(), rhs.usedIntegerBitNum());

        checkIntergerFractionBitNum(max_integer_bit_num, max_fraction_bit_num);

        res.initialize(capacityIntegerBitNum(lhs.value_type_id, max_integer_bit_num, max_fraction_bit_num), max_fraction_bit_num);
        return max_integer_bit_num;
    }

    /** Performs pointwise division of two original vectors.
     * The result is stored in the res.
     */
    static void pointwiseDivide(const BSINumericIndexedVectorBase & lhs, const BSINumericIndexedVectorBase & rhs, BSINumericIndexedVectorBase & res)
    {
        if (rhs.allValuesEqualOne())
        {
            /// Dividing by one is the identity, but only where `rhs` actually holds a one: a missing
            /// divisor behaves as a zero and the general path then gives zero, so copying `lhs` whole
            /// answered with its own value on those indexes. Keep `lhs` on the indexes `rhs` carries
            /// and record the rest as explicit zeros, the way the all-ones fast path of
            /// `pointwiseMultiply` just above does.
            lhs.andBitmap(*rhs.getDataArrayAt(rhs.fraction_bit_num), res);
            addUnionZeroIndexes(lhs, rhs, res);
            return;
        }
        const UInt32 operands_integer_bit_num = initializeResultAtCapacity(lhs, rhs, res);
        pointwiseRawBinaryOperate(lhs, rhs, divide_op_code, res);
        res.trimIntegerBits(operands_integer_bit_num);
    }

    /** Performs pointwise equality comparison between two original vectors.
     * The returned Roaring Bitmap contains indexes that satisfy:
     *  original_vector(lhs)[index] == original_vector(rhs)[index].
     */
    static std::shared_ptr<Roaring> pointwiseEqual(const BSINumericIndexedVectorBase & lhs, const BSINumericIndexedVectorBase & rhs)
    {
        auto res_bm = lhs.getAllIndex();
        res_bm->rb_or(*rhs.zero_indexes);

        BSINumericIndexedVectorBase lhs_ref(lhs.value_type_id);
        lhs_ref.shallowCopyFrom(lhs);
        BSINumericIndexedVectorBase rhs_ref(rhs.value_type_id);
        rhs_ref.shallowCopyFrom(rhs);
        UInt32 total_bit_num = promoteBitPrecisionInplace(lhs_ref, rhs_ref);
        for (size_t i = 0; i < total_bit_num; ++i)
        {
            Roaring x_xor_y;
            x_xor_y.rb_or(*lhs_ref.getDataArrayAt(i));
            x_xor_y.rb_xor(*rhs_ref.getDataArrayAt(i));
            res_bm->rb_andnot(x_xor_y);
        }

        return res_bm;
    }

    /** The comparison of the vector with a scalar that is not zero, for `pointwiseEqual` of `BSINumericIndexedVector`.
     * `scaled_value` is the scalar in the fixed-point two's complement representation of `lhs`, it is compared bit by bit.
     */
    static std::shared_ptr<Roaring> pointwiseEqualToScaledValue(const BSINumericIndexedVectorBase & lhs, Int64 scaled_value)
    {
        auto res_bm = lhs.getAllNonZeroIndex();

        UInt64 bit_pattern = static_cast<UInt64>(scaled_value);

        const UInt32 total_bit_num = lhs.getTotalBitNum();
        if (total_bit_num == 0)
            return std::make_shared<Roaring>();

        for (size_t i = 0; i < total_bit_num; ++i)
        {
            if ((bit_pattern >> i) & 1)
            {
                res_bm->rb_and(*lhs.getDataArrayAt(i));
            }
            else
            {
                res_bm->rb_andnot(*lhs.getDataArrayAt(i));
            }
        }

        /// Check if the value has significant bits beyond what BSI stores.
        /// For signed two's complement, the remaining upper bits must all match the sign bit, for unsigned they must be zero.
        if (total_bit_num < 64)
        {
            UInt64 remaining = bit_pattern >> total_bit_num;
            bool sign_bit = lhs.isValueTypeSigned() && ((bit_pattern >> (total_bit_num - 1)) & 1);
            UInt64 expected = sign_bit ? (UINT64_MAX >> total_bit_num) : 0;
            if (remaining != expected)
            {
                Roaring for_clear;
                res_bm->rb_and(for_clear);
            }
        }

        return res_bm;
    }

    static void pointwiseEqual(const BSINumericIndexedVectorBase & lhs, const BSINumericIndexedVectorBase & rhs, BSINumericIndexedVectorBase & res)
    {
        res.initialize(2, 0);
        res.getDataArrayAt(res.fraction_bit_num)->rb_or(*pointwiseEqual(lhs, rhs));
    }


    /** Performs pointwise inequality comparison between two origin vectors.
     *  The returned Roaring Bitmap contains indexes that satisfy:
     *      original_vector(lhs)[index] != original_vector(rhs)[index].
     */
    static void pointwiseNotEqual(const BSINumericIndexedVectorBase & lhs, const BSINumericIndexedVectorBase & rhs, BSINumericIndexedVectorBase & res)
    {
        res.initialize(2, 0);

        auto & res_bm = res.getDataArrayAt(res.fraction_bit_num);

        BSINumericIndexedVectorBase lhs_ref(lhs.value_type_id);
        lhs_ref.shallowCopyFrom(lhs);
        BSINumericIndexedVectorBase rhs_ref(rhs.value_type_id);
        rhs_ref.shallowCopyFrom(rhs);
        UInt32 total_bit_num = promoteBitPrecisionInplace(lhs_ref, rhs_ref);

        for (size_t i = 0; i < total_bit_num; ++i)
        {
            Roaring x_xor_y;
            x_xor_y.rb_or(*lhs_ref.getDataArrayAt(i));
            x_xor_y.rb_xor(*rhs_ref.getDataArrayAt(i));
            res_bm->rb_or(x_xor_y);
        }
    }

    static std::shared_ptr<Roaring> pointwiseLessUnsigned(const BSINumericIndexedVectorBase & lhs, const BSINumericIndexedVectorBase & rhs)
    {
        BSINumericIndexedVectorBase lhs_ref(lhs.value_type_id);
        lhs_ref.shallowCopyFrom(lhs);
        BSINumericIndexedVectorBase rhs_ref(rhs.value_type_id);
        rhs_ref.shallowCopyFrom(rhs);
        UInt32 total_bit_num = promoteBitPrecisionInplace(lhs_ref, rhs_ref);

        auto bin = std::make_shared<Roaring>();
        for (size_t i = 0; i < total_bit_num; ++i)
        {
            const auto & minuend = lhs_ref.getDataArrayAt(i);
            const auto & subtrahend = rhs_ref.getDataArrayAt(i);

            Roaring subtrahend_or_bin;
            subtrahend_or_bin.rb_or(*subtrahend);
            subtrahend_or_bin.rb_or(*bin);

            subtrahend_or_bin.rb_andnot(*minuend);

            bin->rb_and(*subtrahend);
            bin->rb_or(subtrahend_or_bin);
        }
        return bin;
    }

    static void filterWithMask(const BSINumericIndexedVectorBase & lhs, const std::shared_ptr<Roaring> & mask, BSINumericIndexedVectorBase & res)
    {
        res.initialize(lhs.integer_bit_num, lhs.fraction_bit_num);
        for (size_t i = 0; i < lhs.getTotalBitNum(); ++i)
        {
            res.getDataArrayAt(i)->rb_or(*lhs.getDataArrayAt(i));
            res.getDataArrayAt(i)->rb_and(*mask);
        }
        res.zero_indexes->merge(*lhs.zero_indexes);
        res.zero_indexes->rb_and(*mask);
    }

    static std::shared_ptr<Roaring> numericIndexedVectorAnd(const BSINumericIndexedVectorBase & lhs, const BSINumericIndexedVectorBase & rhs)
    {
        auto res_bm = std::make_shared<Roaring>();
        res_bm->rb_or(*lhs.getAllIndex());
        res_bm->rb_and(*rhs.getAllIndex());
        return res_bm;
    }

    /** Performs pointwise less comparison between two origin vectors.
     * The returned Roaring Bitmap contains indexes that satisfy:
     *  original_vector(lhs)[index] < original_vector(rhs)[index]
     */
    static std::shared_ptr<Roaring> pointwiseLess(const BSINumericIndexedVectorBase & lhs, const BSINumericIndexedVectorBase & rhs)
    {
        if (!lhs.isValueTypeSigned() && !rhs.isValueTypeSigned())
        {
            return pointwiseLessUnsigned(lhs, rhs);
        }
        else if (lhs.isValueTypeSigned() && rhs.isValueTypeSigned())
        {
            std::shared_ptr<Roaring> lhs_negative_indexes = std::make_shared<Roaring>();
            if (lhs.getTotalBitNum() > 0)
            {
                lhs_negative_indexes->rb_or(*lhs.getDataArrayAt(lhs.getTotalBitNum() - 1));
            }
            auto lhs_positive_indexes = std::make_shared<Roaring>();
            lhs_positive_indexes->rb_or(*lhs.getAllNonZeroIndex());
            lhs_positive_indexes->rb_andnot(*lhs_negative_indexes);
            BSINumericIndexedVectorBase lhs_positive_vector(lhs.value_type_id);
            filterWithMask(lhs, lhs_positive_indexes, lhs_positive_vector);
            BSINumericIndexedVectorBase lhs_negative_vector(lhs.value_type_id);
            filterWithMask(lhs, lhs_negative_indexes, lhs_negative_vector);

            std::shared_ptr<Roaring> rhs_negative_indexes = std::make_shared<Roaring>();
            if (rhs.getTotalBitNum() > 0)
            {
                rhs_negative_indexes->rb_or(*rhs.getDataArrayAt(rhs.getTotalBitNum() - 1));
            }
            auto rhs_positive_indexes = std::make_shared<Roaring>();
            rhs_positive_indexes->rb_or(*rhs.getAllNonZeroIndex());
            rhs_positive_indexes->rb_andnot(*rhs_negative_indexes);
            BSINumericIndexedVectorBase rhs_positive_vector(rhs.value_type_id);
            filterWithMask(rhs, rhs_positive_indexes, rhs_positive_vector);
            BSINumericIndexedVectorBase rhs_negative_vector(rhs.value_type_id);
            filterWithMask(rhs, rhs_negative_indexes, rhs_negative_vector);

            /// (lhs_zero_indexes | lhs_negative_indexes) & rhs_positive_indexes
            auto bm1 = std::make_shared<Roaring>();
            bm1->merge(*lhs.zero_indexes);
            bm1->merge(*lhs_negative_indexes);
            bm1->rb_and(*rhs_positive_indexes);
            /// lhs_negative_indexes & rhs_zero_indexes
            auto bm2 = std::make_shared<Roaring>();
            bm2->merge(*lhs_negative_indexes);
            bm2->rb_and(*rhs.zero_indexes);
            /// lhs_positive_vector less than rhs_positive_vector;
            auto bm3 = pointwiseLessUnsigned(lhs_positive_vector, rhs_positive_vector);
            /// lhs_negative_vector less than rhs_negative_vector;


            auto and_negative_indexes = lhs_negative_vector.getAllNonZeroIndex();
            and_negative_indexes->rb_and(*rhs_negative_vector.getAllNonZeroIndex());
            BSINumericIndexedVectorBase filter_lhs_negative_vector(lhs.value_type_id);
            filterWithMask(lhs_negative_vector, and_negative_indexes, filter_lhs_negative_vector);
            BSINumericIndexedVectorBase filter_rhs_negative_vector(rhs.value_type_id);
            filterWithMask(rhs_negative_vector, and_negative_indexes, filter_rhs_negative_vector);
            auto bm4 = pointwiseLessUnsigned(filter_lhs_negative_vector, filter_rhs_negative_vector);
            auto res = std::make_shared<Roaring>();
            res->rb_or(*bm1);
            res->rb_or(*bm2);
            res->rb_or(*bm3);
            res->rb_or(*bm4);
            PaddedPODArray<IndexType> res_array;
            res->rb_to_array(res_array);
            return res;
        }
        else
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "lhs and rhs isValueTypeSigned should be same");
        }
    }

    static void pointwiseLess(const BSINumericIndexedVectorBase & lhs, const BSINumericIndexedVectorBase & rhs, BSINumericIndexedVectorBase & res)
    {
        res.initialize(2, 0);
        auto & res_bm = res.getDataArrayAt(res.fraction_bit_num);
        res_bm = pointwiseLess(lhs, rhs);
    }


    /** Performs pointwise less than or equal comparison between two origin vectors.
     * The returned Roaring Bitmap contains indexes that satisfy:
     *  original_vector(lhs)[index] <= original_vector(rhs)[index]
     */
    static void pointwiseLessEqual(const BSINumericIndexedVectorBase & lhs, const BSINumericIndexedVectorBase & rhs, BSINumericIndexedVectorBase & res)
    {
        auto lt_bm = pointwiseLess(lhs, rhs);
        auto eq_bm = pointwiseEqual(lhs, rhs);

        res.initialize(2, 0);
        auto & res_bm = res.getDataArrayAt(res.fraction_bit_num);
        res_bm->rb_or(*lt_bm);
        res_bm->rb_or(*eq_bm);
    }

    /** Performs pointwise greater than comparison between two origin vectors.
     * The returned Roaring Bitmap contains indexes that satisfy:
     *  original_vector(lhs)[index] > original_vector(rhs)[index]
     */
    static void pointwiseGreater(const BSINumericIndexedVectorBase & lhs, const BSINumericIndexedVectorBase & rhs, BSINumericIndexedVectorBase & res)
    {
        res.initialize(2, 0);
        auto & res_bm = res.getDataArrayAt(res.fraction_bit_num);
        res_bm = pointwiseLess(rhs, lhs);
    }

    /** Performs pointwise greater than or equal comparison between two origin vectors.
     * The returned Roaring Bitmap contains indexes that satisfy:
     *  original_vector(lhs)[index] >= original_vector(rhs)[index]
     */
    static void
    pointwiseGreaterEqual(const BSINumericIndexedVectorBase & lhs, const BSINumericIndexedVectorBase & rhs, BSINumericIndexedVectorBase & res)
    {
        auto gt_bm = pointwiseLess(rhs, lhs);
        auto eq_bm = pointwiseEqual(lhs, rhs);

        res.initialize(2, 0);
        auto & res_bm = res.getDataArrayAt(res.fraction_bit_num);
        res_bm->rb_or(*gt_bm);
        res_bm->rb_or(*eq_bm);
    }

    /// The two outcomes of `addValue` of `BSINumericIndexedVector`. This one is for a value of zero.
    void addZeroValue(IndexType index)
    {
        /// `rb_contains` compares in the unsigned domain of the bitmap element type, so map the
        /// index through `make_unsigned` instead of sign-extending it to the storage width.
        const UInt64 lookup = static_cast<std::make_unsigned_t<IndexType>>(index);

        /// Adding zero leaves the value alone, but it does make the index exist. `zero_indexes` is
        /// exactly the set of present indexes whose value is zero - that is what
        /// `pointwiseAddInplace` recomputes when it merges two states, and `pointwiseEqual` against
        /// a zero scalar answers straight out of it - so an index that already carries a non-zero
        /// value has to stay out of it. Otherwise a `0` row after a `5` row would report the index
        /// as both `5` and equal to zero, and the answer would again depend on how the rows were
        /// split between the states.
        if (!hasNonZeroValue(lookup))
            zero_indexes->add(index);
    }

    /// original_vector(this)[index] += value, where the value is not zero and `scaled_value` is its fixed-point representation.
    void addScaledValue(IndexType index, Int64 scaled_value)
    {
        /// `rb_contains` compares in the unsigned domain of the bitmap element type, so map the
        /// index through `make_unsigned` instead of sign-extending it to the storage width.
        const UInt64 lookup = static_cast<std::make_unsigned_t<IndexType>>(index);

        const bool is_signed = isValueTypeSigned();
        const UInt32 capacity = capacityIntegerBitNum();
        if (integer_bit_num < capacity)
        {
            const UInt32 addend_bit_num = significantBitNum(scaled_value, is_signed);
            if (addend_bit_num > integer_bit_num + fraction_bit_num)
                changeSchema(std::min(addend_bit_num - fraction_bit_num, capacity), fraction_bit_num);
        }

        const UInt32 total_bit_num = getTotalBitNum();
        const bool augend_negative = is_signed && integer_bit_num < capacity && total_bit_num > 0
            && getDataArrayAt(total_bit_num - 1)->rb_contains(lookup);

        UInt8 cin = 0;
        UInt8 sum = 0;
        bool any_bit_set = false;
        for (size_t j = 0; j < total_bit_num; ++j)
        {
            UInt8 augend = getDataArrayAt(j)->rb_contains(lookup) ? 1 : 0;
            UInt8 addend = (scaled_value & (1LL << j)) != 0 ? 1 : 0;

            UInt8 x_xor_y = augend ^ addend;
            UInt8 x_and_y = augend & addend;

            sum = augend ^ addend ^ cin;

            /// The bit of the sum replaces the bit of the augend, so it has to be cleared as well as
            /// set: leaving a bit that the addition turned off stores `old | (old + new)` instead of
            /// the sum, and a repeated index then reads back too large a value (5 plus 3 gives 13).
            /// This is what `pointwiseAddInplace` does with whole bit slices, so the two paths -
            /// adding rows into one state and merging states - agree, including on the wrap-around of
            /// a sum that does not fit into `total_bit_num` bits.
            if ((sum & 1) == 1)
            {
                getDataArrayAt(j)->add(index);
                any_bit_set = true;
            }
            else if (augend)
            {
                getDataArrayAt(j)->remove(index);
            }

            cin = cin & x_xor_y;
            cin = cin | x_and_y;
        }

        /// A sum that does not fit gets one more integer bit, below the capacity.
        if (integer_bit_num < capacity)
        {
            const UInt8 addend_top = (scaled_value >> total_bit_num) & 1;
            const UInt8 top = (augend_negative ? 1 : 0) ^ addend_top ^ cin;
            if (is_signed ? top != sum : top != 0)
            {
                changeSchema(integer_bit_num + 1, fraction_bit_num);
                if (top)
                {
                    getDataArrayAt(total_bit_num)->add(index);
                    any_bit_set = true;
                }
                else
                    getDataArrayAt(total_bit_num)->remove(index);
            }
        }

        /// The accumulated value can reach zero (`5` and then `-5`), and no bit slice holds the index
        /// then. `pointwiseAddInplace` records such an index in `zero_indexes` so that the merged state
        /// still reports it with a value of zero; do the same here, so that the result does not depend
        /// on how the rows were split between the states.
        if (any_bit_set)
            zero_indexes->remove(index);
        else
            zero_indexes->add(index);
    }

    /// origin_vector(this)[index] in the fixed-point representation, without the extension of the sign.
    [[nodiscard]] UInt64 getScaledValue(IndexType index) const
    {
        /// `zero_indexes` is not consulted: an index with no bits set is zero anyway, and the set is
        /// not cleared when a later update makes the value non-zero. Deriving the value from the bit
        /// slices alone is what `getAllValueSum` and the map conversion already do.
        const UInt64 lookup = static_cast<std::make_unsigned_t<IndexType>>(index);

        const UInt32 total_bit_num = getTotalBitNum();
        if (total_bit_num == 0)
            return 0;

        UInt64 scaled_value = 0;
        for (size_t i = 0; i < total_bit_num; ++i)
        {
            if (getDataArrayAt(i)->rb_contains(lookup))
            {
                scaled_value |= (1ULL << i);
            }
        }
        return scaled_value;
    }

    /// sum(origin_vector(this))
    [[nodiscard]] Float64 getAllValueSum() const
    {
        const UInt32 total_bit_num = getTotalBitNum();
        if (total_bit_num == 0)
            return 0;
        Float64 value = 0;
        WhichDataType which(value_type_id);
        if (which.isUInt())
        {
            for (size_t i = 0; i < total_bit_num; ++i)
            {
                Float64 bit_contribution = std::pow(2.0, int(i) - int(fraction_bit_num));
                value += static_cast<Float64>(getDataArrayAt(i)->size()) * bit_contribution;
            }
        }
        else if (which.isInt() || which.isFloat())
        {
            Int64 sign_bit_index = total_bit_num - 1;

            Roaring negative_indexes;
            negative_indexes.rb_or(*getDataArrayAt(sign_bit_index));

            /// Handle positive indexes
            for (size_t i = 0; i < total_bit_num - 1; ++i)
            {
                Float64 bit_contribution = std::pow(2.0, int(i) - int(fraction_bit_num));

                Roaring positive_indexes;
                positive_indexes.rb_or(*getDataArrayAt(i));

                positive_indexes.rb_andnot(negative_indexes);
                value += static_cast<Float64>(positive_indexes.size()) * bit_contribution;
            }

            /// Handle negative indexes
            Roaring cin;
            cin.rb_or(negative_indexes);

            for (size_t i = 0; i < total_bit_num; ++i)
            {
                Float64 bit_contribution = std::pow(2.0, int(i) - int(fraction_bit_num));
                Roaring augend;
                augend.rb_or(negative_indexes);
                augend.rb_andnot(*getDataArrayAt(i));

                Roaring sum;
                sum.rb_or(augend);
                sum.rb_xor(cin);

                value -= static_cast<Float64>(sum.size()) * bit_contribution;

                cin.rb_and(augend);
            }
        }
        else
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported value type for getAllValueSum()");
        }
        return value;
    }

    /// return the number of unique indexes in the vector whose value is exist
    [[nodiscard]] UInt64 getCardinality() const
    {
        Roaring total_bm;
        const UInt32 total_bit_num = getTotalBitNum();
        for (size_t i = 0; i < total_bit_num; ++i)
        {
            total_bm.rb_or(*getDataArrayAt(i));
        }
        total_bm.rb_or(*zero_indexes);
        return total_bm.size();
    }


    /** The first half of `toIndexValueMap` of `BSINumericIndexedVector`: the fixed-point value of every index, ordered by the index.
     * The values of a signed type are extended with the sign to 64 bits.
     */
    void toIndexScaledValueMap(MapWithMemoryTracking<IndexType, UInt64> & index2value) const
    {
        const UInt32 total_bit_num = getTotalBitNum();
        WhichDataType which(value_type_id);
        if ((which.isUInt() or which.isInt()) and fraction_bit_num > 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "fraction_bit_num should be zero when value type is Int/UInt");

        PaddedPODArray<IndexType> zero_indexes_array;
        zero_indexes->rb_to_array(zero_indexes_array);

        for (size_t i = 0; i < zero_indexes_array.size(); ++i)
        {
            index2value[zero_indexes_array[i]] = 0;
        }

        for (size_t i = 0; i < total_bit_num; ++i)
        {
            PaddedPODArray<IndexType> indexes;
            getDataArrayAt(i)->rb_to_array(indexes);
            for (size_t j = 0; j < indexes.size(); ++j)
            {
                index2value[indexes[j]] |= (1ULL << i);
            }
        }
        if (which.isInt() || which.isFloat())
        {
            Roaring neg_idx_bm;
            if (total_bit_num > 0)
            {
                neg_idx_bm.rb_or(*getDataArrayAt(total_bit_num - 1));
            }
            PaddedPODArray<IndexType> neg_idx_array;
            neg_idx_bm.rb_to_array(neg_idx_array);
            for (size_t i = total_bit_num; i < 64; ++i)
            {
                for (auto index : neg_idx_array)
                {
                    index2value[index] |= (1ULL << i);
                }
            }
        }
        else if (!which.isUInt())
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported value type for toIndexValueMap()");
        }
    }

    void read(DB::ReadBuffer & in)
    {
        readBinaryLittleEndian(integer_bit_num, in);
        readBinaryLittleEndian(fraction_bit_num, in);

        zero_indexes = std::make_shared<Roaring>();
        UInt8 is_zero_indexes_empty = 0;
        readBinary(is_zero_indexes_empty, in);
        if (is_zero_indexes_empty == 0)
        {
            zero_indexes->read(in);
        }

        const UInt32 total_bit_num = getTotalBitNum();
        data_array.clear();
        for (size_t i = 0; i < total_bit_num; ++i)
        {
            data_array.push_back(std::make_shared<Roaring>());
        }

        for (size_t i = 0; i < total_bit_num; ++i)
        {
            UInt8 is_empty = 0;
            readBinary(is_empty, in);
            if (is_empty == 1)
                continue;
            else if (is_empty != 0)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown value of is_empty: {}", toString(is_empty));
            getDataArrayAt(i)->read(in);
        }
    }

    void write(DB::WriteBuffer & out) const
    {
        writeBinaryLittleEndian(integer_bit_num, out);
        writeBinaryLittleEndian(fraction_bit_num, out);

        UInt8 is_zero_indexes_empty = 0;
        if (zero_indexes->size() == 0)
            is_zero_indexes_empty = 1;
        writeBinary(is_zero_indexes_empty, out);
        if (is_zero_indexes_empty == 0)
            zero_indexes->write(out);

        const UInt32 total_bit_num = getTotalBitNum();
        for (size_t i = 0; i < total_bit_num; ++i)
        {
            UInt8 is_empty = 0;
            if (getDataArrayAt(i)->size() == 0)
                is_empty = 1;
            writeBinary(is_empty, out);
            if (is_empty == 1)
                continue;
            getDataArrayAt(i)->write(out);
        }
    }
};

/// `BSINumericIndexedVector` is the vector of values of the type `VT`: it has the methods that take or return a value.
/// They convert the value to or from the fixed-point representation, and the rest is done by `BSINumericIndexedVectorBase`.
template <typename IT, typename VT>
class BSINumericIndexedVector : public BSINumericIndexedVectorBase<IT>
{
public:
    using IndexType = IT;
    using ValueType = VT;

private:
    using Base = BSINumericIndexedVectorBase<IT>;
    using Roaring = typename Base::Roaring;

    /// The only way NaN and Inf values can enter BSI is if user adds them as they cannot appear in BSI by any permitted operation.
    /// Do not allow user to do this as it achieves nothing and is very likely by mistake.
    constexpr inline static void checkValidValue(const ValueType & value)
    {
        if constexpr (std::is_floating_point_v<ValueType>)
        {
            if (isnan(value))
                throw Exception(ErrorCodes::INCORRECT_DATA, "NumericIndexedVector does not support NaN");
            if (isinf(value))
                throw Exception(ErrorCodes::INCORRECT_DATA, "NumericIndexedVector does not support Inf");
        }
    }

public:
    /// The methods below have the same names as the methods of the base class for two vectors.
    using Base::pointwiseAdd;
    using Base::pointwiseSubtract;
    using Base::pointwiseRawBinaryOperate;
    using Base::pointwiseMultiply;
    using Base::pointwiseDivide;
    using Base::pointwiseEqual;
    using Base::pointwiseNotEqual;
    using Base::pointwiseLess;
    using Base::pointwiseLessEqual;
    using Base::pointwiseGreater;
    using Base::pointwiseGreaterEqual;

    BSINumericIndexedVector()
        : Base(TypeToTypeIndex<ValueType>)
    {
    }

    [[nodiscard]] std::string shortDebugString() const
    {
        return this->shortDebugStringImpl(demangle(typeid(ValueType).name()));
    }

    /**
     * Initialize the BSINumericIndexedVector from another BSINumericIndexedVector and a value.
     * The result vector's index is the same as source vector rhs and set all indexes to a specific value.
     */
    void initializeFromVectorAndValue(const BSINumericIndexedVector & rhs, ValueType value)
    {
        checkValidValue(value);

        if (value == 0)
        {
            this->initialize(rhs.integer_bit_num, rhs.fraction_bit_num);
            this->setZeroForAllIndexesOf(rhs);
            return;
        }

        const UInt32 new_fraction_bit_num = scalarFractionBitNum(rhs, value);

        /** This converts a floating-point value into a fixed-point representation, then store it in data_array using bit-sliced index.
          * - When value is an UInt/Int, fraction_bit_num is usually set to 0. So when integer_bit_num is set to the number of
          *   storage bits of Int8/Int16/Int32/Int64/UInt8/UInt16/UInt32/UInt64(set integer_bit_num = 8 when value type is UInt8/Int8
          *   and set integer_bit_num = 64 when value type is UInt64/Int64 etc.), the expression of numericIndexedVector is not
          *   limited and overflow will not occur.
          * - When value is a Float32/Float64, fraction_bit_num indicates how many bits are used to represent the decimal, Because the
          *   maximum value of total_bit_num(integer_bit_num + fraction_bit_num) is 64, overflow may occur.
          */
        Int64 scaled_value = 0;
        if constexpr (std::is_same_v<ValueType, UInt64>)
        {
            if (value > std::numeric_limits<Int64>::max())
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Value {} does not fit in Int64. It should, even when using UInt64.", value);
            scaled_value = static_cast<Int64>(value);
        }
        else if constexpr (std::is_floating_point_v<ValueType>)
        {
            UInt64 scaling = 1ULL << new_fraction_bit_num;
            auto scaled = static_cast<Float64>(value * static_cast<ValueType>(scaling));
            /// 2^63 is exactly representable in Float64; Int64 range is [-2^63, 2^63 - 1].
            constexpr Float64 int64_upper = static_cast<Float64>(1ULL << 63);
            if (scaled >= int64_upper || scaled < -int64_upper)
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "Value {} is out of range for BSI with integer_bit_num={} and fraction_bit_num={}",
                    Float64(value),
                    rhs.integer_bit_num,
                    new_fraction_bit_num);
            scaled_value = static_cast<Int64>(value * static_cast<ValueType>(scaling));
        }
        else
        {
            scaled_value = static_cast<Int64>(value * static_cast<UInt64>(1ULL << new_fraction_bit_num));
        }

        /// The scalar keeps all of its integer bits.
        const UInt32 scaled_bit_num = Base::significantBitNum(scaled_value, rhs.isValueTypeSigned());
        const UInt32 new_integer_bit_num = std::min(
            std::max(rhs.integer_bit_num, scaled_bit_num > new_fraction_bit_num ? scaled_bit_num - new_fraction_bit_num : 0),
            Base::capacityIntegerBitNum(rhs.value_type_id, rhs.integer_bit_num, new_fraction_bit_num));
        this->initialize(new_integer_bit_num, new_fraction_bit_num);

        /// A scalar below the precision is a zero, as in the general path of `pointwiseMultiply`.
        if (scaled_value == 0)
            this->setZeroForAllIndexesOf(rhs);
        else
            this->setScaledValueForAllIndexesOf(rhs, scaled_value);
    }

    /// The fraction bits of a scalar operand: those of the vector, except that a floating-point vector without them takes
    /// the ones the scalar needs, as far as they fit next to the integer bits of both.
    static UInt32 scalarFractionBitNum(const BSINumericIndexedVector & lhs, ValueType value)
    {
        if constexpr (std::is_floating_point_v<ValueType>)
        {
            if (lhs.fraction_bit_num != 0)
                return lhs.fraction_bit_num;
            const Float64 integral = std::trunc(static_cast<Float64>(value));
            constexpr Float64 int64_upper = static_cast<Float64>(1ULL << 63);
            if (!(integral < int64_upper && integral >= -int64_upper))
                return 0;
            const UInt32 integer_bits = std::max(lhs.integer_bit_num, Base::significantBitNum(static_cast<Int64>(integral), true));
            const UInt32 max_fraction_bit_num = std::min(Base::MAX_FRACTION_BIT_NUM, Base::MAX_TOTAL_BIT_NUM - integer_bits);
            UInt32 fraction = 0;
            while (fraction < max_fraction_bit_num)
            {
                const Float64 scaled = static_cast<Float64>(value) * static_cast<Float64>(1ULL << fraction);
                if (scaled == std::trunc(scaled))
                    break;
                ++fraction;
            }
            return fraction;
        }
        else
            return lhs.fraction_bit_num;
    }

    /// The scalar that compares with a floating-point vector without fraction bits, whose values are integers, as `value` does:
    /// `v < k` is `v < ceil(k)`, and `v > k` is `v > floor(k)`.
    static ValueType comparisonScalar(const BSINumericIndexedVector & lhs, ValueType value, bool round_up)
    {
        if constexpr (std::is_floating_point_v<ValueType>)
        {
            if (lhs.fraction_bit_num == 0 && value != std::trunc(value))
                return round_up ? std::ceil(value) : std::floor(value);
        }
        return value;
    }

    /** Performs pointwise addition between a vector and a scalar value rhs.
     * The result is stored in the current object. (original_vector(this) += rhs)
     */
    static void pointwiseAdd(const BSINumericIndexedVector & lhs, const ValueType & rhs, BSINumericIndexedVector & res)
    {
        if (rhs == 0)
        {
            res.deepCopyFrom(lhs);
            return;
        }
        BSINumericIndexedVector rhs_vec;
        rhs_vec.initializeFromVectorAndValue(lhs, rhs);
        res.deepCopyFrom(lhs);
        res.pointwiseAddInplace(rhs_vec);
    }

    static void pointwiseSubtract(const BSINumericIndexedVector & lhs, const ValueType & rhs, BSINumericIndexedVector & res)
    {
        if (rhs == 0)
        {
            res.deepCopyFrom(lhs);
            return;
        }
        BSINumericIndexedVector rhs_vec;
        rhs_vec.initializeFromVectorAndValue(lhs, rhs);
        res.deepCopyFrom(lhs);
        res.pointwiseSubtractInplace(rhs_vec);
    }

    /** Performs pointwise multiplication and division of the original vector and a scalar.
     *  res = lhs * rhs(Example: v_res = v * 3; v_res = v / 3).
     */
    static void pointwiseRawBinaryOperate(
        const BSINumericIndexedVector & lhs, const ValueType & rhs, const UInt32 op_code, BSINumericIndexedVector & res)
    {
        if (rhs == 0)
        {
            res.zero_indexes->rb_or(*lhs.getAllIndex());
            return;
        }
        checkValidValue(rhs);

        /// The Float64 conversion below silently clamps to UInt64::max via `float64ToUInt64`.
        /// Reject UInt64 above Int64::max to stay consistent with `initializeFromVectorAndValue`
        /// and the other scalar pointwise ops (see PR #102546).
        if constexpr (std::is_same_v<ValueType, UInt64>)
        {
            if (rhs > std::numeric_limits<Int64>::max())
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Value {} does not fit in Int64. It should, even when using UInt64.", rhs);
        }

        Base::pointwiseRawBinaryOperateWithScalar(lhs, static_cast<Float64>(rhs), op_code, res);
    }

    /** Performs pointwise multiplication of vector and scalar.
     * The result is stored in the res.
     */
    static void pointwiseMultiply(const BSINumericIndexedVector & lhs, const ValueType & rhs, BSINumericIndexedVector & res)
    {
        if (lhs.allValuesEqualOne())
        {
            res.initializeFromVectorAndValue(lhs, rhs);
            return;
        }
        initializeScalarResultAtCapacity(lhs, rhs, res);
        pointwiseRawBinaryOperate(lhs, rhs, Base::multiply_op_code, res);
        res.trimIntegerBits(lhs.integer_bit_num);
    }

    static void initializeScalarResultAtCapacity(const BSINumericIndexedVector & lhs, const ValueType & rhs, BSINumericIndexedVector & res)
    {
        const UInt32 fraction_bit_num = scalarFractionBitNum(lhs, rhs);
        res.initialize(Base::capacityIntegerBitNum(lhs.value_type_id, lhs.integer_bit_num, fraction_bit_num), fraction_bit_num);
    }

    /** Performs pointwise division of vector and scalar.
     * The result is stored in the res.
     */
    static void pointwiseDivide(const BSINumericIndexedVector & lhs, const ValueType & rhs, BSINumericIndexedVector & res)
    {
        if (rhs == 1)
        {
            res.deepCopyFrom(lhs);
            return;
        }
        initializeScalarResultAtCapacity(lhs, rhs, res);
        pointwiseRawBinaryOperate(lhs, rhs, Base::divide_op_code, res);
        res.trimIntegerBits(lhs.integer_bit_num);
    }

    /** Performs pointwise equality comparison between original vector and a scalar value.
     * The returned Roaring Bitmap contains indexes that satisfy:
     *  original_vector(lhs)[index] == rhs. Treat 0 and non-existence differently.
     */
    static std::shared_ptr<Roaring> pointwiseEqual(const BSINumericIndexedVector & lhs, const ValueType & rhs)
    {
        if (rhs == 0)
        {
            std::shared_ptr<Roaring> res_bm = std::make_shared<Roaring>();
            res_bm->rb_or(*lhs.zero_indexes);
            return res_bm;
        }
        checkValidValue(rhs);

        if constexpr (std::is_floating_point_v<ValueType>)
            if (lhs.fraction_bit_num == 0 && rhs != std::trunc(rhs))
                return std::make_shared<Roaring>();

        /// Convert the scalar to the same fixed-point two's complement representation
        /// used by initializeFromVectorAndValue, then compare bit by bit.
        UInt64 scaling = 1ULL << lhs.fraction_bit_num;

        Int64 scaled_value = 0;
        if constexpr (std::is_floating_point_v<ValueType>)
        {
            auto scaled = static_cast<Float64>(rhs * static_cast<ValueType>(scaling));
            /// 2^63 is exactly representable in Float64; Int64 range is [-2^63, 2^63 - 1].
            constexpr Float64 int64_upper = static_cast<Float64>(1ULL << 63);
            if (scaled >= int64_upper || scaled < -int64_upper)
                return std::make_shared<Roaring>(); /// Out of representable range, no element can match.
            scaled_value = static_cast<Int64>(rhs * static_cast<ValueType>(scaling));
        }
        else if constexpr (std::is_same_v<ValueType, UInt64>)
        {
            if (rhs > std::numeric_limits<Int64>::max())
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Value {} does not fit in Int64. It should, even when using UInt64.", rhs);
            scaled_value = static_cast<Int64>(rhs);
        }
        else
        {
            scaled_value = static_cast<Int64>(rhs * scaling);
        }

        return Base::pointwiseEqualToScaledValue(lhs, scaled_value);
    }

    static void pointwiseEqual(const BSINumericIndexedVector & lhs, const ValueType & rhs, BSINumericIndexedVector & res)
    {
        checkValidValue(rhs);
        res.initialize(2, 0);
        res.getDataArrayAt(res.fraction_bit_num)->rb_or(*pointwiseEqual(lhs, rhs));
    }

    /** Performs pointwise inequality comparison between vector and a scalar value.
     * The returned Roaring Bitmap contains indexes that satisfy: original_vector(lhs)[index] != rhs
     */
    static void pointwiseNotEqual(const BSINumericIndexedVector & lhs, const ValueType & rhs, BSINumericIndexedVector & res)
    {
        /// Do not need checkValidValue(rhs) as this is checked within pointwiseEqual
        pointwiseEqual(lhs, rhs, res);
        auto & res_bm = res.getDataArrayAt(res.fraction_bit_num);

        auto lhs_all_indexes = lhs.getAllIndex();
        lhs_all_indexes->rb_andnot(*res_bm);

        res_bm = lhs_all_indexes;
    }

    static std::shared_ptr<Roaring> pointwiseLess(const BSINumericIndexedVector & lhs, const ValueType & rhs)
    {
        BSINumericIndexedVector rhs_vec;
        rhs_vec.initializeFromVectorAndValue(lhs, comparisonScalar(lhs, rhs, /* round_up= */ true));
        return pointwiseLess(lhs, rhs_vec);
    }

    /** Performs pointwise less comparison between vector and a scalar value.
     * The returned Roaring Bitmap contains indexes that satisfy:
     *  original_vector(lhs)[index] < rhs
     */
    static void pointwiseLess(const BSINumericIndexedVector & lhs, const ValueType & rhs, BSINumericIndexedVector & res)
    {
        res.initialize(2, 0);
        auto & res_bm = res.getDataArrayAt(res.fraction_bit_num);
        res_bm = pointwiseLess(lhs, rhs);
    }

    /** Performs pointwise less than or equal comparison between vector and a scalar value.
     * The returned Roaring Bitmap contains indexes that satisfy:
     *  original_vector(lhs)[index] <= rhs
     */
    static void pointwiseLessEqual(const BSINumericIndexedVector & lhs, const ValueType & rhs, BSINumericIndexedVector & res)
    {
        /// Do not need checkValidValue(rhs) as this is checked within pointwiseLess
        auto lt_bm = pointwiseLess(lhs, rhs);
        auto eq_bm = pointwiseEqual(lhs, rhs);

        res.initialize(2, 0);
        auto & res_bm = res.getDataArrayAt(res.fraction_bit_num);
        res_bm->rb_or(*lt_bm);
        res_bm->rb_or(*eq_bm);
    }

    /** Performs pointwise greater than comparison between vector and a scalar value.
     * The returned Roaring Bitmap contains indexes that satisfy:
     *  original_vector(lhs)[index] > rhs
     */
    static void pointwiseGreater(const BSINumericIndexedVector & lhs, const ValueType & rhs, BSINumericIndexedVector & res)
    {
        res.initialize(2, 0);
        auto & res_bm = res.getDataArrayAt(res.fraction_bit_num);

        BSINumericIndexedVector rhs_vec;
        rhs_vec.initializeFromVectorAndValue(lhs, comparisonScalar(lhs, rhs, /* round_up= */ false));
        res_bm = pointwiseLess(rhs_vec, lhs);
    }

    /** Performs pointwise greater than or equal comparison between vector and a scalar value.
     * The returned Roaring Bitmap contains indexes that satisfy:
     *  original_vector(lhs)[index] >= rhs
     */
    static void pointwiseGreaterEqual(const BSINumericIndexedVector & lhs, const ValueType & rhs, BSINumericIndexedVector & res)
    {
        BSINumericIndexedVector rhs_vec;
        rhs_vec.initializeFromVectorAndValue(lhs, comparisonScalar(lhs, rhs, /* round_up= */ false));

        auto gt_bm = pointwiseLess(rhs_vec, lhs);
        auto eq_bm = pointwiseEqual(lhs, rhs);

        res.initialize(2, 0);
        auto & res_bm = res.getDataArrayAt(res.fraction_bit_num);
        res_bm->rb_or(*gt_bm);
        res_bm->rb_or(*eq_bm);
    }

    /// original_vector(this)[index] += value.
    void addValue(IndexType index, ValueType value)
    {
        checkValidValue(value);

        if (value == 0)
        {
            this->addZeroValue(index);
            return;
        }

        /** This converts a floating-point value into a fixed-point representation, then store it in data_array using bit-sliced index.
          * - When value is an UInt/Int, fraction_bit_num is usually set to 0. So when integer_bit_num is set to the number of
          *   storage bits of Int8/Int16/Int32/Int64/UInt8/UInt16/UInt32/UInt64(set integer_bit_num = 8 when value type is UInt8/Int8
          *   and set integer_bit_num = 64 when value type is UInt64/Int64 etc.), the expression of numericIndexedVector is not
          *   limited and overflow will not occur.
          * - When value is a Float32/Float64, fraction_bit_num indicates how many bits are used to represent the decimal, Because the
          *   maximum value of total_bit_num(integer_bit_num + fraction_bit_num) is 64, overflow may occur.
          */

        Int64 scaled_value = 0;
        UInt64 scaling = 1ULL << this->fraction_bit_num;

        /// Check for overflows. (3) With all integer types, value * (1ULL << fraction_bit_num) cannot overflow as fraction_bit_num is
        /// always 0. (1) Overflow can only occur when value is a UInt64 that is out of bounds of Int64. (2) With floating point value, we
        /// are concerned that casting Float(32/64) result will overflow Int64 destination.
        if constexpr (std::is_same_v<ValueType, UInt64>)
        {
            if (value > std::numeric_limits<Int64>::max())
                throw Exception(ErrorCodes::INCORRECT_DATA, "Value {} does not fit in Int64. It should, even when using UInt64.", value);

            scaled_value = static_cast<Int64>(value);
        }
        else if constexpr (std::is_same_v<ValueType, Float32> || std::is_same_v<ValueType, Float64>)
        {
            auto scaled = static_cast<Float64>(value * static_cast<ValueType>(scaling));
            /// 2^63 is exactly representable in Float64; Int64 range is [-2^63, 2^63 - 1].
            constexpr Float64 int64_upper = static_cast<Float64>(1ULL << 63);
            if (scaled >= int64_upper || scaled < -int64_upper)
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "Value {} is out of range for BSI with integer_bit_num={} and fraction_bit_num={}",
                    Float64(value),
                    this->integer_bit_num,
                    this->fraction_bit_num);

            scaled_value = static_cast<Int64>(value * static_cast<ValueType>(scaling));
        }
        else
        {
            scaled_value = static_cast<Int64>(value);
        }

        this->addScaledValue(index, scaled_value);
    }

    /// return origin_vector(this)[index]
    [[nodiscard]] ValueType getValue(IndexType index) const
    {
        if constexpr (std::is_integral_v<ValueType>)
        {
            if (this->fraction_bit_num > 0)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "fraction_bit_num should be zero when value type is Int/UInt");
        }

        UInt64 scaled_value = this->getScaledValue(index);
        if (!this->isValueTypeSigned())
            return static_cast<ValueType>(scaled_value);

        const UInt32 total_bit_num = this->getTotalBitNum();
        if (total_bit_num > 0 && total_bit_num < 64 && ((scaled_value >> (total_bit_num - 1)) & 1))
            scaled_value |= ~0ULL << total_bit_num;

        if (this->fraction_bit_num == 0)
            return static_cast<ValueType>(static_cast<Int64>(scaled_value));
        return static_cast<ValueType>(
            static_cast<Float64>(static_cast<Int64>(scaled_value)) / static_cast<Float64>(1ULL << this->fraction_bit_num));
    }

    /** Converts the internal bit-level representation into an index-to-value mapping.
     * The mapping is then stored into the provided `indexes_pod` and `values_pod` arrays.
     *
     * @param indexes_pod    [out] Array that will be filled with the indexes.
     * @param values_pod     [out] Array that will be filled with the values.
     * @return               The number of unique indexes in the mapping.
     */
    UInt64 toIndexValueMap(PaddedPODArray<IndexType> & indexes_pod, PaddedPODArray<ValueType> & values_pod) const
    {
        MapWithMemoryTracking<IndexType, UInt64> index2value;
        this->toIndexScaledValueMap(index2value);

        if (this->isValueTypeSigned())
        {
            for (auto & [index, value] : index2value)
            {
                indexes_pod.emplace_back(index);
                if (this->fraction_bit_num == 0)
                {
                    values_pod.emplace_back(static_cast<ValueType>(static_cast<Int64>(value)));
                }
                else
                {
                    values_pod.emplace_back(
                        static_cast<ValueType>(
                            static_cast<Float64>(static_cast<Int64>(value)) / static_cast<Float64>(1ULL << this->fraction_bit_num)));
                }
            }
        }
        else
        {
            for (auto & [index, value] : index2value)
            {
                indexes_pod.emplace_back(index);
                values_pod.emplace_back(static_cast<ValueType>(value));
            }
        }
        return index2value.size();
    }
};

}
