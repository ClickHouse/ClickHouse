#include <Functions/IFunction.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeNullable.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Interpreters/CancellationBudget.h>
#include <Common/ColumnsHashing/Hash128ManyRows.h>
#include <Common/HashTable/ClearableHashSet.h>
#include <Common/assert_cast.h>

#include <algorithm>
#include <optional>


namespace DB
{

/// Find different elements in an array.
class FunctionArrayDistinct final : public IFunction
{
public:
    static constexpr auto name = "arrayDistinct";

    static FunctionPtr create(ContextPtr)
    {
        return std::make_shared<FunctionArrayDistinct>();
    }

    [[nodiscard]] String getName() const override
    {
        return name;
    }

    [[nodiscard]] bool isVariadic() const override { return false; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] String getSignatureString() const override { return "(Array(T)) -> Array(removeNullable(T))"; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override;

private:
    /// Initially allocate a piece of memory for 512 elements. NOTE: This is just a guess.
    static constexpr size_t INITIAL_SIZE_DEGREE = 9;

    template <typename T>
    static bool executeNumber(
        const IColumn & src_data,
        ColumnArray::OffsetsView src_offsets,
        IColumn & res_data_col,
        ColumnArray::Offsets & res_offsets,
        const ColumnNullable * nullable_col);

    /// `NO_INLINE` to keep the loop's register allocation independent of the caller.
    template <typename T, bool has_null_map>
    NO_INLINE static void executeNumberImpl(
        const T * values,
        const UInt8 * null_map,
        ColumnArray::OffsetsView src_offsets,
        PaddedPODArray<T> & res_data,
        ColumnArray::Offsets & res_offsets);

    static bool executeString(
        const IColumn & src_data,
        ColumnArray::OffsetsView src_offsets,
        IColumn & res_data_col,
        ColumnArray::Offsets & res_offsets,
        const ColumnNullable * nullable_col);

    static void executeHashed(
        const IColumn & src_data,
        ColumnArray::OffsetsView src_offsets,
        IColumn & res_data_col,
        ColumnArray::Offsets & res_offsets,
        const ColumnNullable * nullable_col);
};


ColumnPtr FunctionArrayDistinct::executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t /*input_rows_count*/) const
{
    ColumnPtr array_ptr = arguments[0].column;
    const ColumnArray & array = checkAndGetColumn<ColumnArray>(*array_ptr);

    const auto & return_type = result_type;

    auto res_ptr = return_type->createColumn();
    ColumnArray & res = assert_cast<ColumnArray &>(*res_ptr);

    const IColumn & src_data = array.getData();
    ColumnArray::OffsetsView offsets = array.getOffsets();

    IColumn & res_data = res.getData();
    ColumnArray::Offsets & res_offsets = res.getOffsets();

    const ColumnNullable * nullable_col = checkAndGetColumn<ColumnNullable>(&src_data);

    const IColumn * inner_col = nullptr;

    if (nullable_col)
    {
        inner_col = &nullable_col->getNestedColumn();
    }
    else
    {
        inner_col = &src_data;
    }

    if (!(executeNumber<UInt8>(*inner_col, offsets, res_data, res_offsets, nullable_col)
        || executeNumber<UInt16>(*inner_col, offsets, res_data, res_offsets, nullable_col)
        || executeNumber<UInt32>(*inner_col, offsets, res_data, res_offsets, nullable_col)
        || executeNumber<UInt64>(*inner_col, offsets, res_data, res_offsets, nullable_col)
        || executeNumber<Int8>(*inner_col, offsets, res_data, res_offsets, nullable_col)
        || executeNumber<Int16>(*inner_col, offsets, res_data, res_offsets, nullable_col)
        || executeNumber<Int32>(*inner_col, offsets, res_data, res_offsets, nullable_col)
        || executeNumber<Int64>(*inner_col, offsets, res_data, res_offsets, nullable_col)
        || executeNumber<Float32>(*inner_col, offsets, res_data, res_offsets, nullable_col)
        || executeNumber<Float64>(*inner_col, offsets, res_data, res_offsets, nullable_col)
        || executeNumber<Decimal32>(*inner_col, offsets, res_data, res_offsets, nullable_col)
        || executeNumber<Decimal64>(*inner_col, offsets, res_data, res_offsets, nullable_col)
        || executeNumber<Decimal128>(*inner_col, offsets, res_data, res_offsets, nullable_col)
        || executeNumber<Decimal256>(*inner_col, offsets, res_data, res_offsets, nullable_col)
        || executeString(*inner_col, offsets, res_data, res_offsets, nullable_col)))
        executeHashed(*inner_col, offsets, res_data, res_offsets, nullable_col);

    return res_ptr;
}

template <typename T>
bool FunctionArrayDistinct::executeNumber(
    const IColumn & src_data,
    ColumnArray::OffsetsView src_offsets,
    IColumn & res_data_col,
    ColumnArray::Offsets & res_offsets,
    const ColumnNullable * nullable_col)
{
    using ColVecType = ColumnVectorOrDecimal<T>;

    const ColVecType * src_data_concrete = checkAndGetColumn<ColVecType>(&src_data);

    if (!src_data_concrete)
    {
        return false;
    }

    const T * values = src_data_concrete->getData().data();
    PaddedPODArray<T> & res_data = typeid_cast<ColVecType &>(res_data_col).getData();

    if (nullable_col)
        executeNumberImpl<T, true>(values, nullable_col->getNullMapData().data(), src_offsets, res_data, res_offsets);
    else
        executeNumberImpl<T, false>(values, nullptr, src_offsets, res_data, res_offsets);
    return true;
}

template <typename T, bool has_null_map>
void FunctionArrayDistinct::executeNumberImpl(
    const T * values,
    const UInt8 * null_map,
    ColumnArray::OffsetsView src_offsets,
    PaddedPODArray<T> & res_data,
    ColumnArray::Offsets & res_offsets)
{
    using Set = ClearableHashSetWithStackMemory<T, DefaultHash<T>,
        INITIAL_SIZE_DEGREE>;

    Set set;

    const std::function<void()> check_cancellation = makeCancellationCheck(name);
    CancellationBudget budget(check_cancellation);
    constexpr size_t units_per_element = 1 + sizeof(T) / CancellationBudget::bytes_per_unit;
    constexpr size_t elements_per_chunk = (CancellationBudget::units_per_check + units_per_element - 1) / units_per_element;

    ColumnArray::Offset prev_src_offset = 0;
    ColumnArray::Offset res_offset = 0;

    for (auto curr_src_offset : src_offsets)
    {
        set.clear();

        /// A whole array is processed inside one call, so the query is checked between chunks of its elements, not inside the loop over them.
        for (ColumnArray::Offset chunk_begin = prev_src_offset; chunk_begin < curr_src_offset;)
        {
            const ColumnArray::Offset chunk_end = std::min<ColumnArray::Offset>(curr_src_offset, chunk_begin + elements_per_chunk);
            for (ColumnArray::Offset j = chunk_begin; j < chunk_end; ++j)
            {
                if constexpr (has_null_map)
                    if (null_map[j])
                        continue;

                if (set.insert(values[j]).second)
                    res_data.emplace_back(values[j]);
            }
            budget.chargeUnits((chunk_end - chunk_begin) * units_per_element);
            chunk_begin = chunk_end;
        }

        res_offset += set.size();
        res_offsets.emplace_back(res_offset);

        prev_src_offset = curr_src_offset;
    }
}

bool FunctionArrayDistinct::executeString(
    const IColumn & src_data,
    ColumnArray::OffsetsView src_offsets,
    IColumn & res_data_col,
    ColumnArray::Offsets & res_offsets,
    const ColumnNullable * nullable_col)
{
    const ColumnString * src_data_concrete = checkAndGetColumn<ColumnString>(&src_data);

    if (!src_data_concrete)
        return false;

    ColumnString & res_data_column_string = typeid_cast<ColumnString &>(res_data_col);

    using Set = ClearableHashSetWithStackMemory<std::string_view, StringViewHash,
        INITIAL_SIZE_DEGREE>;

    std::optional<PaddedSpan<const UInt8>> src_null_map;

    if (nullable_col)
        src_null_map = nullable_col->getNullMapData();

    Set set;

    const std::function<void()> check_cancellation = makeCancellationCheck(name);
    CancellationBudget budget(check_cancellation);
    const size_t bytes_per_element = src_data_concrete->byteSize() / std::max<size_t>(1, src_data_concrete->size());
    const size_t units_per_element = 1 + bytes_per_element / CancellationBudget::bytes_per_unit;
    const size_t elements_per_chunk = (CancellationBudget::units_per_check + units_per_element - 1) / units_per_element;

    ColumnArray::Offset prev_src_offset = 0;
    ColumnArray::Offset res_offset = 0;

    for (auto curr_src_offset : src_offsets)
    {
        set.clear();

        for (ColumnArray::Offset chunk_begin = prev_src_offset; chunk_begin < curr_src_offset;)
        {
            const ColumnArray::Offset chunk_end = std::min<ColumnArray::Offset>(curr_src_offset, chunk_begin + elements_per_chunk);
            for (ColumnArray::Offset j = chunk_begin; j < chunk_end; ++j)
            {
                if (nullable_col && (*src_null_map)[j])
                    continue;

                std::string_view str_ref = src_data_concrete->getDataAt(j);

                if (set.insert(str_ref).second)
                    res_data_column_string.insertData(str_ref.data(), str_ref.size());
            }
            budget.chargeUnits((chunk_end - chunk_begin) * units_per_element);
            chunk_begin = chunk_end;
        }

        res_offset += set.size();
        res_offsets.emplace_back(res_offset);

        prev_src_offset = curr_src_offset;
    }
    return true;
}

void FunctionArrayDistinct::executeHashed(
    const IColumn & src_data,
    ColumnArray::OffsetsView src_offsets,
    IColumn & res_data_col,
    ColumnArray::Offsets & res_offsets,
    const ColumnNullable * nullable_col)
{
    using Set = ClearableHashSetWithStackMemory<UInt128, UInt128TrivialHash,
        INITIAL_SIZE_DEGREE>;

    std::optional<PaddedSpan<const UInt8>> src_null_map;

    if (nullable_col)
        src_null_map = nullable_col->getNullMapData();

    Set set;
    ColumnsHashing::Hash128InOrder hashes({&src_data}, src_data.size(), src_null_map ? src_null_map->data() : nullptr);

    const std::function<void()> check_cancellation = makeCancellationCheck(name);
    CancellationBudget budget(check_cancellation);
    const size_t bytes_per_element = src_data.byteSize() / std::max<size_t>(1, src_data.size());
    const size_t units_per_element = 1 + bytes_per_element / CancellationBudget::bytes_per_unit;
    const size_t elements_per_chunk = (CancellationBudget::units_per_check + units_per_element - 1) / units_per_element;

    ColumnArray::Offset prev_src_offset = 0;
    ColumnArray::Offset res_offset = 0;

    for (auto curr_src_offset : src_offsets)
    {
        set.clear();

        for (ColumnArray::Offset chunk_begin = prev_src_offset; chunk_begin < curr_src_offset;)
        {
            const ColumnArray::Offset chunk_end = std::min<ColumnArray::Offset>(curr_src_offset, chunk_begin + elements_per_chunk);
            for (ColumnArray::Offset j = chunk_begin; j < chunk_end; ++j)
            {
                if (nullable_col && (*src_null_map)[j])
                    continue;

                const auto hash = hashes.get(j);

                if (set.insert(hash).second)
                    res_data_col.insertFrom(src_data, j);
            }
            budget.chargeUnits((chunk_end - chunk_begin) * units_per_element);
            chunk_begin = chunk_end;
        }

        res_offset += set.size();
        res_offsets.emplace_back(res_offset);

        prev_src_offset = curr_src_offset;
    }
}


REGISTER_FUNCTION(ArrayDistinct)
{
    FunctionDocumentation::Description description = "Returns an array containing only the distinct elements of an array.";
    FunctionDocumentation::Syntax syntax = "arrayDistinct(arr)";
    FunctionDocumentation::Arguments argument = {
        {"arr", "Array for which to extract distinct elements.", {"Array(T)"}},
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns an array containing the distinct elements", {"Array(T)"}};
    FunctionDocumentation::Examples examples = {{"Usage example", "SELECT arrayDistinct([1, 2, 2, 3, 1]);", "[1,2,3]"}};
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Array;
    FunctionDocumentation documentation = {description, syntax, argument, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionArrayDistinct>(documentation);
}

}
