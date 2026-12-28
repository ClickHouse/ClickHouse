#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Core/Settings.h>
#include <Core/callOnTypeIndex.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/getLeastSupertype.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context.h>
#include <Interpreters/castColumn.h>

#include <Common/VectorWithMemoryTracking.h>
#include <base/arithmeticOverflow.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace Setting
{
    extern const SettingsBool use_variant_as_common_type;
    extern const SettingsBool allow_lossy_numeric_supertype;
    extern const SettingsBool use_variant_as_common_type_for_tuple_elements;
}

/// array(c1, c2, ...) - create an array.
class FunctionArray final : public IFunction
{
public:
    static constexpr auto name = "array";

    explicit FunctionArray(
        bool use_variant_as_common_type_ = false,
        bool allow_lossy_numeric_supertype_ = false,
        bool use_variant_as_common_type_for_tuple_elements_ = true)
        : use_variant_as_common_type(use_variant_as_common_type_)
        , allow_lossy_numeric_supertype(allow_lossy_numeric_supertype_)
        , use_variant_as_common_type_for_tuple_elements(use_variant_as_common_type_for_tuple_elements_)
    {}

    static FunctionPtr create(ContextPtr context)
    {
        const auto & settings = context->getSettingsRef();
        return std::make_shared<FunctionArray>(
            settings[Setting::use_variant_as_common_type],
            settings[Setting::allow_lossy_numeric_supertype],
            settings[Setting::use_variant_as_common_type_for_tuple_elements]);
    }

    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    /// array(..., Nothing, ...) -> Array(..., Nothing, ...)
    [[nodiscard]] bool useDefaultImplementationForNothing() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }

    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }

    /// `array(x1, x2, ..., xN)` — N=0 yields `Array(Nothing)` (empty array literal);
    /// non-empty yields `Array(leastSupertype{,OrVariant}(x1, ..., xN))`. The
    /// `leastSupertypeOrVariant` branch is selected when `use_variant_as_common_type`
    /// is enabled (the default).
    [[nodiscard]] String getSignatureString() const override
    {
        /// The zero-arg overload can't be folded into the variadic form: with
        /// `[T1], ...` the "skip optional" branch leaves `T1` unbound and the
        /// return expression `leastSupertype(T1, ...)` fails as "T1 was not
        /// captured." Keep the two alternatives separate.
        if (use_variant_as_common_type)
            return "() -> Array(Nothing) OR (T1, ...) -> Array(leastSupertypeOrVariant(T1, ...))";
        return "() -> Array(Nothing) OR (T1, ...) -> Array(leastSupertype(T1, ...))";
    }

    /// The declarative signature cannot express `allow_lossy_numeric_supertype` (the `leastSupertype`
    /// type-function always uses the strict mode) or a disabled `use_variant_as_common_type_for_tuple_elements`, so in those
    /// modes compute the common type explicitly, mirroring the legacy implementation. Otherwise the signature stays authoritative.
    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        if (!allow_lossy_numeric_supertype && (!use_variant_as_common_type || use_variant_as_common_type_for_tuple_elements))
            return IFunction::getReturnTypeImpl(arguments);

        DataTypes types;
        types.reserve(arguments.size());
        for (const auto & arg : arguments)
            types.push_back(arg.type);
        return getReturnTypeImpl(types);
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        if (use_variant_as_common_type)
            return make_intrusive<DataTypeArray>(
                getLeastSupertypeOrVariant(arguments, allow_lossy_numeric_supertype, use_variant_as_common_type_for_tuple_elements));

        return make_intrusive<DataTypeArray>(getLeastSupertype(arguments, allow_lossy_numeric_supertype));
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        const size_t num_elements = arguments.size();

        if (num_elements == 0)
        {
            /// We should return constant empty array.
            return result_type->createColumnConstWithDefaultValue(input_rows_count);
        }

        const DataTypePtr & elem_type = static_cast<const DataTypeArray &>(*result_type).getNestedType();

        /** If part of columns have not same type as common type of all elements of array,
            *  then convert them to common type.
            * If part of columns are constants,
            *  then convert them to full columns.
            */

        CastColumnToType cast_to_elem_type(elem_type);

        Columns columns_holder(num_elements);
        ColumnRawPtrs column_ptrs(num_elements);
        for (size_t i = 0; i < num_elements; ++i)
        {
            const auto & arg = arguments[i];

            ColumnPtr preprocessed_column = arg.column;

            if (!arg.type->equals(*elem_type))
                preprocessed_column = cast_to_elem_type(arg);
            else if (!haveSameAggregateStateVersions(*arg.type, *elem_type))
                preprocessed_column = relabelAggregateStateVersions(preprocessed_column, elem_type);

            preprocessed_column = preprocessed_column->convertToFullColumnIfConst();

            columns_holder[i] = std::move(preprocessed_column);
            column_ptrs[i] = columns_holder[i].get();
        }

        /// Fill the nested column and the offsets, and only then create the result array.
        auto out_data_column = elem_type->createColumn();
        auto out_offsets_column = ColumnArray::ColumnOffsets::create();
        IColumn & out_data = *out_data_column;
        IColumn::Offsets & out_offsets = out_offsets_column->getData();

        /// Fill out_offsets
        out_offsets.resize_exact(input_rows_count);
        IColumn::Offset current_offset = 0;
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            current_offset += num_elements;
            out_offsets[i] = current_offset;
        }

        /// Fill out_data
        out_data.reserve(input_rows_count * num_elements);
        if (num_elements == 1)
            out_data.insertRangeFrom(*column_ptrs[0], 0, input_rows_count);
        else
            execute(column_ptrs, out_data, input_rows_count);
        return ColumnArray::create(std::move(out_data_column), std::move(out_offsets_column));
    }

private:
    bool execute(const ColumnRawPtrs & columns, IColumn & out_data, size_t input_rows_count) const
    {
        return executeNumber<UInt8>(columns, out_data, input_rows_count) || executeNumber<UInt16>(columns, out_data, input_rows_count)
            || executeNumber<UInt32>(columns, out_data, input_rows_count) || executeNumber<UInt64>(columns, out_data, input_rows_count)
            || executeNumber<UInt128>(columns, out_data, input_rows_count) || executeNumber<UInt256>(columns, out_data, input_rows_count)
            || executeNumber<Int8>(columns, out_data, input_rows_count) || executeNumber<Int16>(columns, out_data, input_rows_count)
            || executeNumber<Int32>(columns, out_data, input_rows_count) || executeNumber<Int64>(columns, out_data, input_rows_count)
            || executeNumber<Int128>(columns, out_data, input_rows_count) || executeNumber<Int256>(columns, out_data, input_rows_count)
            || executeNumber<Float32>(columns, out_data, input_rows_count) || executeNumber<Float64>(columns, out_data, input_rows_count)
            || executeNumber<Decimal32>(columns, out_data, input_rows_count)
            || executeNumber<Decimal64>(columns, out_data, input_rows_count)
            || executeNumber<Decimal128>(columns, out_data, input_rows_count)
            || executeNumber<Decimal256>(columns, out_data, input_rows_count)
            || executeNumber<Decimal512>(columns, out_data, input_rows_count)
            || executeNumber<DateTime64>(columns, out_data, input_rows_count) || executeString(columns, out_data, input_rows_count)
            || executeNullable(columns, out_data, input_rows_count) || executeTuple(columns, out_data, input_rows_count)
            || executeFixedString(columns, out_data, input_rows_count) || executeGeneric(columns, out_data, input_rows_count);
    }

    template <typename T>
    bool executeNumber(const ColumnRawPtrs & columns, IColumn & out_data, size_t input_rows_count) const
    {
        using Container = ColumnVectorOrDecimal<T>::Container;
        using ContainerView = ColumnVectorOrDecimal<T>::ContainerView;
        VectorWithMemoryTracking<ContainerView> containers;
        containers.reserve(columns.size());
        for (const IColumn * column : columns)
        {
            const ColumnVectorOrDecimal<T> * concrete_column = checkAndGetColumn<ColumnVectorOrDecimal<T>>(column);
            if (!concrete_column)
                return false;

            containers.push_back(concrete_column->getData());
        }

        ColumnVectorOrDecimal<T> & concrete_out_data = assert_cast<ColumnVectorOrDecimal<T> &>(out_data);
        Container & out_container = concrete_out_data.getData();
        out_container.resize_exact(columns.size() * input_rows_count);

        /// `containers` has an element for every column, so the loop below indexes it without checks.
        const ContainerView * containers_data = containers.data();
        for (size_t row_i = 0; row_i < input_rows_count; ++row_i)
        {
            const size_t base = row_i * columns.size();
            /// At x86-64-v3 the loop and SLP vectorizers widen the per-column scatter into AVX2 gathers / packed stores
            /// for typical small `columns.size()` (1-4), which regresses array literal construction by 10-20% vs scalar
            /// stores. Disabling unrolling and vectorization keeps the simple per-element copy.
#if defined(__clang__) && defined(__AVX2__)
#pragma clang loop unroll(disable) vectorize(disable)
#endif
            for (size_t col_i = 0; col_i < columns.size(); ++col_i)
                out_container[base + col_i] = containers_data[col_i][row_i];
        }
        return true;
    }

    bool executeString(const ColumnRawPtrs & columns, IColumn & out_data, size_t input_rows_count) const
    {
        size_t total_bytes = 0;
        VectorWithMemoryTracking<const ColumnString *> concrete_columns(columns.size(), nullptr);
        for (size_t i = 0; i < columns.size(); ++i)
        {
            const ColumnString * concrete_column = checkAndGetColumn<ColumnString>(columns[i]);
            if (!concrete_column)
                return false;

            total_bytes += concrete_column->getChars().size();
            concrete_columns[i] = concrete_column;
        }

        ColumnString & concrete_out_data = assert_cast<ColumnString &>(out_data);
        auto & out_chars = concrete_out_data.getChars();
        auto & out_offsets = concrete_out_data.getOffsets();
        out_chars.resize_exact(total_bytes);
        out_offsets.resize_exact(input_rows_count * columns.size());

        size_t cur_out_offset = 0;
        const ColumnString * const * concrete_columns_data = concrete_columns.data();
        for (size_t row_i = 0; row_i < input_rows_count; ++row_i)
        {
            const size_t base = row_i * columns.size();
            for (size_t col_i = 0; col_i < columns.size(); ++col_i)
            {
                std::string_view ref = concrete_columns_data[col_i]->getDataAt(row_i);
                memcpySmallAllowReadWriteOverflow15(&out_chars[cur_out_offset], ref.data(), ref.size());
                cur_out_offset += ref.size();
                out_offsets[base + col_i] = cur_out_offset;
            }
        }
        return true;
    }

    bool executeFixedString(const ColumnRawPtrs & columns, IColumn & out_data, size_t input_rows_count) const
    {
        VectorWithMemoryTracking<const ColumnFixedString *> concrete_columns(columns.size(), nullptr);
        for (size_t i = 0; i < columns.size(); ++i)
        {
            const ColumnFixedString * concrete_column = checkAndGetColumn<ColumnFixedString>(columns[i]);
            if (!concrete_column)
                return false;

            concrete_columns[i] = concrete_column;
        }

        ColumnFixedString & concrete_out_data = assert_cast<ColumnFixedString &>(out_data);
        auto & out_chars = concrete_out_data.getChars();

        const size_t n = concrete_out_data.getN();
        size_t total_bytes = n * columns.size() * input_rows_count;
        out_chars.resize_exact(total_bytes);

        size_t curr_out_offset = 0;
        const ColumnFixedString * const * concrete_columns_data = concrete_columns.data();
        for (size_t row_i = 0; row_i < input_rows_count; ++row_i)
        {
            for (size_t col_i = 0; col_i < columns.size(); ++col_i)
            {
                std::string_view ref = concrete_columns_data[col_i]->getDataAt(row_i);
                memcpySmallAllowReadWriteOverflow15(&out_chars[curr_out_offset], ref.data(), n);
                curr_out_offset += n;
            }
        }
        return true;
    }

    template <typename T>
    static bool executeArrayNumber(const ColumnRawPtrs & columns, ColumnArray & out_array, size_t input_rows_count)
    {
        using ColVecType = ColumnVectorOrDecimal<T>;
        using ContainerView = ColVecType::ContainerView;
        size_t result_size = 0;
        if (common::mulOverflow(columns.size(), input_rows_count, result_size))
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too many nested arrays to construct an array");
        VectorWithMemoryTracking<ContainerView> values;
        VectorWithMemoryTracking<IColumn::OffsetsView> offsets;
        values.reserve(columns.size());
        offsets.reserve(columns.size());
        size_t total_values = 0;
        for (size_t i = 0; i < columns.size(); ++i)
        {
            const auto * array = checkAndGetColumn<ColumnArray>(columns[i]);
            if (!array)
                return false;
            const auto * data = checkAndGetColumn<ColVecType>(&array->getData());
            if (!data)
                return false;

            values.push_back(data->getData());
            offsets.push_back(array->getOffsets());
            if (input_rows_count && common::addOverflow(total_values, static_cast<size_t>(offsets[i][input_rows_count - 1]), total_values))
                throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too many nested elements to construct an array");
        }

        chassert(out_array.empty());
        auto & result = assert_cast<ColVecType &>(out_array.getData()).getData();
        auto & result_offsets = out_array.getOffsets();
        result.resize_exact(total_values);
        result_offsets.resize_exact(result_size);
        size_t position = 0;
        const ContainerView * values_data = values.data();
        const IColumn::OffsetsView * offsets_data = offsets.data();
        for (size_t row = 0; row < input_rows_count; ++row)
        {
            for (size_t column = 0; column < columns.size(); ++column)
            {
                const size_t start = offsets_data[column][static_cast<ssize_t>(row) - 1];
                const size_t length = offsets_data[column][row] - start;
                if (length == 1)
                    result[position] = values_data[column][start];
                else if (length)
                    memcpy(result.data() + position, values_data[column].data() + start, length * sizeof(T));
                position += length;
                result_offsets[row * columns.size() + column] = position;
            }
        }
        chassert(position == total_values);
        return true;
    }

    static bool executeNumericArrays(const ColumnRawPtrs & columns, ColumnArray & out_array, size_t input_rows_count)
    {
        auto execute_number = [&]<typename Types>(Types)
        {
            using T = typename Types::RightType;
            return executeArrayNumber<T>(columns, out_array, input_rows_count);
        };
        return callOnBasicType<void, true, true, true, true>(out_array.getData().getDataType(), execute_number);
    }

    bool executeNullable(const ColumnRawPtrs & columns, IColumn & out_data, size_t input_rows_count) const
    {
        VectorWithMemoryTracking<std::optional<NullMapView>> null_maps(columns.size(), std::nullopt);
        ColumnRawPtrs nested_columns(columns.size(), nullptr);
        bool has_null_map = false;
        for (size_t i = 0; i < columns.size(); ++i)
        {
            const ColumnNullable * concrete_column = checkAndGetColumn<ColumnNullable>(columns[i]);
            if (!concrete_column)
                return false;

            null_maps[i] = concrete_column->tryGetNullMapData();
            has_null_map |= null_maps[i].has_value();
            nested_columns[i] = &concrete_column->getNestedColumn();
        }

        ColumnNullable & concrete_out_data = assert_cast<ColumnNullable &>(out_data);
        if (!has_null_map && !concrete_out_data.hasNullMap())
        {
            execute(nested_columns, concrete_out_data.getNestedColumnNoMaterialize(), input_rows_count);
            return true;
        }

        auto & out_null_map = concrete_out_data.getNullMapData();
        auto & out_nested_column = concrete_out_data.getNestedColumn();
        const size_t prev_size = out_null_map.size();
        out_null_map.resize_exact(prev_size + columns.size() * input_rows_count);
        UInt8 * out_null_map_pos = out_null_map.data() + prev_size;
        for (size_t row_i = 0; row_i < input_rows_count; ++row_i)
            for (size_t col_i = 0; col_i < columns.size(); ++col_i)
            {
                *out_null_map_pos = null_maps[col_i] ? (*null_maps[col_i])[row_i] : 0;
                ++out_null_map_pos;
            }
        execute(nested_columns, out_nested_column, input_rows_count);
        return true;
    }

    bool executeTuple(const ColumnRawPtrs & columns, IColumn & out_data, size_t input_rows_count) const
    {
        ColumnTuple * concrete_out_data = typeid_cast<ColumnTuple *>(&out_data);
        if (!concrete_out_data)
            return false;

        const size_t tuple_size = concrete_out_data->tupleSize();
        if (tuple_size == 0)
        {
            /// Tuple() has no subcolumns to fill. Create `columns.size()` elements per row to match array offsets
            out_data.insertManyDefaults(columns.size() * input_rows_count);
        }
        else
        {
            for (size_t i = 0; i < tuple_size; ++i)
            {
                ColumnRawPtrs elem_columns(columns.size(), nullptr);
                for (size_t j = 0; j < columns.size(); ++j)
                {
                    const ColumnTuple * concrete_column = assert_cast<const ColumnTuple *>(columns[j]);
                    elem_columns[j] = &concrete_column->getColumn(i);
                }
                execute(elem_columns, concrete_out_data->getColumn(i), input_rows_count);
            }
        }
        return true;
    }

    bool executeGeneric(const ColumnRawPtrs & columns, IColumn & out_data, size_t input_rows_count) const
    {
        if (executeArrays(columns, out_data, input_rows_count))
            return true;

        for (size_t i = 0; i < input_rows_count; ++i)
            for (const auto * column : columns)
                out_data.insertFrom(*column, i);
        return true;
    }

    /// Elements that are arrays: fill the offsets directly and copy the nested data by ranges, with one virtual
    /// call per element instead of two (`ColumnArray::insertFrom` and the `insertRangeFrom` of its data).
    static bool executeArrays(const ColumnRawPtrs & columns, IColumn & out_data, size_t input_rows_count)
    {
        auto * out_array = typeid_cast<ColumnArray *>(&out_data);
        if (!out_array)
            return false;

        VectorWithMemoryTracking<const ColumnArray *> arrays;
        arrays.reserve(columns.size());
        for (const auto * column : columns)
        {
            const auto * array = typeid_cast<const ColumnArray *>(column);
            if (!array)
                return false;
            arrays.push_back(array);
        }

        auto & out_offsets = out_array->getOffsets();
        auto & out_nested = out_array->getData();
        out_offsets.reserve(out_offsets.size() + input_rows_count * arrays.size());

        VectorWithMemoryTracking<const ColumnArray::Offset *> arrays_offsets(arrays.size());
        for (size_t k = 0; k < arrays.size(); ++k)
            arrays_offsets[k] = arrays[k]->getOffsets().data();

        /// When only one argument has elements, the nested column of the result consists of all its elements in order.
        const ColumnArray * only_array_with_elements = nullptr;
        size_t arrays_with_elements = 0;
        for (const auto * array : arrays)
        {
            if (!array->getData().empty())
            {
                ++arrays_with_elements;
                only_array_with_elements = array;
            }
        }

        if (arrays_with_elements == 1 && out_nested.empty())
        {
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                for (const auto * offsets : arrays_offsets)
                    out_offsets.push_back(out_offsets.back() + offsets[i] - offsets[ssize_t(i) - 1]);
            }
            out_array->getDataPtr() = only_array_with_elements->getDataPtr();
            return true;
        }

        if (executeNumericArrays(columns, *out_array, input_rows_count))
            return true;

        /// Above this average number of bytes per array, the elements are copied with one `insertRangeFrom` per array: its
        /// virtual call is cheap compared with the copy, and it does not fill the result with defaults first.
        static constexpr size_t max_average_bytes_to_copy_raw = 128;
        size_t source_elements = 0;
        for (const auto * array : arrays)
            if (common::addOverflow(source_elements, array->getData().size(), source_elements))
                throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too many nested elements to construct an array");

        if (out_nested.isFixedAndContiguous()
            && source_elements * out_nested.sizeOfValueIfFixed() <= input_rows_count * arrays.size() * max_average_bytes_to_copy_raw)
        {
            const size_t value_size = out_nested.sizeOfValueIfFixed();
            VectorWithMemoryTracking<const char *> sources(arrays.size());
            for (size_t k = 0; k < arrays.size(); ++k)
                sources[k] = arrays[k]->getData().getRawData().data();

            const size_t old_size = out_nested.size();
            out_nested.insertManyDefaults(source_elements);
            char * out = const_cast<char *>(out_nested.getRawData().data()) + old_size * value_size;
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                for (size_t k = 0; k < arrays.size(); ++k)
                {
                    const auto * offsets = arrays_offsets[k];
                    const size_t offset = offsets[ssize_t(i) - 1];
                    const size_t bytes = (offsets[i] - offset) * value_size;
                    memcpy(out, sources[k] + offset * value_size, bytes);
                    out += bytes;
                    out_offsets.push_back(out_offsets.back() + offsets[i] - offset);
                }
            }
            return true;
        }

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            for (size_t k = 0; k < arrays.size(); ++k)
            {
                const auto * offsets = arrays_offsets[k];
                const size_t offset = offsets[ssize_t(i) - 1];
                const size_t size = offsets[i] - offset;
                out_nested.insertRangeFrom(arrays[k]->getData(), offset, size);
                out_offsets.push_back(out_offsets.back() + size);
            }
        }
        return true;
    }


    [[nodiscard]] String getName() const override
    {
        return name;
    }

    bool use_variant_as_common_type = false;
    bool allow_lossy_numeric_supertype = false;
    bool use_variant_as_common_type_for_tuple_elements = true;
};


REGISTER_FUNCTION(Array)
{
    FunctionDocumentation::Description description = R"(
Creates an array from the function arguments.

The arguments can be constants or columns. If their types have no common supertype, the result is an array of `Variant` when `use_variant_as_common_type` is enabled (the default), and an exception is thrown otherwise.
Without arguments it returns an empty array of type `Array(Nothing)`. To create an empty array of another type, use the `emptyArray*` functions.

Use the `[ ]` operator for the same functionality.
    )";
    FunctionDocumentation::Syntax syntax = "array([x1, x2, ..., xN])";
    FunctionDocumentation::Arguments arguments = {
        {"x1", "Value of any type T. If only this argument is provided, the array will be of type `Array(T)`."},
        {"[, x2, ..., xN]", "Additional N values sharing a common supertype with `x1`"},
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns an array, where 'T' is the smallest common type out of the passed arguments.", {"Array(T)"}};
    FunctionDocumentation::Examples examples = {{"Valid usage", R"(
SELECT array(toInt32(1), toUInt16(2), toInt8(3)) AS a, toTypeName(a)
    )",
    R"(
┌─a───────┬─toTypeName(a)─┐
│ [1,2,3] │ Array(Int32)  │
└─────────┴───────────────┘
    )"},
    {"Arguments without a common supertype", R"(
SELECT array(toInt32(5), toDateTime('1998-06-16'), toInt8(5)) AS a, toTypeName(a)
    )",
R"(
┌─a───────────────────────────┬─toTypeName(a)─────────────────────────┐
│ [5,'1998-06-16 00:00:00',5] │ Array(Variant(DateTime, Int32, Int8)) │
└─────────────────────────────┴───────────────────────────────────────┘
    )"}};
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Array;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionArray>(documentation);
}

}
