#include <Functions/IFunction.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/getMostSubtype.h>
#include <DataTypes/getLeastSupertype.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsCommon.h>
#include <Common/Arena.h>
#include <Common/HashTable/ClearableHashMap.h>
#include <Common/assert_cast.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/range.h>
#include <base/sort.h>
#include <base/TypeLists.h>
#include <Interpreters/castColumn.h>
#include <IO/ReadBufferFromString.h>

#include <algorithm>
#include <bit>
#include <optional>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

enum class ArraySetMode { Intersect, Union, SymmetricDifference };

class FunctionArrayIntersect final : public IFunction
{
public:
    FunctionArrayIntersect(const char * name_, ArraySetMode mode_, ContextPtr context)
        : function_name(name_)
        , mode(mode_)
        , not_equals_func(FunctionFactory::instance().get("notEquals", context))
    {
    }

    static FunctionPtr create(const char * name, ArraySetMode mode, ContextPtr context)
    {
        return std::make_shared<FunctionArrayIntersect>(name, mode, std::move(context));
    }

    [[nodiscard]] String getName() const override { return function_name; }

    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    /// `arrayIntersect` uses `mostSubtype` to narrow the element types so that
    /// the same value can fit in every input array. `arrayUnion` and
    /// `arraySymmetricDifference` widen instead via `leastSupertype`.
    /// The signature is documentation-only: `arrayUnion` additionally rejects mixing
    /// `Decimal` with non-`Decimal` elements, which `leastSupertype` accepts, so both
    /// entry points resolve through the handwritten `getReturnTypeImpl` below.
    [[nodiscard]] String getSignatureString() const override
    {
        if (mode == ArraySetMode::Intersect)
            return "(Array(T), ...) -> Array(mostSubtype(T, ...))";
        return "(Array(T), ...) -> Array(leastSupertype(T, ...))";
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override;

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        DataTypes types;
        types.reserve(arguments.size());
        for (const auto & argument : arguments)
            types.push_back(argument.type);
        return getReturnTypeImpl(types);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override;

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

private:
    const char * function_name;
    const ArraySetMode mode;
    FunctionOverloadResolverPtr not_equals_func;

    /// Initially allocate a piece of memory for 64 elements. NOTE: This is just a guess.
    static constexpr size_t INITIAL_SIZE_DEGREE = 6;

    /// With fewer rows, `executeIntersectWithConstants` can be slower if the arrays have many common values.
    static constexpr size_t min_rows_to_intersect_constants_once = 8;

    struct UnpackedArrays
    {
        size_t base_rows = 0;

        /// Follows the declared return type, not the arguments: some cast paths make every
        /// argument `Nullable` even when the declaration is not, and an intersection that has a
        /// not `Nullable` argument cannot contain `NULL`.
        bool nullable_result = false;

        struct UnpackedArray
        {
            bool is_const = false;
            bool is_nullable = false;
            /// Empty if the elements are not `Nullable` or have no NULLs.
            std::optional<NullMapView> null_map;
            std::optional<NullMapView> overflow_mask;
            std::optional<ColumnArray::ColumnOffsets::ContainerView> offsets;
            const IColumn * nested_column = nullptr;

        };

        VectorWithMemoryTracking<UnpackedArray> args;
        Columns column_holders;

        UnpackedArrays() = default;
    };

    /// Cast column to data_type removing nullable if data_type hasn't.
    /// It's expected that column can represent data_type after removing some NullMap's.
    [[nodiscard]] ColumnPtr castRemoveNullable(const ColumnPtr & column, const DataTypePtr & data_type) const;

    struct CastArgumentsResult
    {
        ColumnsWithTypeAndName initial;
        ColumnsWithTypeAndName cast;
    };

    static CastArgumentsResult castColumns(const ColumnsWithTypeAndName & arguments,
                                           const DataTypePtr & return_type, const DataTypePtr & return_type_with_nulls);
    UnpackedArrays prepareArrays(const ColumnsWithTypeAndName & columns, ColumnsWithTypeAndName & initial_columns) const;

    template <typename Map, typename ColumnType, bool is_numeric_column>
    static ColumnPtr execute(const UnpackedArrays & arrays, MutableColumnPtr result_data, ArraySetMode mode);

    template <typename Map, typename ColumnType, bool is_numeric_column>
    static ColumnPtr executeIntersectWithConstants(const UnpackedArrays & arrays, MutableColumnPtr result_data);

    template <typename Map, typename ColumnType, bool is_numeric_column>
    static void insertElement(typename Map::LookupResult pair, size_t & result_offset, ColumnType & result_data, NullMap & null_map, bool use_null_map);

    struct NumberExecutor
    {
        const UnpackedArrays & arrays;
        const DataTypePtr & data_type;
        ColumnPtr & result;
        ArraySetMode mode;

        NumberExecutor(const UnpackedArrays & arrays_, const DataTypePtr & data_type_, ColumnPtr & result_, ArraySetMode mode_)
            : arrays(arrays_), data_type(data_type_), result(result_), mode(mode_) {}

        template <class T>
        void operator()(TypeList<T>);
    };

    struct DecimalExecutor
    {
        const UnpackedArrays & arrays;
        const DataTypePtr & data_type;
        ColumnPtr & result;
        ArraySetMode mode;

        DecimalExecutor(const UnpackedArrays & arrays_, const DataTypePtr & data_type_, ColumnPtr & result_, ArraySetMode mode_)
            : arrays(arrays_), data_type(data_type_), result(result_), mode(mode_) {}

        template <class T>
        void operator()(TypeList<T>);
    };
};

DataTypePtr FunctionArrayIntersect::getReturnTypeImpl(const DataTypes & arguments) const
{
    DataTypes nested_types;
    nested_types.reserve(arguments.size());

    bool has_nothing = false;
    bool has_only_null = false;
    DataTypePtr has_decimal_type = nullptr;
    DataTypePtr has_non_decimal_type = nullptr;

    if (arguments.empty())
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} requires at least one argument.", getName());

    for (auto i : collections::range(0, arguments.size()))
    {
        const auto * array_type = typeid_cast<const DataTypeArray *>(arguments[i].get());
        if (!array_type)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                            "Argument {} for function {} must be an array but it has type {}.",
                            i, getName(), arguments[i]->getName());

        const auto & nested_type = array_type->getNestedType();

        if (typeid_cast<const DataTypeNothing *>(nested_type.get()))
        {
            if (mode == ArraySetMode::Intersect)
            {
                has_nothing = true;
                break;
            }
        }
        else if (mode == ArraySetMode::Intersect && nested_type->onlyNull())
        {
            /// An array of `NULL`s, such as the literal `[NULL]`, holds no value to narrow the common type with.
            has_only_null = true;
        }
        else
        {
            nested_types.push_back(nested_type);

            /// Throw exception if have a decimal and another type (e.g int/date type)
            /// This is the same behavior as the arrayIntersect and notEquals functions
            /// This case is not covered by getLeastSupertype() and results in crashing the program if left out
            if (mode == ArraySetMode::Union)
            {
                if (WhichDataType(nested_type).isDecimal())
                    has_decimal_type = nested_type;
                else
                    has_non_decimal_type = nested_type;

                if (has_non_decimal_type && has_decimal_type)
                    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal types of arguments for function {}: {} and {}.",
                                    getName(), has_non_decimal_type->getName(), has_decimal_type);
            }
        }
    }

    DataTypePtr result_type;

    // If any DataTypeNothing in ArrayModeIntersect or all arrays are DataTypeNothing
    if (has_nothing || (nested_types.empty() && !has_only_null))
        result_type = make_intrusive<DataTypeNothing>();
    else if (mode == ArraySetMode::Intersect)
    {
        if (nested_types.empty())
            result_type = makeNullable(make_intrusive<DataTypeNothing>());
        else
            result_type = getMostSubtype(nested_types, true);

        /// Only `NULL` can be common with an array of `NULL`s, and the other arguments' common type may not hold it.
        if (has_only_null && !canContainNull(*result_type))
            result_type = make_intrusive<DataTypeNothing>();
    }
    else
        result_type = getLeastSupertype(nested_types);

    return make_intrusive<DataTypeArray>(result_type);
}

ColumnPtr FunctionArrayIntersect::castRemoveNullable(const ColumnPtr & column, const DataTypePtr & data_type) const
{
    if (const auto * column_nullable = checkAndGetColumn<ColumnNullable>(column.get()))
    {
        const auto * nullable_type = checkAndGetDataType<DataTypeNullable>(data_type.get());
        const auto & nested = column_nullable->getNestedColumnPtr();
        if (nullable_type)
        {
            auto cast_column = castRemoveNullable(nested, nullable_type->getNestedType());
            return ColumnNullable::create(cast_column, column_nullable->tryGetNullMapColumnPtr());
        }
        return castRemoveNullable(nested, data_type);
    }
    if (const auto * column_array = checkAndGetColumn<ColumnArray>(column.get()))
    {
        const auto * array_type = checkAndGetDataType<DataTypeArray>(data_type.get());
        if (!array_type)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Cannot cast array column to column with type {} in function {}",
                data_type->getName(),
                getName());

        auto cast_column = castRemoveNullable(column_array->getDataPtr(), array_type->getNestedType());
        return ColumnArray::create(cast_column, column_array->getOffsetsPtr());
    }
    if (const auto * column_tuple = checkAndGetColumn<ColumnTuple>(column.get()))
    {
        const auto * tuple_type = checkAndGetDataType<DataTypeTuple>(data_type.get());

        if (!tuple_type)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "Cannot cast tuple column to type {} in function {}", data_type->getName(), getName());

        auto columns_number = column_tuple->tupleSize();

        /// Empty tuple
        if (columns_number == 0)
            return column;

        Columns columns(columns_number);

        const auto & types = tuple_type->getElements();

        for (auto i : collections::range(0, columns_number))
        {
            columns[i] = castRemoveNullable(column_tuple->getColumnPtr(i), types[i]);
        }
        return ColumnTuple::create(columns);
    }

    return column;
}

FunctionArrayIntersect::CastArgumentsResult FunctionArrayIntersect::castColumns(
    const ColumnsWithTypeAndName & arguments, const DataTypePtr & return_type, const DataTypePtr & return_type_with_nulls)
{
    size_t num_args = arguments.size();
    ColumnsWithTypeAndName initial_columns(num_args);
    ColumnsWithTypeAndName cast_columns(num_args);

    const auto * type_array = checkAndGetDataType<DataTypeArray>(return_type.get());
    const auto & type_nested = type_array->getNestedType();
    auto type_not_nullable_nested = removeNullable(type_nested);

    const bool is_numeric_or_string =
        isNumber(type_not_nullable_nested)
        || isDate(type_not_nullable_nested)
        || isDateTime(type_not_nullable_nested)
        || isDateTime64(type_not_nullable_nested)
        || isStringOrFixedString(type_not_nullable_nested);

    DataTypePtr nullable_return_type;

    if (is_numeric_or_string)
    {
        auto type_nullable_nested = makeNullable(removeSimpleAggregateFunction(type_nested));
        nullable_return_type = make_intrusive<DataTypeArray>(type_nullable_nested);
    }

    const bool nested_is_nullable = type_nested->isNullable();

    for (size_t i = 0; i < num_args; ++i)
    {
        const ColumnWithTypeAndName & arg = arguments[i];
        initial_columns[i] = arg;
        cast_columns[i] = arg;
        auto & column = cast_columns[i];

        if (is_numeric_or_string)
        {
            /// Cast to Array(T) or Array(Nullable(T)).
            if (nested_is_nullable)
            {
                if (!arg.type->equals(*return_type))
                {
                    column.column = castColumn(arg, return_type);
                    column.type = return_type;
                }
            }
            else
            {
                if (!arg.type->equals(*return_type) && !arg.type->equals(*nullable_return_type))
                {
                    /// If result has array type Array(T) still cast Array(Nullable(U)) to Array(Nullable(T))
                    ///  because cannot cast Nullable(T) to T.
                    if (static_cast<const DataTypeArray &>(*arg.type).getNestedType()->isNullable())
                    {
                        column.column = castColumn(arg, nullable_return_type);
                        column.type = nullable_return_type;
                    }
                    else
                    {
                        column.column = castColumn(arg, return_type);
                        column.type = return_type;
                    }
                }
            }
        }
        else
        {
            /// return_type_with_nulls is the most common subtype with possible nullable parts.
            if (!arg.type->equals(*return_type_with_nulls))
            {
                column.column = castColumn(arg, return_type_with_nulls);
                column.type = return_type_with_nulls;
            }
        }
    }

    return {.initial = initial_columns, .cast = cast_columns};
}

static ColumnPtr callFunctionNotEquals(ColumnWithTypeAndName first, ColumnWithTypeAndName second, const FunctionOverloadResolverPtr & not_equals_func)
{
    ColumnsWithTypeAndName args{std::move(first), std::move(second)};
    auto eq_func = not_equals_func->build(args);
    return eq_func->execute(args, eq_func->getResultType(), args.front().column->size(), /* dry_run = */ false);
}

static bool isIntegerOrDate(const DataTypePtr & type)
{
    return isInteger(type) || isDate(type) || isDateTime(type) || isDateTime64(type);
}

static ColumnPtr getOverflowMask(
    const IColumn & cast, const DataTypePtr & cast_type, const IColumn & initial, const DataTypePtr & initial_type,
    const FunctionOverloadResolverPtr & not_equals_func)
{
    if (cast_type->getName() == initial_type->getName())
        return nullptr;

    /// `equals` ignores custom names, but a cast of `UInt8` to `Bool` turns 2 into `true`, also in a `Map` or `JSON`.
    if (cast_type->equals(*initial_type))
    {
        auto mask = ColumnUInt8::create(cast.size());
        auto & mask_data = mask->getData();
        for (size_t row = 0; row < cast.size(); ++row)
            mask_data[row] = cast.compareAt(row, row, initial, /* nan_direction_hint = */ 1) != 0;
        return mask;
    }

    const auto * cast_nullable = typeid_cast<const ColumnNullable *>(&cast);
    const auto * initial_nullable = typeid_cast<const ColumnNullable *>(&initial);
    if (cast_nullable || initial_nullable)
    {
        const IColumn & cast_nested = cast_nullable ? cast_nullable->getNestedColumn() : cast;
        const IColumn & initial_nested = initial_nullable ? initial_nullable->getNestedColumn() : initial;
        const auto cast_nested_type = removeNullable(cast_type);
        const auto initial_nested_type = removeNullable(initial_type);
        if (cast_nested_type->getName() == initial_nested_type->getName())
            return nullptr;

        /// The cast can replace the value under a NULL with the default one (an array in it becomes empty),
        /// so only the rows that are not NULL on either side are compared.
        IColumn::Filter not_null(cast.size(), 1);
        for (const auto * nullable : {cast_nullable, initial_nullable})
        {
            const auto null_map = nullable ? nullable->tryGetNullMapData() : std::nullopt;
            if (!null_map)
                continue;
            for (size_t i = 0; i < not_null.size(); ++i)
                if ((*null_map)[i])
                    not_null[i] = 0;
        }
        const size_t rows_without_nulls = countBytesInFilter(not_null);
        if (rows_without_nulls == not_null.size())
            return getOverflowMask(cast_nested, cast_nested_type, initial_nested, initial_nested_type, not_equals_func);

        ColumnPtr nested_mask = getOverflowMask(
            *cast_nested.filter(not_null, rows_without_nulls), cast_nested_type,
            *initial_nested.filter(not_null, rows_without_nulls), initial_nested_type,
            not_equals_func);
        if (!nested_mask)
            return nullptr;

        auto mask = IColumn::mutate(std::move(nested_mask));
        mask->expand(not_null, /* inverted = */ false);
        return mask;
    }

    const auto * cast_tuple = typeid_cast<const ColumnTuple *>(&cast);
    const auto * initial_tuple = typeid_cast<const ColumnTuple *>(&initial);
    if (cast_tuple && initial_tuple)
    {
        const auto & cast_elements = typeid_cast<const DataTypeTuple &>(*cast_type).getElements();
        const auto & initial_elements = typeid_cast<const DataTypeTuple &>(*initial_type).getElements();
        MutableColumnPtr mask;
        for (size_t i = 0; i < cast_elements.size(); ++i)
        {
            ColumnPtr element_mask = getOverflowMask(
                cast_tuple->getColumn(i), cast_elements[i], initial_tuple->getColumn(i), initial_elements[i], not_equals_func);
            if (!element_mask)
                continue;
            if (!mask)
            {
                mask = IColumn::mutate(std::move(element_mask));
                continue;
            }
            auto & mask_data = typeid_cast<ColumnUInt8 &>(*mask).getData();
            const auto & element_mask_data = typeid_cast<const ColumnUInt8 &>(*element_mask).getData();
            for (size_t row = 0; row < mask_data.size(); ++row)
                mask_data[row] |= element_mask_data[row];
        }
        return mask;
    }

    const auto * cast_array = typeid_cast<const ColumnArray *>(&cast);
    const auto * initial_array = typeid_cast<const ColumnArray *>(&initial);
    if (cast_array && initial_array)
    {
        ColumnPtr nested_mask = getOverflowMask(
            cast_array->getData(), typeid_cast<const DataTypeArray &>(*cast_type).getNestedType(),
            initial_array->getData(), typeid_cast<const DataTypeArray &>(*initial_type).getNestedType(),
            not_equals_func);
        if (!nested_mask)
            return nullptr;

        const auto & nested_mask_data = typeid_cast<const ColumnUInt8 &>(*nested_mask).getData();
        const auto & offsets = cast_array->getOffsets();
        auto mask = ColumnUInt8::create(offsets.size(), static_cast<UInt8>(0));
        auto & mask_data = mask->getData();
        for (size_t row = 0; row < offsets.size(); ++row)
            for (size_t i = offsets[static_cast<ssize_t>(row) - 1]; i < offsets[row]; ++i)
                mask_data[row] |= nested_mask_data[i];
        return mask;
    }

    if (!isIntegerOrDate(initial_type))
        return nullptr;

    return removeNullable(
        callFunctionNotEquals({cast.getPtr(), cast_type, ""}, {initial.getPtr(), initial_type, ""}, not_equals_func));
}

FunctionArrayIntersect::UnpackedArrays FunctionArrayIntersect::prepareArrays(
    const ColumnsWithTypeAndName & columns, ColumnsWithTypeAndName & initial_columns) const
{
    UnpackedArrays arrays;

    size_t columns_number = columns.size();
    arrays.args.resize(columns_number);

    bool all_const = true;

    for (size_t i = 0; i < columns_number; ++i)
    {
        auto & arg = arrays.args[i];
        const auto * argument_column = columns[i].column.get();
        const auto * initial_column = initial_columns[i].column.get();

        if (const auto * argument_column_const = typeid_cast<const ColumnConst *>(argument_column))
        {
            arg.is_const = true;
            argument_column = argument_column_const->getDataColumnPtr().get();
            initial_column = typeid_cast<const ColumnConst &>(*initial_column).getDataColumnPtr().get();
        }

        if (const auto * argument_column_array = typeid_cast<const ColumnArray *>(argument_column))
        {
            if (!arg.is_const)
                all_const = false;

            arg.offsets = argument_column_array->getOffsets();
            arg.nested_column = &argument_column_array->getData();

            initial_column = &typeid_cast<const ColumnArray &>(*initial_column).getData();
            const IColumn & initial_elements = *initial_column;

            if (const auto * column_nullable = typeid_cast<const ColumnNullable *>(arg.nested_column))
            {
                arg.is_nullable = true;
                arg.null_map = column_nullable->tryGetNullMapData();
                arg.nested_column = &column_nullable->getNestedColumn();
            }

            /// The cast column can be not `Nullable` while this one is: a `Dynamic` common element type cannot be.
            if (initial_column->isNullable())
                initial_column = &typeid_cast<const ColumnNullable &>(*initial_column).getNestedColumn();

            /// In case the column was cast, we need to create an overflow mask for integer types.
            if (arg.nested_column != initial_column)
            {
                const auto init_element_type = typeid_cast<const DataTypeArray &>(*removeNullable(initial_columns[i].type)).getNestedType();
                const auto cast_element_type = typeid_cast<const DataTypeArray &>(*removeNullable(columns[i].type)).getNestedType();

                /// `arrayUnion` and `arraySymmetricDifference` compare only integer and date elements.
                if (mode != ArraySetMode::Intersect && !isIntegerOrDate(removeNullable(init_element_type)))
                    continue;

                if (auto overflow_mask = getOverflowMask(
                        argument_column_array->getData(), cast_element_type, initial_elements, init_element_type, not_equals_func))
                {
                    arg.overflow_mask = typeid_cast<const ColumnUInt8 &>(*overflow_mask).getData();
                    arrays.column_holders.emplace_back(std::move(overflow_mask));
                }
            }
        }
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Arguments for function {} must be arrays.", getName());
    }

    if (all_const)
    {
        arrays.base_rows = arrays.args.front().offsets->size();
    }
    else
    {
        for (size_t i = 0; i < columns_number; ++i)
        {
            if (arrays.args[i].is_const)
                continue;

            size_t rows = arrays.args[i].offsets->size();
            if (arrays.base_rows == 0 && rows > 0)
                arrays.base_rows = rows;
            else if (arrays.base_rows != rows)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Non-const array columns in function {} should have the same number of rows", getName());
        }
    }

    return arrays;
}

ColumnPtr FunctionArrayIntersect::executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const
{
    const auto * return_type_array = checkAndGetDataType<DataTypeArray>(result_type.get());

    if (!return_type_array)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Return type for function {} must be array.", getName());

    const auto & nested_return_type = return_type_array->getNestedType();

    if (typeid_cast<const DataTypeNothing *>(nested_return_type.get()))
        return result_type->createColumnConstWithDefaultValue(input_rows_count);

    auto num_args = arguments.size();
    DataTypes data_types;
    data_types.reserve(num_args);
    for (size_t i = 0; i < num_args; ++i)
    {
        /// Skip arrays of `NULL`s as `getReturnTypeImpl` does, unless the result is one.
        if (mode == ArraySetMode::Intersect && !nested_return_type->onlyNull()
            && typeid_cast<const DataTypeArray &>(*arguments[i].type).getNestedType()->onlyNull())
            continue;
        data_types.push_back(arguments[i].type);
    }

    DataTypePtr return_type_with_nulls;
    if (mode == ArraySetMode::Intersect)
        return_type_with_nulls = getMostSubtype(data_types, true, true);
    else
        return_type_with_nulls = getLeastSupertype(data_types);

    auto cast_columns = castColumns(arguments, result_type, return_type_with_nulls);

    UnpackedArrays arrays = prepareArrays(cast_columns.cast, cast_columns.initial);
    arrays.nullable_result = nested_return_type->isNullable();

    ColumnPtr result_column;
    auto not_nullable_nested_return_type = removeNullable(nested_return_type);
    TypeListUtils::forEach(TypeListIntAndFloat{}, NumberExecutor(arrays, not_nullable_nested_return_type, result_column, mode));
    TypeListUtils::forEach(TypeListDecimal{}, DecimalExecutor(arrays, not_nullable_nested_return_type, result_column, mode));

    using DateMap = ClearableHashMapWithStackMemory<DataTypeDate::FieldType,
        size_t, DefaultHash<DataTypeDate::FieldType>, INITIAL_SIZE_DEGREE>;

    using Date32Map = ClearableHashMapWithStackMemory<DataTypeDate32::FieldType,
    size_t, DefaultHash<DataTypeDate32::FieldType>, INITIAL_SIZE_DEGREE>;

    using DateTimeMap = ClearableHashMapWithStackMemory<
        DataTypeDateTime::FieldType, size_t,
        DefaultHash<DataTypeDateTime::FieldType>, INITIAL_SIZE_DEGREE>;

    using StringMap = ClearableHashMapWithStackMemory<std::string_view, size_t,
        StringViewHash, INITIAL_SIZE_DEGREE>;

    if (!result_column)
    {
        auto column = not_nullable_nested_return_type->createColumn();
        WhichDataType which(not_nullable_nested_return_type);

        if (which.isDate())
            result_column = execute<DateMap, ColumnVector<DataTypeDate::FieldType>, true>(arrays, std::move(column), mode);
        else if (which.isDate32())
            result_column = execute<Date32Map, ColumnVector<DataTypeDate32::FieldType>, true>(arrays, std::move(column), mode);
        else if (which.isDateTime())
            result_column = execute<DateTimeMap, ColumnVector<DataTypeDateTime::FieldType>, true>(arrays, std::move(column), mode);
        else if (which.isString())
            result_column = execute<StringMap, ColumnString, false>(arrays, std::move(column), mode);
        else if (which.isFixedString())
            result_column = execute<StringMap, ColumnFixedString, false>(arrays, std::move(column), mode);
        else
        {
            column = removeNullable(assert_cast<const DataTypeArray &>(*return_type_with_nulls).getNestedType())->createColumn();
            result_column = castRemoveNullable(execute<StringMap, IColumn, false>(arrays, std::move(column), mode), result_type);
        }
    }

    return result_column;
}

template <class T>
void FunctionArrayIntersect::NumberExecutor::operator()(TypeList<T>)
{
    using Container = ClearableHashMapWithStackMemory<T, size_t, DefaultHash<T>,
        INITIAL_SIZE_DEGREE>;

    if (!result && typeid_cast<const DataTypeNumber<T> *>(data_type.get()))
        result = execute<Container, ColumnVector<T>, true>(arrays, ColumnVector<T>::create(), mode);
}

template <class T>
void FunctionArrayIntersect::DecimalExecutor::operator()(TypeList<T>)
{
    using Container = ClearableHashMapWithStackMemory<T, size_t, DefaultHash<T>,
        INITIAL_SIZE_DEGREE>;

    if (!result)
        if (auto * decimal = typeid_cast<const DataTypeDecimal<T> *>(data_type.get()))
            result = execute<Container, ColumnDecimal<T>, true>(arrays, ColumnDecimal<T>::create(0, decimal->getScale()), mode);
}

/// Returns the counter for `key`, inserting a zero one when `insert` is set and the key is not there
/// yet. Returns nullptr when the key is absent and must not be inserted.
template <bool insert, typename Map>
static ALWAYS_INLINE typename Map::mapped_type * findOrInsert(Map & map, const typename Map::key_type & key)
{
    if constexpr (insert)
        return &map[key];
    else
    {
        typename Map::LookupResult it = map.find(key);
        return it ? &it->getMapped() : nullptr;
    }
}

/// The same for a key that had to be serialized into `arena` first.
/// A key that the map does not take would stay resident until the arena is reclaimed at the row
/// boundary - which would make the memory grow with every looked up argument, not just with the
/// argument that seeds the map. Roll such a key back right away: on the lookup-only path, and on
/// the filling path when the key was already there.
template <bool insert, typename Map>
static ALWAYS_INLINE typename Map::mapped_type * findOrInsertSerialized(Map & map, Arena & arena, std::string_view key)
{
    if constexpr (insert)
    {
        typename Map::LookupResult it = nullptr;
        bool inserted = false;
        map.emplace(key, it, inserted);
        if (inserted)
            new (reinterpret_cast<void *>(&it->getMapped())) typename Map::mapped_type();
        else
            arena.rollback(key.size());
        return &it->getMapped();
    }
    else
    {
        typename Map::LookupResult it = map.find(key);
        arena.rollback(key.size());
        return it ? &it->getMapped() : nullptr;
    }
}

/// The intersection of the constant arguments is the same in every row, so it is calculated once per block.
/// Its values are numbered in the order of the first constant argument, and the rows only look up these numbers.
template <typename Map, typename ColumnType, bool is_numeric_column>
ColumnPtr FunctionArrayIntersect::executeIntersectWithConstants(const UnpackedArrays & arrays, MutableColumnPtr result_data_ptr)
{
    struct Argument
    {
        const UnpackedArrays::UnpackedArray * array;
        const ColumnType * column;
        size_t total_elements;
    };

    VectorWithMemoryTracking<Argument> const_args;
    VectorWithMemoryTracking<Argument> non_const_args;
    for (const auto & array : arrays.args)
    {
        const ColumnType * column = nullptr;
        if constexpr (std::is_same_v<ColumnType, IColumn>)
            column = array.nested_column;
        else
            column = checkAndGetColumn<ColumnType>(array.nested_column);

        if (!column)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected array type for function arrayIntersect");

        (array.is_const ? const_args : non_const_args).push_back({&array, column, array.offsets->back()});
    }

    std::ranges::stable_sort(non_const_args, {}, &Argument::total_elements);

    Arena arena;
    Map map;

    auto process_elements = [&]<bool fill_map>(const Argument & arg, size_t begin, size_t end, auto && on_null, auto && on_value)
    {
        const ColumnType * column = arg.column;
        const std::optional<NullMapView> null_map = arg.array->null_map;
        const std::optional<NullMapView> overflow_mask = arg.array->overflow_mask;

        /// The compiler does not lift the mask checks out of the loop.
        auto process = [&]<bool has_masks>()
        {
            for (size_t i = begin; i < end; ++i)
            {
                if constexpr (has_masks)
                {
                    if (null_map && (*null_map)[i])
                    {
                        on_null(i);
                        continue;
                    }

                    if (overflow_mask && (*overflow_mask)[i])
                        continue;
                }

                typename Map::mapped_type * value = nullptr;
                if constexpr (is_numeric_column)
                    value = findOrInsert<fill_map>(map, column->getElement(i));
                else if constexpr (std::is_same_v<ColumnType, ColumnString> || std::is_same_v<ColumnType, ColumnFixedString>)
                    value = findOrInsert<fill_map>(map, column->getDataAt(i));
                else
                {
                    const char * data = nullptr;
                    value = findOrInsertSerialized<fill_map>(map, arena, column->serializeValueIntoArena(i, arena, data, nullptr));
                }

                if (value)
                    on_value(i, *value);
            }
        };

        if (null_map || overflow_mask)
            process.template operator()<true>();
        else
            process.template operator()<false>();
    };

    const Argument & shortest_const = *std::ranges::min_element(const_args, {}, &Argument::total_elements);
    const Argument & shortest
        = shortest_const.total_elements < non_const_args.front().total_elements ? shortest_const : non_const_args.front();
    process_elements.template operator()<true>(shortest, 0, shortest.total_elements, [](size_t) {}, [](size_t, size_t &) {});

    /// The map counts the constant arguments that have the value, then a common value gets `num_const + number`.
    const size_t num_const = const_args.size();
    bool null_is_common = arrays.nullable_result;
    for (size_t arg_num = 1; arg_num < num_const; ++arg_num)
    {
        bool has_null = false;
        process_elements.template operator()<false>(
            const_args[arg_num],
            0,
            const_args[arg_num].total_elements,
            [&](size_t) { has_null = true; },
            [&](size_t, size_t & count)
            {
                if (count == arg_num - 1)
                    ++count;
            });
        null_is_common = null_is_common && has_null;
    }

    VectorWithMemoryTracking<size_t> positions;
    std::optional<size_t> null_number;
    process_elements.template operator()<false>(
        const_args[0],
        0,
        const_args[0].total_elements,
        [&](size_t i)
        {
            if (null_is_common && !null_number)
            {
                null_number = positions.size();
                positions.push_back(i);
            }
        },
        [&](size_t i, size_t & count)
        {
            if (count == num_const - 1)
            {
                count = num_const + positions.size();
                positions.push_back(i);
            }
        });

    const size_t rows = arrays.base_rows;
    const size_t num_non_const = non_const_args.size();
    const auto & first_arg = arrays.args.front();
    const ColumnType & common_values = *const_args[0].column;

    auto & result_data = static_cast<ColumnType &>(*result_data_ptr);
    auto result_offsets_column = ColumnArray::ColumnOffsets::create(rows, 0);
    auto & result_offsets = result_offsets_column->getData();
    auto null_map_column = ColumnUInt8::create();
    NullMap & null_map = null_map_column->getData();

    /// `row * num_non_const + n` if the first `n` processed arguments of the row have the value.
    /// The previous rows leave at most `row * num_non_const`, so it is not cleared between the rows.
    VectorWithMemoryTracking<size_t> progress(positions.size(), 0);
    VectorWithMemoryTracking<size_t> found(positions.size());
    size_t found_size = 0;

    size_t result_offset = 0;
    auto insert_if_common = [&](size_t number, size_t row_end)
    {
        if (progress[number] != row_end)
            return;

        const bool is_null = number == null_number;
        if (is_null)
            result_data.insertDefault();
        else if constexpr (is_numeric_column)
            result_data.insertValue(common_values.getElement(positions[number]));
        else
            result_data.insertFrom(common_values, positions[number]);

        if (arrays.nullable_result)
            null_map.push_back(is_null);
        ++result_offset;
    };

    for (size_t row = 0; row < rows && !positions.empty(); ++row)
    {
        const size_t row_start = row * num_non_const;
        const size_t row_end = row_start + num_non_const;
        bool has_common = false;
        bool scan_all_numbers = false;
        found_size = 0;

        for (size_t arg_num = 0; arg_num < num_non_const; ++arg_num)
        {
            const Argument & arg = non_const_args[arg_num];
            const size_t begin = (*arg.array->offsets)[static_cast<ssize_t>(row) - 1];
            const size_t end = (*arg.array->offsets)[row];

            /// For a long array, scanning all numbers in order is faster than sorting the found ones.
            bool fill_found = arg.array == &first_arg;
            if (first_arg.is_const && arg_num + 1 == num_non_const)
            {
                scan_all_numbers = (end - begin) * std::bit_width(end - begin) >= progress.size();
                fill_found = !scan_all_numbers;
            }

            has_common = false;
            auto on_number = [&](size_t number)
            {
                if (std::max(progress[number], row_start) != row_start + arg_num)
                    return;
                progress[number] = row_start + arg_num + 1;
                has_common = true;
                if (fill_found)
                {
                    found[found_size] = number;
                    ++found_size;
                }
            };

            process_elements.template operator()<false>(
                arg,
                begin,
                end,
                [&](size_t)
                {
                    if (null_number)
                        on_number(*null_number);
                },
                [&](size_t, size_t value)
                {
                    if (value >= num_const)
                        on_number(value - num_const);
                });

            if (!has_common)
                break;
        }

        if (has_common && scan_all_numbers)
        {
            for (size_t number = 0; number < progress.size(); ++number)
                insert_if_common(number, row_end);
        }
        else if (has_common)
        {
            if (first_arg.is_const)
                ::sort(found.begin(), found.begin() + found_size);
            for (size_t i = 0; i < found_size; ++i)
                insert_if_common(found[i], row_end);
        }

        result_offsets[row] = result_offset;
    }

    ColumnPtr result_column = std::move(result_data_ptr);
    if (arrays.nullable_result)
        result_column = ColumnNullable::create(result_column, std::move(null_map_column));
    return ColumnArray::create(result_column, std::move(result_offsets_column));
}

template <typename Map, typename ColumnType, bool is_numeric_column>
ColumnPtr FunctionArrayIntersect::execute(const UnpackedArrays & arrays, MutableColumnPtr result_data_ptr, ArraySetMode mode)
{
    auto args = arrays.args.size();
    auto rows = arrays.base_rows;

    if (mode == ArraySetMode::Intersect && rows >= min_rows_to_intersect_constants_once)
    {
        const bool has_const = std::ranges::any_of(arrays.args, [](const auto & arg) { return arg.is_const; });
        const bool has_non_const = std::ranges::any_of(arrays.args, [](const auto & arg) { return !arg.is_const; });
        /// If an argument is empty in all rows, the loop below skips the rows without reading the constants.
        const bool has_empty = std::ranges::any_of(arrays.args, [](const auto & arg) { return arg.offsets->back() == 0; });
        if (has_const && has_non_const && !has_empty)
            return executeIntersectWithConstants<Map, ColumnType, is_numeric_column>(arrays, std::move(result_data_ptr));
    }

    bool has_nullable = false;

    VectorWithMemoryTracking<const ColumnType *> columns;
    columns.reserve(args);
    for (const auto & arg : arrays.args)
    {
        if constexpr (std::is_same_v<ColumnType, IColumn>)
            columns.push_back(arg.nested_column);
        else
            columns.push_back(checkAndGetColumn<ColumnType>(arg.nested_column));

        if (!columns.back())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected array type for function arrayIntersect");

        if (arg.is_nullable)
            has_nullable = true;
    }

    auto & result_data = static_cast<ColumnType &>(*result_data_ptr);
    auto result_offsets_ptr = ColumnArray::ColumnOffsets::create(rows);
    auto & result_offsets = assert_cast<ColumnArray::ColumnOffsets &>(*result_offsets_ptr);
    auto null_map_column = ColumnUInt8::create();
    NullMap & null_map = assert_cast<ColumnUInt8 &>(*null_map_column).getData();

    /// Whether the map keys are values serialized into an arena, as opposed to numbers or strings
    /// referencing the source column directly.
    constexpr bool serialized_keys
        = !is_numeric_column && !std::is_same_v<ColumnType, ColumnString> && !std::is_same_v<ColumnType, ColumnFixedString>;

    /// The arena holding the serialized keys of `map`. `map.clear()` does not free them (a
    /// `ClearableHashMap` only advances its version), so the arena is recreated at a row boundary
    /// once it holds more than `max_arena_bytes` - otherwise the keys inserted for every previous row
    /// would stay resident until the end of the block and the memory would grow with the whole column.
    /// The guard is on `allocatedBytes`, not `usedBytes`: probe-side keys are rolled back after the
    /// lookup, which returns `usedBytes` to zero but keeps the grown chunks resident.
    static constexpr size_t max_arena_bytes = 64 * 1024;
    std::optional<Arena> arena;
    if constexpr (serialized_keys)
        arena.emplace();

    Map map;
    VectorWithMemoryTracking<size_t> prev_off(args, 0);

    /// A value missing from any one of the arguments cannot be in the intersection, so it is enough
    /// to fill the map with the smallest argument and to only look up the rest. This keeps the map
    /// as small as the smallest argument instead of as large as the union of all of them, which is
    /// what decides the speed once the map stops fitting in cache.
    /// Which argument seeds the map does not change the result, so the choice is made once for the
    /// whole column - doing it per row would cost more than it saves for short arrays.
    size_t map_arg = 0;
    if (mode == ArraySetMode::Intersect)
    {
        auto average_size = [&](size_t arg_num) -> size_t
        {
            const auto & arg = arrays.args[arg_num];
            const auto & offsets = *arg.offsets;
            if (offsets.empty())
                return static_cast<size_t>(0);
            /// A const array has only one row and is used for every row of the result.
            return arg.is_const ? offsets[0] : offsets.back() / offsets.size();
        };

        for (size_t arg_num = 1; arg_num < args; ++arg_num)
            if (average_size(arg_num) < average_size(map_arg))
                map_arg = arg_num;
    }

    /// `map_arg` is processed first, the remaining arguments keep their relative order.
    auto argument_at = [&](size_t arg_index)
    {
        if (arg_index == 0)
            return map_arg;
        return arg_index <= map_arg ? arg_index - 1 : arg_index;
    };

    const bool is_intersect = mode == ArraySetMode::Intersect;
    size_t result_offset = 0;
    for (size_t row = 0; row < rows; ++row)
    {
        map.clear();
        if constexpr (serialized_keys)
        {
            if (arena->allocatedBytes() > max_arena_bytes)
                arena.emplace();
        }

        if (is_intersect)
        {
            const auto & seed_arg = arrays.args[map_arg];
            const size_t seed_offset = seed_arg.is_const ? (*seed_arg.offsets)[0] : (*seed_arg.offsets)[row];
            if (seed_offset == prev_off[map_arg])
            {
                for (size_t arg_num = 0; arg_num < args; ++arg_num)
                {
                    const auto & arg = arrays.args[arg_num];
                    if (arg.is_const)
                        prev_off[arg_num] = 0;
                    else
                        prev_off[arg_num] = (*arg.offsets)[row];
                }
                result_offsets.getElement(row) = result_offset;
                continue;
            }
        }

        bool current_has_nullable = false;
        size_t null_count = 0;

        for (size_t arg_index = 0; arg_index < args; ++arg_index)
        {
            const size_t arg_num = argument_at(arg_index);
            const auto & arg = arrays.args[arg_num];
            current_has_nullable = false;

            size_t off = 0;
            // const array has only one row
            if (arg.is_const)
                off = (*arg.offsets)[0];
            else
                off = (*arg.offsets)[row];

            /// Whether this argument fills the map is the same for all of its elements, so the
            /// branch is lifted out of the loop over them - it is the hot path of the function.
            /// Everything the loop needs is read into locals first: the loop must not go through
            /// the captured references of this lambda on every element.
            auto process_elements = [&]<bool fill_map>()
            {
                const ColumnType * column = columns[arg_num];
                std::optional<NullMapView> arg_null_map = arg.null_map;
                std::optional<NullMapView> arg_overflow_mask = arg.overflow_mask;
                const size_t counter = arg_index;
                const size_t begin = prev_off[arg_num];
                const size_t end = off;
                bool arg_has_nullable = false;

                for (size_t i = begin; i < end; ++i)
                {
                    if (arg_null_map && (*arg_null_map)[i])
                    {
                        arg_has_nullable = true;
                        continue;
                    }

                    if (arg_overflow_mask && (*arg_overflow_mask)[i] != 0)
                        continue;

                    typename Map::mapped_type * value = nullptr;

                    if constexpr (is_numeric_column)
                    {
                        value = findOrInsert<fill_map>(map, column->getElement(i));
                    }
                    else if constexpr (std::is_same_v<ColumnType, ColumnString> || std::is_same_v<ColumnType, ColumnFixedString>)
                        value = findOrInsert<fill_map>(map, column->getDataAt(i));
                    else
                    {
                        const char * data = nullptr;
                        value = findOrInsertSerialized<fill_map>(map, *arena, column->serializeValueIntoArena(i, *arena, data, nullptr));
                    }

                    /// Here we count the number of element appearances, but no more than once per array.
                    /// A value is counted for the argument number `arg_index` only when it was present in
                    /// every argument processed before it, so a counter equal to the number of arguments
                    /// means "present everywhere".
                    if constexpr (fill_map)
                    {
                        if (*value == counter)
                            ++(*value);
                    }
                    else if (value && *value == counter)
                        ++(*value);
                }

                if (arg_has_nullable)
                    current_has_nullable = true;
            };

            /// For the intersection only the first processed argument populates the map.
            if (mode != ArraySetMode::Intersect || arg_index == 0)
                process_elements.template operator()<true>();
            else
                process_elements.template operator()<false>();

            // We update offsets for all the arrays except the first one. Offsets for the first array would be updated later.
            // It is needed to iterate the first array again so that the elements in the result would have fixed order.
            if (arg_num)
            {
                prev_off[arg_num] = off;
                if (arg.is_const)
                    prev_off[arg_num] = 0;
            }
            if (current_has_nullable)
                null_count++;

        }

        // We have NULL in output only once if it should be there
        bool null_added = false;
        bool use_null_map = false;
        const auto & arg = arrays.args[0];
        size_t off = 0;
        // const array has only one row
        if (arg.is_const)
            off = (*arg.offsets)[0];
        else
            off = (*arg.offsets)[row];

        if (mode == ArraySetMode::Union)
        {
            use_null_map = has_nullable;
            /// Every key of the map is present in at least one of the arguments.
            for (auto & p : map)
                insertElement<Map, ColumnType, is_numeric_column>(&p, result_offset, result_data, null_map, use_null_map);
            if (null_count > 0 && !null_added)
            {
                ++result_offset;
                result_data.insertDefault();
                null_map.push_back(true);
                null_added = true;
            }
        }
        else if (mode == ArraySetMode::SymmetricDifference)
        {
            use_null_map = has_nullable;
            /// A counter equal to the number of arguments means the key is present in all of them.
            for (auto & p : map)
                if (p.getMapped() != args)
                    insertElement<Map, ColumnType, is_numeric_column>(&p, result_offset, result_data, null_map, use_null_map);
            if (null_count > 0 && null_count < args && !null_added)
            {
                ++result_offset;
                result_data.insertDefault();
                null_map.push_back(true);
                null_added = true;
            }
        }
        else if (mode == ArraySetMode::Intersect)
        {
            use_null_map = arrays.nullable_result;

            /// `NULL` is in the intersection only when every argument has one in this row, which the pass
            /// over the arguments above counted. Deciding it here from `arrays.nullable_result` - which only
            /// says that the result can hold `NULL` at all - put a `NULL` of the first argument into the
            /// result even when another argument had none, so the intersection contained an element absent
            /// from some argument, and swapping the arguments of this commutative function changed the result.
            const bool null_is_in_intersection = arrays.nullable_result && null_count == args;

            for (auto i : collections::range(prev_off[0], off))
            {
                typename Map::LookupResult pair = nullptr;

                if (arg.null_map && (*arg.null_map)[i])
                {
                    if (null_is_in_intersection && !null_added)
                    {
                        ++result_offset;
                        result_data.insertDefault();
                        null_map.push_back(true);
                        null_added = true;
                    }
                    /// A `NULL` element contributes only the `NULL`: the value under it is not a member of
                    /// the array (the pass over the arguments does not put it into the map either).
                    continue;
                }

                /// An element whose value did not fit the type of the result is not in the intersection -
                /// the pass over the arguments above skipped it too. Its value truncated to the type of the
                /// result can coincide with a value that is really there, so looking it up here would emit
                /// that value in the place of the overflowed element and suppress its real occurrence.
                if (arg.overflow_mask && (*arg.overflow_mask)[i] != 0)
                    continue;

                if constexpr (is_numeric_column)
                    pair = map.find(columns[0]->getElement(i));
                else if constexpr (std::is_same_v<ColumnType, ColumnString> || std::is_same_v<ColumnType, ColumnFixedString>)
                    pair = map.find(columns[0]->getDataAt(i));
                else
                {
                    const char * data = nullptr;
                    /// Only a lookup - the serialized key is not kept, see `findOrInsertSerialized`.
                    const std::string_view key = columns[0]->serializeValueIntoArena(i, *arena, data, nullptr);
                    pair = map.find(key);
                    arena->rollback(key.size());
                }

                // Add the value if all arrays have the value for intersect
                // or if there was at least one occurrence in all of the arrays for union
                if (pair && pair->getMapped() == args)
                    insertElement<Map, ColumnType, is_numeric_column>(pair, result_offset, result_data, null_map, use_null_map);
            }
        }
        // Now we update the offsets for the first array
        prev_off[0] = off;
        if (arg.is_const)
            prev_off[0] = 0;

        result_offsets.getElement(row) = result_offset;
    }
    ColumnPtr result_column = std::move(result_data_ptr);
    if (arrays.nullable_result)
        result_column = ColumnNullable::create(result_column, std::move(null_map_column));
    return ColumnArray::create(result_column, std::move(result_offsets_ptr));

}

template <typename Map, typename ColumnType, bool is_numeric_column>
void FunctionArrayIntersect::insertElement(typename Map::LookupResult pair, size_t & result_offset, ColumnType & result_data, NullMap & null_map, bool use_null_map)
{
    pair->getMapped() = -1;
    ++result_offset;
    if constexpr (is_numeric_column)
    {
        result_data.insertValue(pair->getKey());
    }
    else if constexpr (std::is_same_v<ColumnType, ColumnString> || std::is_same_v<ColumnType, ColumnFixedString>)
    {
        result_data.insertData(pair->getKey().data(), pair->getKey().size());
    }
    else
    {
        ReadBufferFromString in(pair->getKey());
        result_data.deserializeAndInsertFromArena(in, /*settings=*/nullptr);
    }
    if (use_null_map)
        null_map.push_back(false);
}


REGISTER_FUNCTION(ArrayIntersect)
{
    FunctionDocumentation::Description intersect_description = "Takes multiple arrays and returns an array with elements which are present in all source arrays. The result contains only unique values.";
    FunctionDocumentation::Syntax intersect_syntax = "arrayIntersect(arr, arr1, ..., arrN)";
    FunctionDocumentation::Arguments intersect_argument = {{"arrN", "N arrays from which to make the new array. [`Array(T)`](/reference/data-types/array)."}};
    FunctionDocumentation::ReturnedValue intersect_returned_value = {"Returns an array with distinct elements that are present in all N arrays", {"Array(T)"}};    FunctionDocumentation::Examples intersect_example = {{"Usage example",
R"(SELECT
arrayIntersect([1, 2], [1, 3], [2, 3]) AS empty_intersection,
arrayIntersect([1, 2], [1, 3], [1, 4]) AS non_empty_intersection
)", R"(
┌─empty_intersection─┬─non_empty_intersection─┐
│ []                 │ [1]                    │
└────────────────────┴────────────────────────┘
)"}};
    FunctionDocumentation::IntroducedIn intersect_introduced_in = {1, 1};
    FunctionDocumentation::Category intersect_category = FunctionDocumentation::Category::Array;
    FunctionDocumentation intersect_documentation = {intersect_description, intersect_syntax, intersect_argument, {}, intersect_returned_value, intersect_example, intersect_introduced_in, intersect_category};

    factory.registerFunction("arrayIntersect",
        [](ContextPtr ctx){ return FunctionArrayIntersect::create("arrayIntersect", ArraySetMode::Intersect, std::move(ctx)); },
        intersect_documentation);

    FunctionDocumentation::Description union_description = "Takes multiple arrays and returns an array which contains all elements that are present in one of the source arrays.The result contains only unique values.";
    FunctionDocumentation::Syntax union_syntax = "arrayUnion(arr1, arr2, ..., arrN)";
    FunctionDocumentation::Arguments union_argument = {{"arrN", "N arrays from which to make the new array.", {"Array(T)"}}};
    FunctionDocumentation::ReturnedValue union_returned_value = {"Returns an array with distinct elements from the source arrays", {"Array(T)"}};    FunctionDocumentation::Examples union_example = {{"Usage example",
R"(SELECT
arrayUnion([-2, 1], [10, 1], [-2], []) as num_example,
arrayUnion(['hi'], [], ['hello', 'hi']) as str_example,
arrayUnion([1, 3, NULL], [2, 3, NULL]) as null_example
)",R"(
┌─num_example─┬─str_example────┬─null_example─┐
│ [10,-2,1]   │ ['hello','hi'] │ [3,2,1,NULL] │
└─────────────┴────────────────┴──────────────┘
)"}};
    FunctionDocumentation::IntroducedIn union_introduced_in = {24, 10};
    FunctionDocumentation::Category union_category = FunctionDocumentation::Category::Array;
    FunctionDocumentation union_documentation = {union_description, union_syntax, union_argument, {}, union_returned_value, union_example, union_introduced_in, union_category};

    factory.registerFunction("arrayUnion",
        [](ContextPtr ctx){ return FunctionArrayIntersect::create("arrayUnion", ArraySetMode::Union, std::move(ctx)); },
        union_documentation);
    factory.registerAlias("array_union", "arrayUnion", FunctionFactory::Case::Insensitive);

    FunctionDocumentation::Description symdiff_description = R"(Takes multiple arrays and returns an array with elements that are not present in all source arrays. The result contains only unique values.

<Note>
The symmetric difference of _more than two sets_ is [mathematically defined](https://en.wikipedia.org/wiki/Symmetric_difference#n-ary_symmetric_difference)
as the set of all input elements which occur in an odd number of input sets.
In contrast, function `arraySymmetricDifference` simply returns the set of input elements which do not occur in all input sets.
</Note>
)";
    FunctionDocumentation::Syntax symdiff_syntax = "arraySymmetricDifference(arr1, arr2, ... , arrN)";
    FunctionDocumentation::Arguments symdiff_argument = {{"arrN", "N arrays from which to make the new array. [`Array(T)`](/reference/data-types/array)."}};
    FunctionDocumentation::ReturnedValue symdiff_returned_value = {"Returns an array of distinct elements not present in all source arrays", {"Array(T)"}};    FunctionDocumentation::Examples symdiff_example = {{"Usage example", R"(SELECT
arraySymmetricDifference([1, 2], [1, 2], [1, 2]) AS empty_symmetric_difference,
arraySymmetricDifference([1, 2], [1, 2], [1, 3]) AS non_empty_symmetric_difference;
)", R"(
┌─empty_symmetric_difference─┬─non_empty_symmetric_difference─┐
│ []                         │ [3,2]                          │
└────────────────────────────┴────────────────────────────────┘
)"}};
    FunctionDocumentation::IntroducedIn symdiff_introduced_in = {25, 4};
    FunctionDocumentation::Category symdiff_category = FunctionDocumentation::Category::Array;
    FunctionDocumentation symdiff_documentation = {symdiff_description, symdiff_syntax, symdiff_argument, {}, symdiff_returned_value, symdiff_example, symdiff_introduced_in, symdiff_category};

    factory.registerFunction("arraySymmetricDifference",
        [](ContextPtr ctx){ return FunctionArrayIntersect::create("arraySymmetricDifference", ArraySetMode::SymmetricDifference, std::move(ctx)); },
        symdiff_documentation);
}

}
