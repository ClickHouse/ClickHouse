#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/NullableUtils.h>
#include <DataTypes/getLeastSupertype.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context.h>
#include <Interpreters/castColumn.h>
#include <Common/HashTable/HashSet.h>
#include <Common/assert_cast.h>

#include <optional>


namespace DB
{
namespace Setting
{
    extern const SettingsBool use_variant_as_common_type;
    extern const SettingsBool allow_lossy_numeric_supertype;
}

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int SIZES_OF_ARRAYS_DONT_MATCH;
    extern const int ILLEGAL_COLUMN;
    extern const int BAD_ARGUMENTS;
}

namespace
{

// map(x, y, ...) is a function that allows you to make key-value pair
class FunctionMap final : public IFunction
{
public:
    static constexpr auto name = "map";

    explicit FunctionMap(ContextPtr context)
        : use_variant_as_common_type(context->getSettingsRef()[Setting::use_variant_as_common_type])
        , allow_lossy_numeric_supertype(context->getSettingsRef()[Setting::allow_lossy_numeric_supertype])
        , function_array(FunctionFactory::instance().get("array", context))
        , function_map_from_arrays(FunctionFactory::instance().get("mapFromArrays", context))
    {
    }

    static FunctionPtr create(ContextPtr context)
    {
        return std::make_shared<FunctionMap>(context);
    }

    [[nodiscard]] String getName() const override
    {
        return name;
    }

    [[nodiscard]] bool isVariadic() const override
    {
        return true;
    }

    [[nodiscard]] size_t getNumberOfArguments() const override
    {
        return 0;
    }

    [[nodiscard]] bool isInjective(const ColumnsWithTypeAndName & arguments) const override
    {
        if (!allow_lossy_numeric_supertype)
            return true;

        /// The lossy numeric supertype can cast different arguments to the same value.
        DataTypes keys;
        DataTypes values;
        for (size_t i = 0; i + 1 < arguments.size(); i += 2)
        {
            keys.push_back(arguments[i].type);
            values.push_back(arguments[i + 1].type);
        }
        return !usesLossyNumericSupertype(keys) && !usesLossyNumericSupertype(values);
    }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    /// map(..., Nothing) -> Map(..., Nothing)
    [[nodiscard]] bool useDefaultImplementationForNothing() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }

    /// `map(K1, V1, K2, V2, ..., Kn, Vn)` — even number of arguments, alternating
    /// keys and values. The captured `K`/`V` repeat in lockstep via the ellipsis,
    /// and `leastSupertype{,OrVariant}` folds even-indexed and odd-indexed positions
    /// independently. Picks the variant-falling-back type function when
    /// `use_variant_as_common_type` is on.
    [[nodiscard]] String getSignatureString() const override
    {
        if (use_variant_as_common_type)
            return "() -> Map(Nothing, Nothing)"
                   " OR (K1, V1, ...) -> Map(leastSupertypeOrVariant(K1, ...), leastSupertypeOrVariant(V1, ...))";
        return "() -> Map(Nothing, Nothing)"
               " OR (K1, V1, ...) -> Map(leastSupertype(K1, ...), leastSupertype(V1, ...))";
    }

    /// The declarative signature cannot express `allow_lossy_numeric_supertype` (the `leastSupertype`
    /// type-function always uses the strict mode), so when that setting is enabled, compute the common
    /// type explicitly, mirroring the legacy implementation. Otherwise the signature stays authoritative.
    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        if (!allow_lossy_numeric_supertype)
            return IFunction::getReturnTypeImpl(arguments);

        DataTypes types;
        types.reserve(arguments.size());
        for (const auto & arg : arguments)
            types.push_back(arg.type);
        return getReturnTypeImpl(types);
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        if (arguments.size() % 2 != 0)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Function {} requires even number of arguments, but {} given", getName(), arguments.size());

        DataTypes keys;
        DataTypes values;
        for (size_t i = 0; i < arguments.size(); i += 2)
        {
            keys.emplace_back(arguments[i]);
            values.emplace_back(arguments[i + 1]);
        }

        DataTypes tmp;
        if (use_variant_as_common_type)
        {
            tmp.emplace_back(getLeastSupertypeOrVariant(keys, allow_lossy_numeric_supertype));
            tmp.emplace_back(getLeastSupertypeOrVariant(values, allow_lossy_numeric_supertype));
        }
        else
        {
            tmp.emplace_back(getLeastSupertype(keys, allow_lossy_numeric_supertype));
            tmp.emplace_back(getLeastSupertype(values, allow_lossy_numeric_supertype));
        }
        return make_intrusive<DataTypeMap>(tmp);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        size_t num_elements = arguments.size();
        if (num_elements == 0)
            return result_type->createColumnConstWithDefaultValue(input_rows_count);

        ColumnsWithTypeAndName key_args;
        ColumnsWithTypeAndName value_args;
        for (size_t i = 0; i < num_elements; i += 2)
        {
            key_args.emplace_back(arguments[i]);
            value_args.emplace_back(arguments[i+1]);
        }

        const auto & result_type_map = static_cast<const DataTypeMap &>(*result_type);
        const DataTypePtr & key_type = result_type_map.getKeyType();
        const DataTypePtr & value_type = result_type_map.getValueType();
        const DataTypePtr & key_array_type = make_intrusive<DataTypeArray>(key_type);
        const DataTypePtr & value_array_type = make_intrusive<DataTypeArray>(value_type);

        /// key_array = array(args[0], args[2]...)
        ColumnPtr key_array = function_array->build(key_args)->execute(key_args, key_array_type, input_rows_count, /* dry_run = */ false);
        /// value_array = array(args[1], args[3]...)
        ColumnPtr value_array = function_array->build(value_args)->execute(value_args, value_array_type, input_rows_count, /* dry_run = */ false);

        /// result = mapFromArrays(key_array, value_array)
        ColumnsWithTypeAndName map_args{{key_array, key_array_type, ""}, {value_array, value_array_type, ""}};
        return function_map_from_arrays->build(map_args)->execute(map_args, result_type, input_rows_count, /* dry_run = */ false);
    }

private:
    bool use_variant_as_common_type = false;
    bool allow_lossy_numeric_supertype = false;
    FunctionOverloadResolverPtr function_array;
    FunctionOverloadResolverPtr function_map_from_arrays;
};

ColumnPtr normalizeMapKeyColumn(ColumnPtr data_keys, const String & function_name)
{
    if (!isColumnNullableOrLowCardinalityNullable(*data_keys))
        return data_keys;

    if (const auto * nullable = checkAndGetColumn<ColumnNullable>(data_keys.get()))
    {
        auto null_map = nullable->getNullMapData();
        if (!memoryIsZero(null_map.data(), 0, null_map.size()))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The nested column of first argument in function {} must not contain NULLs",
                function_name);

        return nullable->getNestedColumnPtr();
    }

    if (const auto * low_cardinality = checkAndGetColumn<ColumnLowCardinality>(data_keys.get()))
    {
        if (low_cardinality->containsNull())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The nested column of first argument in function {} must not contain NULLs",
                function_name);

        return low_cardinality->cloneWithDefaultOnNull();
    }

    return data_keys;
}

/// mapFromArrays(keys, values) is a function that allows you to make key-value pair from a pair of arrays or maps
class FunctionMapFromArrays final : public IFunction
{
public:
    static constexpr auto name = "mapFromArrays";

    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionMapFromArrays>(); }
    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }

    /// Documentation-only — zips parallel `keys` and `values` arrays into a
    /// `Map`. Either argument may instead be a `Map` (its key+value pair
    /// becomes the corresponding side). The composite return type isn't
    /// expressible in the DSL, so legacy `getReturnTypeImpl(DataTypes)` stays
    /// authoritative.
    [[nodiscard]] String getSignatureString() const override
    {
        return "(Array(K : Any) | Map(Any, Any), Array(V : Any) | Map(Any, Any)) -> Map(K, V)";
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        DataTypes data_types(arguments.size());
        for (size_t i = 0; i < arguments.size(); ++i)
            data_types[i] = arguments[i].type;
        return getReturnTypeImpl(data_types);
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        if (arguments.size() != 2)
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Function {} requires 2 arguments, but {} given",
                getName(),
                arguments.size());

        auto get_nested_type = [&](const DataTypePtr & type)
        {
            DataTypePtr nested;
            if (const auto * type_as_array = checkAndGetDataType<DataTypeArray>(type.get()))
                nested = type_as_array->getNestedType();
            else if (const auto * type_as_map = checkAndGetDataType<DataTypeMap>(type.get()))
                nested = make_intrusive<DataTypeTuple>(type_as_map->getKeyValueTypes());
            else
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Arguments of function {} must be Array or Map, but {} is given",
                    getName(),
                    type->getName());

            return nested;
        };

        auto key_type = get_nested_type(arguments[0]);
        auto value_type = get_nested_type(arguments[1]);

        /// We accept Array(Nullable(T)) or Array(LowCardinality(Nullable(T))) as key types as long as the actual array doesn't contain NULL value(this is checked in executeImpl).
        key_type = removeNullableOrLowCardinalityNullable(key_type);

        DataTypes key_value_types{key_type, value_type};
        return make_intrusive<DataTypeMap>(key_value_types);
    }

    [[nodiscard]] ColumnPtr executeImpl(
        const ColumnsWithTypeAndName & arguments, const DataTypePtr & /* result_type */, size_t /* input_rows_count */) const override
    {
        auto get_array_column = [&](const ColumnPtr & column) -> std::pair<const ColumnArray *, ColumnPtr>
        {
            bool is_const = isColumnConst(*column);
            ColumnPtr holder = is_const ? column->convertToFullColumnIfConst() : column;

            const ColumnArray * col_res = nullptr;
            if (const auto * col_array = checkAndGetColumn<ColumnArray>(holder.get()))
                col_res = col_array;
            else if (const auto * col_map = checkAndGetColumn<ColumnMap>(holder.get()))
                col_res = &col_map->getNestedColumn();
            else
                throw Exception(
                    ErrorCodes::ILLEGAL_COLUMN,
                    "Argument columns of function {} must be Array or Map, but {} is given",
                    getName(),
                    holder->getName());

            return {col_res, holder};
        };

        auto [col_keys, key_holder] = get_array_column(arguments[0].column);
        auto [col_values, values_holder] = get_array_column(arguments[1].column);

        /// Nullable(T) or LowCardinality(Nullable(T)) are okay as nested key types but actual NULL values are not okay.
        ColumnPtr data_keys = normalizeMapKeyColumn(col_keys->getDataPtr(), getName());

        if (!col_keys->hasEqualOffsets(*col_values))
            throw Exception(ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH, "Two arguments of function {} must have equal sizes", getName());

        const auto & data_values = col_values->getDataPtr();
        const auto & offsets = col_keys->getOffsetsPtr();
        auto nested_column = ColumnArray::create(ColumnTuple::create(Columns{std::move(data_keys), data_values}), offsets);
        return ColumnMap::create(nested_column);
    }
};

/// Extract a component of Nullable(Tuple(K, V)) using tupleElement's type rules.
/// NULL tuple entries are rejected before this helper; non-nullable composite
/// components can therefore reuse their existing columns without default filling.
ColumnPtr extractNullableMapEntryElement(
    const ColumnPtr & column, const DataTypePtr & type, const ColumnNullable & nullable_tuple)
{
    if (canExtractedSubcolumnsBeInsideNullableOrLowCardinalityNullable(type) || canContainNull(*type))
        return NullableSubcolumnCreator(nullable_tuple.getNullMapColumnPtr()).create(column, type);

    return column;
}

/// Validate the physical tuple entries and expose their key/value columns.
/// Keep NULL-entry rejection here, before any nullable subcolumns are extracted.
std::pair<ColumnPtr, ColumnPtr> extractMapEntryColumns(
    const ColumnArray & entries, const DataTypePtr & nested_type, const String & function_name)
{
    const auto & data = entries.getDataPtr();
    const auto * nullable_entries = checkAndGetColumn<ColumnNullable>(data.get());
    if (nullable_entries)
    {
        auto null_map = nullable_entries->getNullMapData();
        if (!memoryIsZero(null_map.data(), 0, null_map.size()))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument of function {} must not contain NULL map entries", function_name);
    }

    const auto & tuple_data = nullable_entries ? nullable_entries->getNestedColumnPtr() : data;
    const auto * tuple_column = checkAndGetColumn<ColumnTuple>(tuple_data.get());
    if (!tuple_column || tuple_column->tupleSize() != 2)
        throw Exception(
            ErrorCodes::ILLEGAL_COLUMN,
            "Argument column of function {} must be Array(Tuple(K, V)), but {} is given",
            function_name,
            entries.getName());

    ColumnPtr keys = tuple_column->getColumnPtr(0);
    ColumnPtr values = tuple_column->getColumnPtr(1);
    if (nullable_entries)
    {
        const auto & tuple_type = assert_cast<const DataTypeTuple &>(*removeNullable(nested_type));
        keys = extractNullableMapEntryElement(keys, tuple_type.getElement(0), *nullable_entries);
        values = extractNullableMapEntryElement(values, tuple_type.getElement(1), *nullable_entries);
    }

    return {std::move(keys), std::move(values)};
}

/// Dynamic and Variant can store NULL keys without a Nullable wrapper.
/// Check their discriminators only in mapFromEntries, preserving mapFromArrays behavior.
void validateMapFromEntriesVariantKeys(const IColumn & keys, const String & function_name)
{
    const ColumnVariant * variant = checkAndGetColumn<ColumnVariant>(&keys);
    if (const auto * dynamic = checkAndGetColumn<ColumnDynamic>(&keys))
        variant = &dynamic->getVariantColumn();

    if (!variant)
        return;

    for (const auto discriminator : variant->getLocalDiscriminators())
    {
        if (discriminator == ColumnVariant::NULL_DISCRIMINATOR)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The nested column of first argument in function {} must not contain NULLs",
                function_name);
    }
}

/// mapFromEntries(entries) creates a map from an array of key-value tuples.
class FunctionMapFromEntries final : public IFunction
{
public:
    static constexpr auto name = "mapFromEntries";

    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionMapFromEntries>(); }
    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }

    /// Invalid keys and entries raise errors for individual rows, so guarded branches must be evaluated lazily.
    [[nodiscard]] std::optional<bool> canThrowIfKnown(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        if (arguments.size() != 1)
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Function {} requires 1 argument, but {} given",
                getName(),
                arguments.size());

        const auto * array_type = checkAndGetDataType<DataTypeArray>(arguments[0].get());
        if (!array_type)
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Argument of function {} must be Array(Tuple(K, V)), but {} is given",
                getName(),
                arguments[0]->getName());

        const auto & nested_type = array_type->getNestedType();
        if (isNothing(nested_type))
            return make_intrusive<DataTypeMap>(nested_type, nested_type);

        const auto * tuple_type = checkAndGetDataType<DataTypeTuple>(removeNullable(nested_type).get());
        if (!tuple_type || tuple_type->getElements().size() != 2)
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Argument of function {} must be Array(Tuple(K, V)), but {} is given",
                getName(),
                arguments[0]->getName());

        auto key_type = tuple_type->getElement(0);
        auto value_type = tuple_type->getElement(1);
        if (nested_type->isNullable())
        {
            /// Preserve the tupleElement nullability rules used by the previous Trino rewrite.
            key_type = makeExtractedSubcolumnsNullableOrLowCardinalityNullableSafe(key_type);
            value_type = makeExtractedSubcolumnsNullableOrLowCardinalityNullableSafe(value_type);
        }

        return make_intrusive<DataTypeMap>(removeNullableOrLowCardinalityNullable(key_type), value_type);
    }

    [[nodiscard]] ColumnPtr executeImpl(
        const ColumnsWithTypeAndName & arguments, const DataTypePtr & /* result_type */, size_t /* input_rows_count */) const override
    {
        ColumnPtr holder = arguments[0].column->convertToFullColumnIfConst();
        const auto * entries = checkAndGetColumn<ColumnArray>(holder.get());
        if (!entries)
            throw Exception(
                ErrorCodes::ILLEGAL_COLUMN,
                "Argument column of function {} must be Array(Tuple(K, V)), but {} is given",
                getName(),
                holder->getName());

        const auto & nested_type = assert_cast<const DataTypeArray &>(*arguments[0].type).getNestedType();
        const auto & offsets = entries->getOffsetsPtr();

        /// Array(Nothing) is the type of an untyped empty array. Build the physical
        /// two-column tuple expected by ColumnMap without materializing any data.
        if (isNothing(nested_type))
            return ColumnMap::create(entries->getDataPtr(), entries->getDataPtr(), offsets);

        auto [keys, values] = extractMapEntryColumns(*entries, nested_type, getName());
        keys = normalizeMapKeyColumn(std::move(keys), getName());
        validateMapFromEntriesVariantKeys(*keys, getName());
        return ColumnMap::create(keys, values, offsets);
    }
};

class FunctionMapUpdate final : public IFunction
{
public:
    static constexpr auto name = "mapUpdate";
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionMapUpdate>(); }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    /// `mapUpdate(left, right)` — both arguments must be `Map`s with identical key and
    /// value types. Capturing `K`/`V` from the first argument and re-using them in the
    /// second forces type-level equality at type-check time.
    [[nodiscard]] String getSignatureString() const override
    {
        return "(M : Map(K, V), Map(K, V)) -> M";
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        bool is_left_const = isColumnConst(*arguments[0].column);
        bool is_right_const = isColumnConst(*arguments[1].column);

        const auto * map_column_left = is_left_const
            ? checkAndGetColumnConstData<ColumnMap>(arguments[0].column.get())
            : checkAndGetColumn<ColumnMap>(arguments[0].column.get());

        const auto * map_column_right = is_right_const
            ? checkAndGetColumnConstData<ColumnMap>(arguments[1].column.get())
            : checkAndGetColumn<ColumnMap>(arguments[1].column.get());

        if (!map_column_left || !map_column_right)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                "Arguments for function {} must be maps, got {} and {} instead",
                getName(), arguments[0].column->getName(), arguments[1].column->getName());

        const auto & nested_column_left = map_column_left->getNestedColumn();
        const auto & keys_data_left = map_column_left->getNestedData().getColumn(0);
        const auto & values_data_left = map_column_left->getNestedData().getColumn(1);
        const auto & offsets_left = nested_column_left.getOffsets();

        const auto & nested_column_right = map_column_right->getNestedColumn();
        const auto & keys_data_right = map_column_right->getNestedData().getColumn(0);
        const auto & values_data_right = map_column_right->getNestedData().getColumn(1);
        const auto & offsets_right = nested_column_right.getOffsets();

        auto result_keys = keys_data_left.cloneEmpty();
        auto result_values = values_data_left.cloneEmpty();

        size_t size_to_reserve = keys_data_left.size();

        result_keys->reserve(size_to_reserve);
        result_values->reserve(size_to_reserve);

        auto result_offsets = ColumnVector<IColumn::Offset>::create(input_rows_count);
        auto & result_offsets_data = result_offsets->getData();

        using Set = HashSetWithStackMemory<std::string_view, StringViewHash, 4>;

        Set right_keys_const;
        if (is_right_const)
        {
            for (size_t i = 0; i < keys_data_right.size(); ++i)
                right_keys_const.insert(keys_data_right.getDataAt(i));
        }

        IColumn::Offset current_offset = 0;
        for (size_t row_idx = 0; row_idx < input_rows_count; ++row_idx)
        {
            size_t left_from = is_left_const ? 0 : offsets_left[static_cast<ssize_t>(row_idx) - 1];
            size_t left_to = is_left_const ? offsets_left[0] : offsets_left[row_idx];

            size_t right_from = is_right_const ? 0 : offsets_right[static_cast<ssize_t>(row_idx) - 1];
            size_t right_to = is_right_const ? offsets_right[0] : offsets_right[row_idx];

            auto execute_row = [&](const auto & set)
            {
                for (size_t i = left_from; i < left_to; ++i)
                {
                    if (!set.find(keys_data_left.getDataAt(i)))
                    {
                        result_keys->insertFrom(keys_data_left, i);
                        result_values->insertFrom(values_data_left, i);
                        ++current_offset;
                    }
                }
            };

            if (is_right_const)
            {
                execute_row(right_keys_const);
            }
            else
            {
                Set right_keys;
                for (size_t i = right_from; i < right_to; ++i)
                    right_keys.insert(keys_data_right.getDataAt(i));

                execute_row(right_keys);
            }

            size_t right_map_size = right_to - right_from;
            result_keys->insertRangeFrom(keys_data_right, right_from, right_map_size);
            result_values->insertRangeFrom(values_data_right, right_from, right_map_size);

            current_offset += right_map_size;
            result_offsets_data[row_idx] = current_offset;
        }

        auto nested_column = ColumnArray::create(
            ColumnTuple::create(Columns{std::move(result_keys), std::move(result_values)}),
            std::move(result_offsets));

        return ColumnMap::create(nested_column);
    }
};

/// mapContainsKeyValue(map, key, value) considers every entry, unlike `map[key] = value`, which sees
/// only the first occurrence of `key`.
class FunctionMapContainsKeyValue final : public IFunction
{
public:
    static constexpr auto name = "mapContainsKeyValue";

    explicit FunctionMapContainsKeyValue(ContextPtr context)
        : function_equals(FunctionFactory::instance().get("equals", context))
    {
    }

    static FunctionPtr create(ContextPtr context) { return std::make_shared<FunctionMapContainsKeyValue>(context); }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 3; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] bool isBooleanValued() const override { return true; }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    /// A `NULL` needle is a value to search for, not one that makes the result `NULL`.
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }

    /// Unwrapped below, on the columns taken out of the map; the generic path would also wrap the result.
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        const auto * map_type = checkAndGetDataType<DataTypeMap>(arguments[0].get());
        if (!map_type)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "First argument for function {} must be a Map, got {} instead", getName(), arguments[0]->getName());

        /// Reject incomparable arguments during analysis, not at execution time.
        validateComparison(map_type->getKeyType(), arguments[1]);
        validateComparison(map_type->getValueType(), arguments[2]);

        return make_intrusive<DataTypeUInt8>();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        const auto & map_type = assert_cast<const DataTypeMap &>(*arguments[0].type);

        auto map_column_ptr = recursiveRemoveLowCardinality(arguments[0].column->convertToFullColumnIfConst());
        const auto * map_column = checkAndGetColumn<ColumnMap>(map_column_ptr.get());
        if (!map_column)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "First argument for function {} must be a map, got {} instead",
                getName(), arguments[0].column->getName());

        const auto & offsets = map_column->getNestedColumn().getOffsets();
        const auto & entries = map_column->getNestedData();
        const size_t num_entries = entries.size();

        auto key_matches = matchEntries(entries.getColumnPtr(0), map_type.getKeyType(), arguments[1], offsets, num_entries);
        auto value_matches = matchEntries(entries.getColumnPtr(1), map_type.getValueType(), arguments[2], offsets, num_entries);

        auto result = ColumnUInt8::create(input_rows_count);
        auto & result_data = result->getData();

        for (size_t row = 0; row < input_rows_count; ++row)
        {
            UInt8 found = 0;
            for (size_t i = offsets[static_cast<ssize_t>(row) - 1]; !found && i < offsets[row]; ++i)
                found = static_cast<UInt8>(key_matches[i] && value_matches[i]);
            result_data[row] = found;
        }

        return result;
    }

private:
    /// `Nothing` holds no values and `Nullable(Nothing)` only `NULL`s, so there is nothing to compare.
    static bool isAlwaysNullOrEmpty(const DataTypePtr & type) { return isNothing(removeNullable(type)); }

    struct NullCheck
    {
        std::optional<NullMapView> nulls;
        bool always = false;

        [[nodiscard]] bool isNullAt(size_t row) const { return always || (nulls && (*nulls)[row]); }
    };

    static NullCheck makeNullCheck(const DataTypePtr & type, const IColumn & column)
    {
        if (isAlwaysNullOrEmpty(type))
            return {.nulls = std::nullopt, .always = true};

        /// A constant keeps its null bit inside the `ColumnConst`, out of reach of a null map.
        if (isColumnConst(column))
            return {.nulls = std::nullopt, .always = column.onlyNull()};

        return {.nulls = getNullMap(column), .always = false};
    }

    /// `equals` decides what is comparable, so this accepts the arguments `map[key] = value` accepts.
    void validateComparison(const DataTypePtr & element_type, const DataTypePtr & needle_type) const
    {
        if (isAlwaysNullOrEmpty(element_type) || isAlwaysNullOrEmpty(needle_type))
            return;

        ColumnsWithTypeAndName equals_arguments{
            {nullptr, recursiveRemoveLowCardinality(element_type), ""},
            {nullptr, recursiveRemoveLowCardinality(needle_type), ""}};
        function_equals->build(equals_arguments);
    }

    /// One flag per entry: does its key (or value) equal the needle of the row the entry belongs to?
    [[nodiscard]] PaddedPODArray<UInt8> matchEntries(
        const ColumnPtr & elements_argument,
        const DataTypePtr & element_type_argument,
        const ColumnWithTypeAndName & needle_argument,
        IColumn::OffsetsView offsets,
        size_t num_entries) const
    {
        if (num_entries == 0)
            return {};

        auto elements = recursiveRemoveLowCardinality(elements_argument);
        auto element_type = recursiveRemoveLowCardinality(element_type_argument);
        auto needle_type = recursiveRemoveLowCardinality(needle_argument.type);

        /// One needle value per row, one comparison per entry: spread it over the entries of its row.
        ColumnPtr needle;
        if (isColumnConst(*needle_argument.column))
            needle = needle_argument.column->cloneResized(num_entries);
        else
            needle = needle_argument.column->replicate(offsets);
        needle = recursiveRemoveLowCardinality(needle);

        const auto element_nulls = makeNullCheck(element_type, *elements);
        const auto needle_nulls = makeNullCheck(needle_type, *needle);

        ColumnPtr equals_result;
        std::optional<PaddedSpan<const UInt8>> equals_data;

        /// `=` yields `NULL` against a `NULL` operand, so it says nothing when one side is all `NULL`.
        if (!element_nulls.always && !needle_nulls.always)
        {
            ColumnsWithTypeAndName equals_arguments{{elements, element_type, ""}, {needle, needle_type, ""}};
            auto equals = function_equals->build(equals_arguments);
            equals_result = equals->execute(equals_arguments, equals->getResultType(), num_entries, /*dry_run=*/ false)
                ->convertToFullColumnIfConst();

            const auto * nullable_result = checkAndGetColumn<ColumnNullable>(equals_result.get());
            equals_data = assert_cast<const ColumnUInt8 &>(
                nullable_result ? nullable_result->getNestedColumn() : *equals_result).getData();
        }

        PaddedPODArray<UInt8> matches(num_entries);

        for (size_t i = 0; i < num_entries; ++i)
        {
            const bool element_is_null = element_nulls.isNullAt(i);
            const bool needle_is_null = needle_nulls.isNullAt(i);

            /// A `NULL` matches only another `NULL`, as in `mapContainsKey` and `mapContainsValue`.
            matches[i] = (element_is_null || needle_is_null)
                ? static_cast<UInt8>(element_is_null && needle_is_null)
                : (*equals_data)[i];
        }

        return matches;
    }

    static std::optional<NullMapView> getNullMap(const IColumn & column)
    {
        if (const auto * nullable = checkAndGetColumn<ColumnNullable>(&column))
            return nullable->getNullMapData();
        return std::nullopt;
    }

    FunctionOverloadResolverPtr function_equals;
};
}

REGISTER_FUNCTION(Map)
{
    /// map function documentation
    FunctionDocumentation::Description description_map = R"(
Creates a value of type `Map(key, value)` from key-value pairs.
)";
    FunctionDocumentation::Syntax syntax_map = "map(key1, value1[, key2, value2, ...])";
    FunctionDocumentation::Arguments arguments_map = {
        {"key_n", "The keys of the map entries.", {"Any"}},
        {"value_n", "The values of the map entries.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_map = {"Returns a map containing key:value pairs.", {"Map(Any, Any)"}};
    FunctionDocumentation::Examples examples_map = {
        {"Usage example", "SELECT map('key1', number, 'key2', number * 2) FROM numbers(3)", "{'key1':0,'key2':0}\n{'key1':1,'key2':2}\n{'key1':2,'key2':4}"}
    };
    FunctionDocumentation::IntroducedIn introduced_in_map = {21, 1};
    FunctionDocumentation::Category category_map = FunctionDocumentation::Category::Map;
    FunctionDocumentation documentation_map = {description_map, syntax_map, arguments_map, {}, returned_value_map, examples_map, introduced_in_map, category_map};
    factory.registerFunction<FunctionMap>(documentation_map);

    /// mapFromArrays function documentation
    FunctionDocumentation::Description description_mapFromArrays = R"(
Creates a map from an array or map of keys and an array or map of values.
The function is a convenient alternative to syntax `CAST([...], 'Map(key_type, value_type)')`.
)";
    FunctionDocumentation::Syntax syntax_mapFromArrays = "mapFromArrays(keys, values)";
    FunctionDocumentation::Arguments arguments_mapFromArrays = {
        {"keys", "Array or map of keys to create the map from.", {"Array", "Map"}},
        {"values", "Array or map of values to create the map from.", {"Array", "Map"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_mapFromArrays = {"Returns a map with keys and values constructed from the key array and value array/map.", {"Map"}};
    FunctionDocumentation::Examples examples_mapFromArrays = {
        {"Basic usage", "SELECT mapFromArrays(['a', 'b', 'c'], [1, 2, 3])", "{'a':1,'b':2,'c':3}"},
        {"With map inputs", "SELECT mapFromArrays([1, 2, 3], map('a', 1, 'b', 2, 'c', 3))", "{1:('a',1),2:('b',2),3:('c',3)}"}
    };
    FunctionDocumentation::IntroducedIn introduced_in_mapFromArrays = {23, 3};
    FunctionDocumentation::Category category_mapFromArrays = FunctionDocumentation::Category::Map;
    FunctionDocumentation documentation_mapFromArrays = {description_mapFromArrays, syntax_mapFromArrays, arguments_mapFromArrays, {}, returned_value_mapFromArrays, examples_mapFromArrays, introduced_in_mapFromArrays, category_mapFromArrays};
    factory.registerFunction<FunctionMapFromArrays>(documentation_mapFromArrays);
    factory.registerAlias("MAP_FROM_ARRAYS", "mapFromArrays");

    /// mapFromEntries function documentation
    FunctionDocumentation::Description description_mapFromEntries = R"(
Creates a map from an array of key-value tuples.
NULL map entries and NULL keys are rejected; NULL values are allowed.
Duplicate keys are preserved.
The function infers the key and value types from the input, unlike casting an array of tuples to a Map.
)";
    FunctionDocumentation::Syntax syntax_mapFromEntries = "mapFromEntries(entries)";
    FunctionDocumentation::Arguments arguments_mapFromEntries = {
        {"entries", "Array of two-element tuples containing the map keys and values.", {"Array(Tuple(K, V))"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_mapFromEntries = {"Returns a map constructed from the key-value tuples.", {"Map(K, V)"}};
    FunctionDocumentation::Examples examples_mapFromEntries = {
        {"Basic usage", "SELECT mapFromEntries([('a', 1), ('b', 2)])", "{'a':1,'b':2}"},
        {"With mapEntries", "SELECT mapFromEntries(mapEntries(map('a', 1, 'b', 2)))", "{'a':1,'b':2}"}
    };
    FunctionDocumentation::IntroducedIn introduced_in_mapFromEntries = {26, 12};
    FunctionDocumentation::Category category_mapFromEntries = FunctionDocumentation::Category::Map;
    FunctionDocumentation documentation_mapFromEntries = {description_mapFromEntries, syntax_mapFromEntries, arguments_mapFromEntries, {}, returned_value_mapFromEntries, examples_mapFromEntries, introduced_in_mapFromEntries, category_mapFromEntries};
    factory.registerFunction<FunctionMapFromEntries>(documentation_mapFromEntries);
    factory.registerAlias("MAP_FROM_ENTRIES", "mapFromEntries");

    /// mapUpdate function documentation
    FunctionDocumentation::Description description_mapUpdate = R"(
For two maps, returns the first map with values updated on the values for the corresponding keys in the second map.
)";
    FunctionDocumentation::Syntax syntax_mapUpdate = "mapUpdate(map1, map2)";
    FunctionDocumentation::Arguments arguments_mapUpdate = {
        {"map1", "The map to update.", {"Map(K, V)"}},
        {"map2", "The map to use for updating.", {"Map(K, V)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_mapUpdate = {"Returns `map1` with values updated from values for the corresponding keys in `map2`.", {"Map(K, V)"}};
    FunctionDocumentation::Examples examples_mapUpdate = {
        {"Basic usage", "SELECT mapUpdate(map('key1', 0, 'key3', 0), map('key1', 10, 'key2', 10))", "{'key3':0,'key1':10,'key2':10}"}
    };
    FunctionDocumentation::IntroducedIn introduced_in_mapUpdate = {22, 3};
    FunctionDocumentation::Category category_mapUpdate = FunctionDocumentation::Category::Map;
    FunctionDocumentation documentation_mapUpdate = {description_mapUpdate, syntax_mapUpdate, arguments_mapUpdate, {}, returned_value_mapUpdate, examples_mapUpdate, introduced_in_mapUpdate, category_mapUpdate};
    factory.registerFunction<FunctionMapUpdate>(documentation_mapUpdate);

    /// mapContainsKeyValue function documentation
    FunctionDocumentation::Description description_mapContainsKeyValue = R"(
Returns whether the map contains an entry with the given key and value.

For arguments that are not `NULL` this is
`arrayExists((k, v) -> k = key AND v = value, mapKeys(map), mapValues(map))`.
A `NULL` matches only another `NULL`, as in `mapContainsKey` and `mapContainsValue`, rather than
comparing as unknown the way `=` does.

All entries are considered, unlike `map[key] = value`, which compares only the value of the first
occurrence of `key`.

A [text index](/reference/engines/table-engines/mergetree-family/textindexes) with the `keyValuePairs`
tokenizer answers this function from the index.
)";
    FunctionDocumentation::Syntax syntax_mapContainsKeyValue = "mapContainsKeyValue(map, key, value)";
    FunctionDocumentation::Arguments arguments_mapContainsKeyValue = {
        {"map", "The map to search.", {"Map(K, V)"}},
        {"key", "The key to search for. Type must match the key type of the map.", {"Any"}},
        {"value", "The value to search for. Type must match the value type of the map.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_mapContainsKeyValue = {"Returns `1` if the map contains an entry with the key and the value, `0` if not.", {"UInt8"}};
    FunctionDocumentation::Examples examples_mapContainsKeyValue = {
        {"Basic usage", "SELECT mapContainsKeyValue(map('k1', 'v1', 'k2', 'v2'), 'k1', 'v1')", "1"},
        {"Key and value of different entries", "SELECT mapContainsKeyValue(map('k1', 'v1', 'k2', 'v2'), 'k1', 'v2')", "0"},
        {"Repeated key", "SELECT mapContainsKeyValue(map('k', 'v1', 'k', 'v2'), 'k', 'v2'), map('k', 'v1', 'k', 'v2')['k'] = 'v2'", "1\t0"}
    };
    FunctionDocumentation::IntroducedIn introduced_in_mapContainsKeyValue = {26, 9};
    FunctionDocumentation::Category category_mapContainsKeyValue = FunctionDocumentation::Category::Map;
    FunctionDocumentation documentation_mapContainsKeyValue = {description_mapContainsKeyValue, syntax_mapContainsKeyValue, arguments_mapContainsKeyValue, {}, returned_value_mapContainsKeyValue, examples_mapContainsKeyValue, introduced_in_mapContainsKeyValue, category_mapContainsKeyValue};
    factory.registerFunction<FunctionMapContainsKeyValue>(documentation_mapContainsKeyValue);
}

}
