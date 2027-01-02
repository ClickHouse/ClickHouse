#include <Columns/ColumnArray.h>
#include <Columns/ColumnFunction.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnConst.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFunction.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/getLeastSupertype.h>

#include <Functions/FunctionHelpers.h>
#include <Functions/FunctionLowCardinalityFastPath.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/LowCardinalityExecutionHelpers.h>
#include <Functions/like.h>
#include <Functions/array/arrayConcat.h>
#include <Functions/array/arrayFilter.h>
#include <Functions/array/arrayMap.h>
#include <Functions/array/arraySort.h>
#include <Functions/array/arrayIndex.h>
#include <Functions/array/arrayExists.h>
#include <Functions/array/arrayAll.h>
#include <Functions/identity.h>
#include <Functions/FunctionFactory.h>

#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/castColumn.h>

#include <ranges>

namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_lazy_columns_replication;
}

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int BAD_ARGUMENTS;
}

/** An adapter that allows to execute array* functions over Map types arguments.
  * E.g. transform mapConcat to arrayConcat.
  *
  * Impl - the implementation of function that is applied
  * to internal column of Map arguments (e.g. 'arrayConcat').
  *
  * Adapter - a struct that determines the way how to extract the internal array columns
  * from Map arguments and possibly modify other columns.
*/
template <typename Impl, typename Adapter, typename Name>
class FunctionMapToArrayAdapter : public IFunction
{
public:
    static constexpr auto name = Name::name;

    static FunctionPtr create(ContextPtr context) { return std::make_shared<FunctionMapToArrayAdapter>(context); }

    explicit FunctionMapToArrayAdapter(const ContextPtr & context)
        : enable_lazy_columns_replication(context->getSettingsRef()[Setting::enable_lazy_columns_replication])
    {
    }

    [[nodiscard]] String getName() const override { return name; }

    static constexpr bool has_low_cardinality_specialization
        = requires(const ColumnsWithTypeAndName & args, const DataTypePtr & type, size_t rows)
        {
            Adapter::executeWithLowCardinalityColumns(args, type, rows);
        };

    /// Fast path hook for FunctionWithLowCardinalityFastPath (see FunctionLowCardinalityFastPath.h).
    /// Only adapters that implement executeWithLowCardinalityColumns have it, and only those
    /// functions are registered wrapped in the mixin.
    [[nodiscard]] ColumnPtr tryExecuteLowCardinality(
        const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const
        requires has_low_cardinality_specialization
    {
        return Adapter::executeWithLowCardinalityColumns(arguments, result_type, input_rows_count);
    }

    /// Functions that return a Map by selecting or reordering the original key-value pairs
    /// (`mapFilter`, `mapSort` and its variants, `mapConcat`) must keep the exact key and value
    /// types of the input Map, including `LowCardinality`. The generic
    /// `useDefaultImplementationForLowCardinalityColumns` machinery strips nested `LowCardinality`
    /// recursively (as it does for arrays), which would silently turn `Map(LowCardinality(String), String)`
    /// into `Map(String, String)` and corrupt the metadata of a table created from such an expression.
    /// `mapApply` is excluded because it rebuilds the elements from the lambda result, so its element
    /// types follow the lambda (just like `arrayMap`).
    static constexpr bool preserve_nested_low_cardinality = Adapter::preserve_low_cardinality && !std::is_same_v<Impl, FunctionArrayMap>;

    [[nodiscard]] bool isVariadic() const override { return impl.isVariadic(); }
    [[nodiscard]] bool isBooleanValued() const override { return impl.isBooleanValued(); }
    [[nodiscard]] size_t getNumberOfArguments() const override { return impl.getNumberOfArguments(); }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return impl.useDefaultImplementationForNulls(); }
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override
    {
        if constexpr (preserve_nested_low_cardinality)
            return false;
        return impl.useDefaultImplementationForLowCardinalityColumns();
    }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return impl.useDefaultImplementationForConstants(); }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override  { return false; }

    /// Per-`Name` opt-in to declarative signatures:
    /// - `Name::signature` (authoritative): the DSL is used directly; the
    ///   adapter override below is skipped. Useful when the result type is a
    ///   pure shape transform of the input `Map` (e.g. `mapKeys(Map(K, V)) ->
    ///   Array(K)`).
    /// - `Name::signature_documentation` (docs-only): surfaced via
    ///   `system.functions` but the adapter override stays authoritative —
    ///   used when the result type depends on the wrapped `Impl`'s widening
    ///   logic or on a value-side dispatch (e.g. `mapConcat`, `mapApply`).
    [[nodiscard]] String getSignatureString() const override
    {
        if constexpr (requires { Name::signature; })
            return Name::signature;
        else if constexpr (requires { Name::signature_documentation; })
            return Name::signature_documentation;
        else
            return {};
    }

    /// Reflect the SQL-level signature, not the internal `impl` plumbing.
    /// An adapter may opt out via `Adapter::first_argument_is_lambda = false` when its
    /// user-facing first argument is not a lambda (for example, `MapLikeAdapter` accepts
    /// a Map and a string pattern, and synthesises the lambda internally).
    [[nodiscard]] bool isHigherOrderFunction() const override
    {
        if constexpr (requires { Adapter::first_argument_is_lambda; })
            if (!Adapter::first_argument_is_lambda)
                return false;
        return impl.isHigherOrderFunction();
    }

    void getLambdaArgumentTypes(DataTypes & arguments) const override
    {
        Adapter::extractNestedTypes(arguments);
        impl.getLambdaArgumentTypes(arguments);
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        /// With `Name::signature` (authoritative) the base types-only path applies the DSL.
        if constexpr (requires { Name::signature; })
            return IFunction::getReturnTypeImpl(arguments);

        /// A documentation-only signature must not take the base types-only path: it would
        /// apply the DSL result directly and bypass the adapter's widening and naming below
        /// (e.g. `mapConcat` key/value supertypes, the named tuple of `mapEntries`). Build
        /// synthetic arguments to reuse the adapter implementation instead.
        ColumnsWithTypeAndName columns;
        columns.reserve(arguments.size());
        for (const auto & type : arguments)
            columns.emplace_back(nullptr, type, String{});

        return getReturnTypeImpl(columns);
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        /// When `Name::signature` (authoritative) is set, delegate to the base
        /// path so the DSL drives the result. Otherwise run the legacy adapter
        /// logic so `signature_documentation` doesn't accidentally take over.
        if constexpr (requires { Name::signature; })
            return IFunction::getReturnTypeImpl(arguments);

        if (arguments.empty())
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                    "Function {} requires at least one argument, passed {}", getName(), arguments.size());

        auto nested_arguments = arguments;
        extractNestedTypesAndColumns(nested_arguments);

        constexpr bool impl_has_get_return_type = requires
        {
            impl.getReturnTypeImpl(nested_arguments);
        };

        DataTypePtr nested_type;
        /// If method is not overloaded in the implementation call default implementation
        /// from IFunction. Here inheritance cannot be used for template parameterized field.
        if constexpr (impl_has_get_return_type)
            nested_type = impl.getReturnTypeImpl(nested_arguments);
        else
            nested_type = dynamic_cast<const IFunction &>(impl).getReturnTypeImpl(nested_arguments);

        if constexpr (std::is_same_v<Impl, FunctionArrayMap> || std::is_same_v<Impl, FunctionArrayConcat>)
        {
            /// Check if nested type is Array(Tuple(key, value))
            const auto * type_array = typeid_cast<const DataTypeArray *>(nested_type.get());
            if (!type_array)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Expected Array(Tuple(key, value)) type, got {}", nested_type->getName());

            const auto * type_tuple = typeid_cast<const DataTypeTuple *>(type_array->getNestedType().get());
            if (!type_tuple)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Expected Array(Tuple(key, value)) type, got {}", nested_type->getName());

            if (type_tuple->getElements().size() != 2)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Expected Array(Tuple(key, value)) type, got {}", nested_type->getName());

            /// Recreate nested type with explicitly named tuple.
            return Adapter::wrapType(make_intrusive<DataTypeArray>(make_intrusive<DataTypeTuple>(DataTypes{type_tuple->getElement(0), type_tuple->getElement(1)}, Names{"keys", "values"})));
        }
        else
            return Adapter::wrapType(nested_type);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        return executeImplCommon(arguments, result_type, input_rows_count, /*dry_run=*/ false);
    }

    /// `impl` can be a higher-order function that evaluates a user lambda, and a lambda body may
    /// reference a set that the plan has not built yet, so a dry run must reach `impl` as a dry run.
    [[nodiscard]] ColumnPtr executeImplDryRun(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        return executeImplCommon(arguments, result_type, input_rows_count, /*dry_run=*/ true);
    }

private:
    [[nodiscard]] ColumnPtr executeImplCommon(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count, bool dry_run) const
    {
        auto nested_arguments = arguments;
        extractNestedTypesAndColumns(nested_arguments);

        if constexpr (preserve_nested_low_cardinality)
        {
            /// We disabled the default LowCardinality implementation to keep the key/value types in
            /// the result type, so the framework no longer strips LowCardinality from the arguments.
            /// The nested `impl` (e.g. `arrayFilter`) operates on full columns and its lambda argument
            /// types were declared without LowCardinality, so we strip it here and restore it on the
            /// result to match the declared result type.
            const auto nested_result_type = Adapter::extractResultType(result_type);
            const auto nested_result_type_no_lc = recursiveRemoveLowCardinality(nested_result_type);

            for (auto & argument : nested_arguments)
            {
                argument.column = recursiveRemoveLowCardinality(argument.column);
                argument.type = recursiveRemoveLowCardinality(argument.type);
            }

            auto nested_result = dry_run
                ? impl.executeImplDryRun(nested_arguments, nested_result_type_no_lc, input_rows_count)
                : impl.executeImpl(nested_arguments, nested_result_type_no_lc, input_rows_count);
            nested_result = recursiveLowCardinalityTypeConversion(nested_result, nested_result_type_no_lc, nested_result_type);
            return Adapter::wrapColumn(std::move(nested_result));
        }
        else
        {
            const auto nested_result_type = Adapter::extractResultType(result_type);
            auto nested_result = dry_run
                ? impl.executeImplDryRun(nested_arguments, nested_result_type, input_rows_count)
                : impl.executeImpl(nested_arguments, nested_result_type, input_rows_count);
            return Adapter::wrapColumn(std::move(nested_result));
        }
    }

    /// Adapters that synthesize a lambda-like ColumnFunction take the lazy replication flag
    /// to defer the physical replication of the captured column: the capture stays lazy
    /// (ColumnReplicated) until the lambda is executed.
    void extractNestedTypesAndColumns(ColumnsWithTypeAndName & nested_arguments) const
    {
        if constexpr (requires { Adapter::extractNestedTypesAndColumns(nested_arguments, enable_lazy_columns_replication); })
            Adapter::extractNestedTypesAndColumns(nested_arguments, enable_lazy_columns_replication);
        else
            Adapter::extractNestedTypesAndColumns(nested_arguments);
    }

    Impl impl;
    bool enable_lazy_columns_replication;
};


template <typename Derived, typename Name>
struct MapAdapterBase
{
    static void extractNestedTypes(DataTypes & types)
    {
        bool has_map_column = false;
        for (auto & type : types)
        {
            if (const auto * type_map = typeid_cast<const DataTypeMap *>(type.get()))
            {
                has_map_column = true;
                type = Derived::extractNestedType(*type_map);
            }
        }

        if (!has_map_column)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Function {} requires at least one argument of type Map", Name::name);
    }

    static void extractNestedTypesAndColumns(ColumnsWithTypeAndName & arguments)
    {
        bool has_map_column = false;
        for (auto & argument : arguments)
        {
            if (const auto * type_map = typeid_cast<const DataTypeMap *>(argument.type.get()))
            {
                has_map_column = true;
                argument.type = Derived::extractNestedType(*type_map);

                if (argument.column)
                {
                    if (const auto * const_map = checkAndGetColumnConstData<ColumnMap>(argument.column.get()))
                        argument.column = ColumnConst::create(Derived::extractNestedColumn(*const_map), argument.column->size());
                    else
                        argument.column = Derived::extractNestedColumn(assert_cast<const ColumnMap &>(*argument.column));
                }
            }
        }

        if (!has_map_column)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Function {} requires at least one argument of type Map", Name::name);
    }
};

/// Adapter that extracts nested Array(Tuple(key, value)) from Map columns.
template <typename Name, bool returns_map = true>
struct MapToNestedAdapter : public MapAdapterBase<MapToNestedAdapter<Name, returns_map>, Name>
{
    using MapAdapterBase<MapToNestedAdapter, Name>::extractNestedTypes;
    using MapAdapterBase<MapToNestedAdapter, Name>::extractNestedTypesAndColumns;

    /// Functions returning a Map should keep the key/value types (including LowCardinality) of the input.
    static constexpr bool preserve_low_cardinality = returns_map;

    static DataTypePtr extractNestedType(const DataTypeMap & type_map)
    {
        return type_map.getNestedType();
    }

    static ColumnPtr extractNestedColumn(const ColumnMap & column_map)
    {
        return column_map.getNestedColumnPtr();
    }

    static DataTypePtr extractResultType(const DataTypePtr & result_type)
    {
        if constexpr (returns_map)
            return assert_cast<const DataTypeMap &>(*result_type).getNestedType();
        return result_type;
    }

    static DataTypePtr wrapType(DataTypePtr type)
    {
        if constexpr (returns_map)
            return make_intrusive<DataTypeMap>(std::move(type));
        return type;
    }

    static ColumnPtr wrapColumn(ColumnPtr column)
    {
        if constexpr (returns_map)
            return ColumnMap::create(std::move(column));
        return column;
    }
};

/// Adapter for mapEntries. It exposes singular public tuple field names while reusing
/// the Map's existing nested Array(Tuple(...)) column without materializing entries.
template <typename Name>
struct MapEntriesAdapter : public MapAdapterBase<MapEntriesAdapter<Name>, Name>
{
    using MapAdapterBase<MapEntriesAdapter, Name>::extractNestedTypes;
    using MapAdapterBase<MapEntriesAdapter, Name>::extractNestedTypesAndColumns;

    /// mapEntries follows Array semantics and strips nested LowCardinality, like mapKeys/mapValues.
    static constexpr bool preserve_low_cardinality = false;

    static DataTypePtr extractNestedType(const DataTypeMap & type_map)
    {
        return make_intrusive<DataTypeArray>(
            make_intrusive<DataTypeTuple>(type_map.getKeyValueTypes(), Names{"key", "value"}));
    }

    static ColumnPtr extractNestedColumn(const ColumnMap & column_map)
    {
        return column_map.getNestedColumnPtr();
    }

    static DataTypePtr extractResultType(const DataTypePtr & result_type) { return result_type; }
    static DataTypePtr wrapType(DataTypePtr type) { return type; }
    static ColumnPtr wrapColumn(ColumnPtr column) { return column; }
};

/// Adapter that extracts array with keys or values from Map columns.
template <typename Name, size_t position>
struct MapToSubcolumnAdapter
{
    static_assert(position <= 1, "position of Map subcolumn must be 0 or 1");

    /// These functions return an Array or a scalar, not a Map (the array convention strips nested LowCardinality).
    static constexpr bool preserve_low_cardinality = false;

    static void extractNestedTypes(DataTypes & types)
    {
        if (types.empty())
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Number of arguments for function {} doesn't match: passed {}, should be at least 1",
                Name::name,
                types.size());

        DataTypes new_types = {types[0]};
        MapAdapterBase<MapToSubcolumnAdapter, Name>::extractNestedTypes(new_types);
        types[0] = new_types[0];
    }

    static void extractNestedTypesAndColumns(ColumnsWithTypeAndName & arguments)
    {
        if (arguments.empty())
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Number of arguments for function {} doesn't match: passed {}, should be at least 1",
                Name::name,
                arguments.size());

        ColumnsWithTypeAndName new_arguments = {arguments[0]};
        MapAdapterBase<MapToSubcolumnAdapter, Name>::extractNestedTypesAndColumns(new_arguments);
        arguments[0] = new_arguments[0];
    }

    static DataTypePtr extractNestedType(const DataTypeMap & type_map)
    {
        const auto & array_type = assert_cast<const DataTypeArray &>(*type_map.getNestedType());
        const auto & tuple_type = assert_cast<const DataTypeTuple &>(*array_type.getNestedType());
        return make_intrusive<DataTypeArray>(tuple_type.getElement(position));
    }

    static ColumnPtr extractNestedColumn(const ColumnMap & column_map)
    {
        const auto & array_column = column_map.getNestedColumn();
        const auto & tuple_column = column_map.getNestedData();
        return ColumnArray::create(tuple_column.getColumnPtr(position), array_column.getOffsetsPtr());
    }

    static DataTypePtr extractResultType(const DataTypePtr & result_type) { return result_type; }
    static DataTypePtr wrapType(DataTypePtr type) { return type; }
    static ColumnPtr wrapColumn(ColumnPtr column) { return column; }
};

/// A special function that works like the following:
/// mapKeyLike(pattern, key, value) <=> key LIKE pattern
/// It is used to mimic lambda: (key, value) -> key LIKE pattern.
class FunctionMapKeyLike final : public IFunction
{
public:
    FunctionMapKeyLike() : impl(/*context*/ nullptr) {} /// nullptr because getting a context here is hard and FunctionLike doesn't need context
    [[nodiscard]] String getName() const override { return "mapKeyLike"; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 3; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    /// The value of the map is not used, so it can be of any type, including `Nothing`, and the result is still `UInt8`.
    [[nodiscard]] bool useDefaultImplementationForNothing() const override { return false; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        DataTypes new_arguments{arguments[1], arguments[0]};
        return impl.getReturnTypeImpl(new_arguments);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        ColumnsWithTypeAndName new_arguments{arguments[1], arguments[0]};
        return impl.executeImpl(new_arguments, result_type, input_rows_count);
    }

private:
    FunctionLike impl;
};

/// A special function that works like the following:
/// mapValueLike(pattern, key, value) <=> value LIKE pattern
/// It is used to mimic lambda: (key, value) -> value LIKE pattern.
class FunctionMapValueLike final : public IFunction
{
public:
FunctionMapValueLike() : impl(/*context*/ nullptr) {} /// nullptr because getting a context here is hard and FunctionLike doesn't need context
    [[nodiscard]] String getName() const override { return "mapValueLike"; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 3; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    /// The key of the map is not used, so it can be of any type, including `Nothing`, and the result is still `UInt8`.
    [[nodiscard]] bool useDefaultImplementationForNothing() const override { return false; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        DataTypes new_arguments{arguments[2], arguments[0]};
        return impl.getReturnTypeImpl(new_arguments);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        ColumnsWithTypeAndName new_arguments{arguments[2], arguments[0]};
        return impl.executeImpl(new_arguments, result_type, input_rows_count);
    }

private:
    FunctionLike impl;
};

/// Adapter for map*KeyLike functions.
/// It extracts nested Array(Tuple(key, value)) from Map columns
/// and prepares ColumnFunction as first argument which works
/// like lambda (k, v) -> k LIKE pattern to pass it to the nested
/// function derived from FunctionArrayMapped.
template <typename Name, bool returns_map, size_t position>
struct MapLikeAdapter
{
    static_assert(position <= 1, "position of Map subcolumn must be 0 or 1");

    /// The SQL-level signature is `(Map, String pattern)`; the lambda is constructed internally,
    /// so the first user-facing argument is not a lambda.
    static constexpr bool first_argument_is_lambda = false;

    /// These functions match keys/values with `LIKE`, which is defined only for String/FixedString.
    /// Their LowCardinality handling is left to the generic machinery (nested LowCardinality is not
    /// preserved), except for the specialized path in executeWithLowCardinalityColumns.
    static constexpr bool preserve_low_cardinality = false;

    static void checkTypes(const DataTypes & types)
    {
        if (types.size() != 2)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Number of arguments for function {} doesn't match: passed {}, should be 2",
                Name::name, types.size());

        const auto * map_type = checkAndGetDataType<DataTypeMap>(types[0].get());
        if (!map_type)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "First argument for function {} must be a Map", Name::name);

        if (!isStringOrFixedString(removeLowCardinality(types[1])))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Second argument for function {} must be String or FixedString", Name::name);

        auto subcolumn_type = removeLowCardinality(position == 0 ? map_type->getKeyType() : map_type->getValueType());

        if (!isStringOrFixedString(subcolumn_type))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "{} type of map for function {} must be String or FixedString", position == 0 ? "Key" : "Value", Name::name);
    }

    static void extractNestedTypes(DataTypes & types)
    {
        checkTypes(types);
        const auto & map_type = assert_cast<const DataTypeMap &>(*types[0]);
        auto pattern_type = removeLowCardinality(types[1]);
        auto key_type = recursiveRemoveLowCardinality(map_type.getKeyType());
        auto value_type = recursiveRemoveLowCardinality(map_type.getValueType());

        DataTypes lambda_argument_types{pattern_type, key_type, value_type};

        DataTypePtr result_type;

        if constexpr (position == 0)
            result_type = FunctionMapKeyLike().getReturnTypeImpl(lambda_argument_types);
        else
            result_type = FunctionMapValueLike().getReturnTypeImpl(lambda_argument_types);

        DataTypes argument_types{key_type, value_type};
        auto function_type = make_intrusive<DataTypeFunction>(argument_types, result_type);

        types = {function_type, make_intrusive<DataTypeMap>(key_type, value_type)};
        MapToNestedAdapter<Name, returns_map>::extractNestedTypes(types);
    }

    static void extractNestedTypesAndColumns(ColumnsWithTypeAndName & arguments, bool enable_lazy_columns_replication)
    {
        checkTypes(DataTypes{std::from_range_t{}, arguments | std::views::transform([](auto & elem) { return elem.type; })});
        convertLowCardinalityColumnsToFull(arguments);

        const auto & map_type = assert_cast<const DataTypeMap &>(*arguments[0].type);
        const auto & pattern_arg = arguments[1];

        ColumnPtr function_column;

        std::shared_ptr<IFunction> function;

        if constexpr (position == 0)
            function = std::make_shared<FunctionMapKeyLike>();
        else
            function = std::make_shared<FunctionMapValueLike>();

        DataTypes lambda_argument_types{pattern_arg.type, map_type.getKeyType(), map_type.getValueType()};
        auto result_type = function->getReturnTypeImpl(lambda_argument_types);

        DataTypes argument_types{map_type.getKeyType(), map_type.getValueType()};
        auto function_type = make_intrusive<DataTypeFunction>(argument_types, result_type);

        if (pattern_arg.column)
        {
            /// Here we create ColumnFunction with already captured pattern column.
            /// Nested function will append keys and values column and it will work as desired lambda.
            auto function_base = std::make_shared<FunctionToFunctionBaseAdaptor>(function, lambda_argument_types, result_type);
            function_column = ColumnFunction::create(
                pattern_arg.column->size(),
                std::move(function_base),
                ColumnsWithTypeAndName{pattern_arg},
                /*is_short_circuit_argument_=*/ false,
                /*is_function_compiled_=*/ false,
                /*recursively_convert_result_to_full_column_if_low_cardinality_=*/ false,
                /*allow_lazy_replicated_captures_=*/ enable_lazy_columns_replication);
        }

        ColumnWithTypeAndName function_arg{function_column, function_type, position == 0 ? "__function_map_key_like" :  "__function_map_value_like"};
        arguments = {function_arg, arguments[0]};
        MapToNestedAdapter<Name, returns_map>::extractNestedTypesAndColumns(arguments);
    }

    static ColumnPtr executeWithLowCardinalityColumns(
        const ColumnsWithTypeAndName & arguments,
        const DataTypePtr &,
        size_t input_rows_count)
    {
        /// This fast path builds one dictionary-match bitmap for the whole block, so the LIKE pattern must be constant.
        /// Non-constant patterns remain supported by falling back to the generic LowCardinality handling below.
        if (arguments.size() != 2 || !arguments[0].column || !arguments[1].column || !isColumnConst(*arguments[1].column))
            return nullptr;

        if (getNullPresense(arguments).has_nullable)
            return nullptr;

        /// The generic LowCardinality handling already supports LowCardinality(String) patterns.
        /// Keep this specialized path to ordinary constant patterns, which can be cloned directly for dictionary evaluation.
        if (typeid_cast<const DataTypeLowCardinality *>(arguments[1].type.get()))
            return nullptr;

        DataTypes types;
        types.reserve(arguments.size());
        for (const auto & argument : arguments)
            types.push_back(argument.type);
        checkTypes(types);

        const auto * map_column = checkAndGetColumn<ColumnMap>(arguments[0].column.get());
        if (!map_column)
            return nullptr;

        const auto & map = *map_column;
        const auto * low_cardinality_column = typeid_cast<const ColumnLowCardinality *>(&map.getNestedData().getColumn(position));
        if (!low_cardinality_column)
            return nullptr;

        const auto & map_type = assert_cast<const DataTypeMap &>(*arguments[0].type);
        DataTypePtr selected_type = position == 0 ? map_type.getKeyType() : map_type.getValueType();
        DataTypePtr selected_dictionary_type = removeLowCardinality(selected_type);

        auto run_like_on_dictionary_values = [&](ColumnPtr dictionary_values)
        {
            auto pattern_column = arguments[1].column->cloneResized(dictionary_values->size());
            ColumnsWithTypeAndName like_arguments{
                {dictionary_values, selected_dictionary_type, ""},
                {std::move(pattern_column), arguments[1].type, ""},
            };

            FunctionLike like(/*context*/ nullptr);
            auto like_result_type = like.getReturnTypeImpl(DataTypes{selected_dictionary_type, arguments[1].type});
            return like.executeImpl(like_arguments, like_result_type, like_arguments[0].column->size());
        };

        auto dictionary_matches_column = LowCardinalityExecutionHelpers::dictionaryMatchesForSelectedIndexes(
            *low_cardinality_column, run_like_on_dictionary_values);
        const auto & dictionary_matches = assert_cast<const ColumnUInt8 &>(*dictionary_matches_column).getData();

        auto low_cardinality_view = LowCardinalityExecutionHelpers::LowCardinalityArrayView{
            .elements = *low_cardinality_column,
            .offsets = map.getNestedColumn().getOffsets(),
            .rows = input_rows_count,
        };
        if constexpr (returns_map)
        {
            auto filter_and_offsets = low_cardinality_view.filterByDictionaryMatches(dictionary_matches);
            auto filtered_nested_data = map.getNestedData().filter(filter_and_offsets.filter, filter_and_offsets.result_size);
            ColumnPtr filtered_map = ColumnMap::create(
                ColumnArray::create(std::move(filtered_nested_data), std::move(filter_and_offsets.offsets)));
            filtered_map = recursiveRemoveLowCardinality(filtered_map);
            return filtered_map;
        }
        else
        {
            return low_cardinality_view.existsByDictionaryMatches(dictionary_matches);
        }
    }

    static DataTypePtr extractResultType(const DataTypePtr & result_type)
    {
        return MapToNestedAdapter<Name, returns_map>::extractResultType(result_type);
    }

    static DataTypePtr wrapType(DataTypePtr type)
    {
        return MapToNestedAdapter<Name, returns_map>::wrapType(std::move(type));
    }

    static ColumnPtr wrapColumn(ColumnPtr column)
    {
        return MapToNestedAdapter<Name, returns_map>::wrapColumn(std::move(column));
    }
};

struct NameMapConcat
{
    static constexpr auto name = "mapConcat";
    /// Docs-only — keys/values across inputs are widened via `leastSupertype`
    /// (a `Map(K1, V1)` and a `Map(K2, V2)` produce `Map(leastSupertype(K1,
    /// K2), leastSupertype(V1, V2))`), which isn't expressible compactly in
    /// the DSL — kept on the adapter's nested-type path.
    static constexpr auto signature_documentation = "(Map(K : Any, V : Any), ...) -> Map(K, V)";
};
using FunctionMapConcat = FunctionMapToArrayAdapter<FunctionArrayConcat, MapToNestedAdapter<NameMapConcat>, NameMapConcat>;

struct NameMapKeys
{
    static constexpr auto name = "mapKeys";
    static constexpr auto signature = "(Map(K : Any, V : Any)) -> Array(K)";
};
using FunctionMapKeys = FunctionMapToArrayAdapter<FunctionIdentity, MapToSubcolumnAdapter<NameMapKeys, 0>, NameMapKeys>;

struct NameMapValues
{
    static constexpr auto name = "mapValues";
    static constexpr auto signature = "(Map(K : Any, V : Any)) -> Array(V)";
};
using FunctionMapValues = FunctionMapToArrayAdapter<FunctionIdentity, MapToSubcolumnAdapter<NameMapValues, 1>, NameMapValues>;

struct NameMapEntries
{
    static constexpr auto name = "mapEntries";
    /// Docs-only — the result tuple has named elements `key` and `value`,
    /// which the DSL's `Tuple(...)` return type doesn't express.
    static constexpr auto signature_documentation = "(Map(K : Any, V : Any)) -> Array(Tuple(K, V))";
};
using FunctionMapEntries = FunctionMapToArrayAdapter<FunctionIdentity, MapEntriesAdapter<NameMapEntries>, NameMapEntries>;

struct NameMapContainsKey
{
    static constexpr auto name = "mapContainsKey";
    /// Docs-only — the legacy adapter uses `leastSupertype(K, search_type)`
    /// to allow searches whose value is castable to the key type (e.g.
    /// `mapContains(Map(Int32, ...), 'abc')` → `NO_COMMON_TYPE`). A
    /// DSL-authoritative `(Map(K, V), K) -> UInt8` would tighten this
    /// to require an exact key-type match.
    static constexpr auto signature_documentation = "(Map(K : Any, V : Any), K) -> UInt8";
};
using FunctionMapContainsKey = FunctionMapToArrayAdapter<FunctionArrayIndex<HasAction, NameMapContainsKey>, MapToSubcolumnAdapter<NameMapContainsKey, 0>, NameMapContainsKey>;

struct NameMapContainsValue
{
    static constexpr auto name = "mapContainsValue";
    /// Docs-only — same `leastSupertype` reason as `mapContainsKey`.
    static constexpr auto signature_documentation = "(Map(K : Any, V : Any), V) -> UInt8";
};
using FunctionMapContainsValue = FunctionMapToArrayAdapter<FunctionArrayIndex<HasAction, NameMapContainsValue>, MapToSubcolumnAdapter<NameMapContainsValue, 1>, NameMapContainsValue>;

struct NameMapFilter
{
    static constexpr auto name = "mapFilter";
    /// Docs-only — the lambda's argument types are bound after the adapter
    /// unwraps `Map(K, V)` into `Tuple(K, V)`-element-wise, which the DSL
    /// can't model in advance.
    static constexpr auto signature_documentation = "(Function((Any, Any), MaybeNullable(UInt8) | NULL | IsNothing), Map(K : Any, V : Any)) -> Map(K, V)";
};
using FunctionMapFilter = FunctionMapToArrayAdapter<FunctionArrayFilter, MapToNestedAdapter<NameMapFilter>, NameMapFilter>;

struct NameMapApply
{
    static constexpr auto name = "mapApply";
    /// Docs-only — same lambda-unwrap reason as `mapFilter`.
    static constexpr auto signature_documentation = "(Function((Any, Any), Tuple(K2 : Any, V2 : Any)), Map(Any, Any)) -> Map(K2, V2)";
};
using FunctionMapApply = FunctionMapToArrayAdapter<FunctionArrayMap, MapToNestedAdapter<NameMapApply>, NameMapApply>;

struct NameMapExists
{
    static constexpr auto name = "mapExists";
    /// Docs-only — same lambda-unwrap reason as `mapFilter`.
    static constexpr auto signature_documentation = "(Function((Any, Any), MaybeNullable(UInt8) | NULL | IsNothing), Map(Any, Any)) -> UInt8";
};
using FunctionMapExists = FunctionMapToArrayAdapter<FunctionArrayExists, MapToNestedAdapter<NameMapExists, false>, NameMapExists>;

struct NameMapAll
{
    static constexpr auto name = "mapAll";
    /// Docs-only — same lambda-unwrap reason as `mapFilter`.
    static constexpr auto signature_documentation = "(Function((Any, Any), MaybeNullable(UInt8) | NULL | IsNothing), Map(Any, Any)) -> UInt8";
};
using FunctionMapAll = FunctionMapToArrayAdapter<FunctionArrayAll, MapToNestedAdapter<NameMapAll, false>, NameMapAll>;

struct NameMapContainsKeyLike
{
    static constexpr auto name = "mapContainsKeyLike";
    /// Docs-only, like the sibling `map*Like` functions: `MapLikeAdapter::checkTypes` stays
    /// authoritative, as it requires a `String` / `FixedString` key and accepts a `FixedString` pattern.
    static constexpr auto signature_documentation = "(Map(Any, Any), String) -> UInt8";
};
using FunctionMapContainsKeyLike = FunctionWithLowCardinalityFastPath<
    FunctionMapToArrayAdapter<FunctionArrayExists, MapLikeAdapter<NameMapContainsKeyLike, false, 0>, NameMapContainsKeyLike>>;

struct NameMapContainsValueLike
{
    static constexpr auto name = "mapContainsValueLike";
    static constexpr auto signature_documentation = "(Map(Any, Any), String) -> UInt8";
};
using FunctionMapContainsValueLike = FunctionWithLowCardinalityFastPath<
    FunctionMapToArrayAdapter<FunctionArrayExists, MapLikeAdapter<NameMapContainsValueLike, false, 1>, NameMapContainsValueLike>>;

struct NameMapExtractKeyLike
{
    static constexpr auto name = "mapExtractKeyLike";
    static constexpr auto signature_documentation = "(Map(K : Any, V : Any), String) -> Map(K, V)";
};
using FunctionMapExtractKeyLike = FunctionWithLowCardinalityFastPath<
    FunctionMapToArrayAdapter<FunctionArrayFilter, MapLikeAdapter<NameMapExtractKeyLike, true, 0>, NameMapExtractKeyLike>>;

struct NameMapExtractValueLike
{
    static constexpr auto name = "mapExtractValueLike";
    static constexpr auto signature_documentation = "(Map(K : Any, V : Any), String) -> Map(K, V)";
};
using FunctionMapExtractValueLike = FunctionWithLowCardinalityFastPath<
    FunctionMapToArrayAdapter<FunctionArrayFilter, MapLikeAdapter<NameMapExtractValueLike, true, 1>, NameMapExtractValueLike>>;

struct NameMapSort
{
    static constexpr auto name = "mapSort";
    /// Docs-only — lambda-form requires `Tuple(K, V)`-element unwrap.
    static constexpr auto signature_documentation =
        "(Function((Any, Any), Any), Map(K : Any, V : Any)) -> Map(K, V)"
        " OR (Map(K : Any, V : Any)) -> Map(K, V)";
};
struct NameMapReverseSort
{
    static constexpr auto name = "mapReverseSort";
    static constexpr auto signature_documentation =
        "(Function((Any, Any), Any), Map(K : Any, V : Any)) -> Map(K, V)"
        " OR (Map(K : Any, V : Any)) -> Map(K, V)";
};
struct NameMapPartialSort
{
    static constexpr auto name = "mapPartialSort";
    static constexpr auto signature_documentation =
        "(Function((Any, Any), Any), UInt | Int, Map(K : Any, V : Any)) -> Map(K, V)"
        " OR (UInt | Int, Map(K : Any, V : Any)) -> Map(K, V)";
};
struct NameMapPartialReverseSort
{
    static constexpr auto name = "mapPartialReverseSort";
    static constexpr auto signature_documentation =
        "(Function((Any, Any), Any), UInt | Int, Map(K : Any, V : Any)) -> Map(K, V)"
        " OR (UInt | Int, Map(K : Any, V : Any)) -> Map(K, V)";
};

using FunctionMapSort = FunctionMapToArrayAdapter<FunctionArraySort, MapToNestedAdapter<NameMapSort>, NameMapSort>;
using FunctionMapReverseSort = FunctionMapToArrayAdapter<FunctionArrayReverseSort, MapToNestedAdapter<NameMapReverseSort>, NameMapReverseSort>;
using FunctionMapPartialSort = FunctionMapToArrayAdapter<FunctionArrayPartialSort, MapToNestedAdapter<NameMapPartialSort>, NameMapPartialSort>;
using FunctionMapPartialReverseSort = FunctionMapToArrayAdapter<FunctionArrayPartialReverseSort, MapToNestedAdapter<NameMapPartialReverseSort>, NameMapPartialReverseSort>;

enum class MapKeySelectionMode
{
    IncludeMatches,
    ExcludeMatches,
};

/// Apply a key comparison to the entry mask for both mapPick and mapRemove.
/// A common supertype supports Column comparisons, including NaN equality.
/// isDistinctFrom also handles comparable types without a common supertype.
template <MapKeySelectionMode mode>
void updateMapKeySelection(
    const ColumnPtr & map_keys,
    const DataTypePtr & key_type,
    const ColumnWithTypeAndName & requested_key,
    const ColumnArray & nested_map,
    const FunctionOverloadResolverPtr & distinct_resolver,
    PaddedPODArray<UInt8> & keep_data)
{
    const auto requested_column = recursiveRemoveLowCardinality(requested_key.column);
    const auto requested_type = recursiveRemoveLowCardinality(requested_key.type);
    auto replicated_key = requested_column->replicate(nested_map.getOffsets());

    const auto update = [&keep_data](size_t i, bool matches)
    {
        if constexpr (mode == MapKeySelectionMode::IncludeMatches)
            keep_data[i] |= static_cast<UInt8>(matches);
        else
            keep_data[i] &= static_cast<UInt8>(!matches);
    };

    if (const auto comparison_type = tryGetLeastSupertype(DataTypes{key_type, requested_type}))
    {
        const auto comparison_keys = castColumn(
            ColumnWithTypeAndName{map_keys, key_type, "key"}, comparison_type);
        replicated_key = castColumn(
            ColumnWithTypeAndName{replicated_key, requested_type, "requested_key"}, comparison_type);

        if (const auto * constant_key = checkAndGetColumn<ColumnConst>(replicated_key.get()))
        {
            PaddedPODArray<Int8> compare_results;
            comparison_keys->compareColumn(
                constant_key->getDataColumn(),
                0,
                nullptr,
                compare_results,
                /* direction = */ 1,
                /* nan_direction_hint = */ 1);

            for (size_t i = 0; i < keep_data.size(); ++i)
                update(i, compare_results[i] == 0);
        }
        else
        {
            for (size_t i = 0; i < keep_data.size(); ++i)
                update(i, comparison_keys->compareAt(i, i, *replicated_key, 1) == 0);
        }
    }
    else
    {
        /// isDistinctFrom compares NULLs as values and treats NaNs as distinct.
        ColumnsWithTypeAndName comparison_arguments{
            {map_keys, key_type, "key"},
            {replicated_key, requested_type, "requested_key"}};
        auto comparison = distinct_resolver->build(comparison_arguments);
        auto distinct = comparison->execute(
            comparison_arguments, comparison->getResultType(), keep_data.size(), /* dry_run = */ false);
        distinct = distinct->convertToFullColumnIfConst();
        const auto & distinct_data = assert_cast<const ColumnUInt8 &>(*distinct).getData();

        for (size_t i = 0; i < keep_data.size(); ++i)
            update(i, distinct_data[i] == 0);
    }
}

class FunctionMapRemove final : public IFunction
{
public:
    static constexpr auto name = "mapRemove";

    static FunctionPtr create(ContextPtr context)
    {
        return std::make_shared<FunctionMapRemove>(context);
    }

    explicit FunctionMapRemove(const ContextPtr & context)
        : is_distinct_from_resolver(FunctionFactory::instance().get("isDistinctFrom", context))
    {
    }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForNothing() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return false; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        const auto * map_type = checkAndGetDataType<DataTypeMap>(arguments[0].get());
        if (!map_type)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "First argument for function {} must be a Map, found {}", getName(), arguments[0]->getName());

        const auto key_type = recursiveRemoveLowCardinality(map_type->getKeyType());
        const auto remove_key_type = recursiveRemoveLowCardinality(arguments[1]);
        is_distinct_from_resolver->getReturnType({
            {nullptr, key_type, "key"},
            {nullptr, remove_key_type, "remove_key"}});
        return arguments[0];
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t) const override
    {
        auto map_column = arguments[0].column->convertToFullColumnIfConst();
        const auto & map = assert_cast<const ColumnMap &>(*map_column);
        const auto & nested_map = map.getNestedColumn();

        if (nested_map.getData().empty())
            return map_column;

        const auto & map_type = assert_cast<const DataTypeMap &>(*arguments[0].type);
        const auto key_column = recursiveRemoveLowCardinality(map.getNestedData().getColumnPtr(0));
        const auto key_type = recursiveRemoveLowCardinality(map_type.getKeyType());

        auto keep = ColumnUInt8::create(key_column->size(), UInt8(1));
        updateMapKeySelection<MapKeySelectionMode::ExcludeMatches>(
            key_column, key_type, arguments[1], nested_map, is_distinct_from_resolver, keep->getData());

        auto filtered_nested_map = ArrayFilterImpl::execute(nested_map, std::move(keep));
        return ColumnMap::create(std::move(filtered_nested_map));
    }

private:
    FunctionOverloadResolverPtr is_distinct_from_resolver;
};

class FunctionMapPick final : public IFunction
{
public:
    static constexpr auto name = "mapPick";

    static FunctionPtr create(ContextPtr context)
    {
        return std::make_shared<FunctionMapPick>(context);
    }

    explicit FunctionMapPick(const ContextPtr & context)
        : is_distinct_from_resolver(FunctionFactory::instance().get("isDistinctFrom", context))
    {
    }

    String getName() const override { return name; }
    bool isVariadic() const override { return true; }
    size_t getNumberOfArguments() const override { return 0; }
    bool useDefaultImplementationForNulls() const override { return false; }
    bool useDefaultImplementationForNothing() const override { return false; }
    bool useDefaultImplementationForConstants() const override { return true; }
    bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }
    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return false; }

    DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        if (arguments.size() < 2)
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Function {} requires at least 2 arguments, passed {}",
                getName(),
                arguments.size());

        const auto * map_type = checkAndGetDataType<DataTypeMap>(arguments[0].get());
        if (!map_type)
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "First argument for function {} must be a Map, found {}",
                getName(),
                arguments[0]->getName());

        const auto key_type = recursiveRemoveLowCardinality(map_type->getKeyType());
        for (size_t i = 1; i < arguments.size(); ++i)
        {
            const auto pick_key_type = recursiveRemoveLowCardinality(arguments[i]);
            is_distinct_from_resolver->getReturnType({
                {nullptr, key_type, "key"},
                {nullptr, pick_key_type, "pick_key"}});
        }

        return arguments[0];
    }

    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t) const override
    {
        auto map_column = arguments[0].column->convertToFullColumnIfConst();
        const auto & map = assert_cast<const ColumnMap &>(*map_column);
        const auto & nested_map = map.getNestedColumn();

        if (nested_map.getData().empty())
            return map_column;

        const auto & map_type = assert_cast<const DataTypeMap &>(*arguments[0].type);
        const auto key_column = recursiveRemoveLowCardinality(map.getNestedData().getColumnPtr(0));
        const auto key_type = recursiveRemoveLowCardinality(map_type.getKeyType());

        auto keep = ColumnUInt8::create(key_column->size(), UInt8(0));
        for (size_t i = 1; i < arguments.size(); ++i)
            updateMapKeySelection<MapKeySelectionMode::IncludeMatches>(
                key_column, key_type, arguments[i], nested_map, is_distinct_from_resolver, keep->getData());

        auto filtered_nested_map = ArrayFilterImpl::execute(nested_map, std::move(keep));
        return ColumnMap::create(std::move(filtered_nested_map));
    }

private:
    FunctionOverloadResolverPtr is_distinct_from_resolver;
};

REGISTER_FUNCTION(MapMiscellaneous)
{
    /// mapConcat documentation
    FunctionDocumentation::Description description_mapConcat = R"(
Concatenates multiple maps based on the equality of their keys.
If elements with the same key exist in more than one input map, all elements are added to the result map, but only the first one is accessible via operator [].
)";
    FunctionDocumentation::Syntax syntax_mapConcat = "mapConcat(maps)";
    FunctionDocumentation::Arguments arguments_mapConcat = {
        {"maps", "Arbitrarily many maps.", {"Map"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_mapConcat = {"Returns a map with concatenated maps passed as arguments.", {"Map"}};
    FunctionDocumentation::Examples examples_mapConcat = {
    {
        "Usage example",
        "SELECT mapConcat(map('k1', 'v1'), map('k2', 'v2'))",
        "{'k1':'v1','k2':'v2'}"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_mapConcat = {23, 4};
    FunctionDocumentation::Category category_mapConcat = FunctionDocumentation::Category::Map;
    FunctionDocumentation documentation_mapConcat = {description_mapConcat, syntax_mapConcat, arguments_mapConcat, {}, returned_value_mapConcat, examples_mapConcat, introduced_in_mapConcat, category_mapConcat};
    factory.registerFunction<FunctionMapConcat>(documentation_mapConcat);

    /// mapKeys documentation
    FunctionDocumentation::Description description_mapKeys = R"(
Returns the keys of a given map.
When the map isn't used anywhere else in the query, the function can read only the `keys` subcolumn instead of the entire map.
The query `SELECT mapKeys(m) FROM table` is transformed to `SELECT m.keys FROM table`.
This optimization is controlled by the [`optimize_functions_to_subcolumns`](/reference/settings/session-settings/optimize#optimize_functions_to_subcolumns) setting, which is enabled by default.
)";
    FunctionDocumentation::Syntax syntax_mapKeys = "mapKeys(map)";
    FunctionDocumentation::Arguments arguments_mapKeys = {
        {"map", "Map to extract keys from.", {"Map(K, V)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_mapKeys = {"Returns array containing all keys from the map.", {"Array(T)"}};
    FunctionDocumentation::Examples examples_mapKeys = {
    {
        "Usage example",
        "SELECT mapKeys(map('k1', 'v1', 'k2', 'v2'))",
        "['k1','k2']"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_mapKeys = {21, 2};
    FunctionDocumentation::Category category_mapKeys = FunctionDocumentation::Category::Map;
    FunctionDocumentation documentation_mapKeys = {description_mapKeys, syntax_mapKeys, arguments_mapKeys, {}, returned_value_mapKeys, examples_mapKeys, introduced_in_mapKeys, category_mapKeys};
    factory.registerFunction<FunctionMapKeys>(documentation_mapKeys);
    factory.registerAlias("map_keys", "mapKeys", FunctionFactory::Case::Insensitive);

    /// mapValues documentation
    FunctionDocumentation::Description description_mapValues = R"(
Returns the values of a given map.
When the map isn't used anywhere else in the query, the function can read only the `values` subcolumn instead of the entire map.
The query `SELECT mapValues(m) FROM table` is transformed to `SELECT m.values FROM table`.
This optimization is controlled by the [`optimize_functions_to_subcolumns`](/reference/settings/session-settings/optimize#optimize_functions_to_subcolumns) setting, which is enabled by default.
)";
    FunctionDocumentation::Syntax syntax_mapValues = "mapValues(map)";
    FunctionDocumentation::Arguments arguments_mapValues = {
        {"map", "Map to extract values from.", {"Map(K, V)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_mapValues = {"Returns an array containing all the values from the map.", {"Array(T)"}};
    FunctionDocumentation::Examples examples_mapValues = {
    {
        "Usage example",
        "SELECT mapValues(map('k1', 'v1', 'k2', 'v2'))",
        "['v1','v2']"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_mapValues = {21, 2};
    FunctionDocumentation::Category category_mapValues = FunctionDocumentation::Category::Map;
    FunctionDocumentation documentation_mapValues = {description_mapValues, syntax_mapValues, arguments_mapValues, {}, returned_value_mapValues, examples_mapValues, introduced_in_mapValues, category_mapValues};
    factory.registerFunction<FunctionMapValues>(documentation_mapValues);
    factory.registerAlias("map_values", "mapValues", FunctionFactory::Case::Insensitive);

    /// mapEntries documentation
    FunctionDocumentation::Description description_mapEntries = R"(
Returns the key-value pairs of a map as an array of named tuples with fields `key` and `value`.
Duplicate keys are preserved.
)";
    FunctionDocumentation::Syntax syntax_mapEntries = "mapEntries(map)";
    FunctionDocumentation::Arguments arguments_mapEntries = {
        {"map", "Map to extract entries from.", {"Map(K, V)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_mapEntries = {"Returns an array containing the key-value pairs from the map.", {"Array(Tuple(key K, value V))"}};
    FunctionDocumentation::Examples examples_mapEntries = {
    {
        "Usage example",
        "SELECT mapEntries(map('k1', 'v1', 'k2', 'v2'))",
        "[('k1','v1'),('k2','v2')]"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_mapEntries = {26, 10};
    FunctionDocumentation::Category category_mapEntries = FunctionDocumentation::Category::Map;
    FunctionDocumentation documentation_mapEntries = {description_mapEntries, syntax_mapEntries, arguments_mapEntries, {}, returned_value_mapEntries, examples_mapEntries, introduced_in_mapEntries, category_mapEntries};
    factory.registerFunction<FunctionMapEntries>(documentation_mapEntries);

    /// mapContainsKey documentation
    FunctionDocumentation::Description description_mapContainsKey = R"(
Determines if a key is contained in a map.
)";
    FunctionDocumentation::Syntax syntax_mapContainsKey = "mapContainsKey(map, key)";
    FunctionDocumentation::Arguments arguments_mapContainsKey = {
        {"map", "Map to search in.", {"Map(K, V)"}},
        {"key", "Key to search for. Type must match the key type of the map.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_mapContainsKey = {"Returns 1 if map contains key, 0 if not.", {"UInt8"}};
    FunctionDocumentation::Examples examples_mapContainsKey = {
    {
        "Usage example",
        "SELECT mapContainsKey(map('k1', 'v1', 'k2', 'v2'), 'k1')",
        "1"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_mapContainsKey = {21, 2};
    FunctionDocumentation::Category category_mapContainsKey = FunctionDocumentation::Category::Map;
    FunctionDocumentation documentation_mapContainsKey = {description_mapContainsKey, syntax_mapContainsKey, arguments_mapContainsKey, {}, returned_value_mapContainsKey, examples_mapContainsKey, introduced_in_mapContainsKey, category_mapContainsKey};
    factory.registerFunction<FunctionMapContainsKey>(documentation_mapContainsKey);

    factory.registerAlias("mapContains", "mapContainsKey", FunctionFactory::Case::Sensitive);

    /// mapContainsValue documentation
    FunctionDocumentation::Description description_mapContainsValue = R"(
Determines if a value is contained in a map.
)";
    FunctionDocumentation::Syntax syntax_mapContainsValue = "mapContainsValue(map, value)";
    FunctionDocumentation::Arguments arguments_mapContainsValue = {
        {"map", "Map to search in.", {"Map(K, V)"}},
        {"value", "Value to search for. Type must match the value type of map.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_mapContainsValue = {"Returns `1` if the map contains the value, `0` if not.", {"UInt8"}};
    FunctionDocumentation::Examples examples_mapContainsValue = {
    {
        "Usage example",
        "SELECT mapContainsValue(map('k1', 'v1', 'k2', 'v2'), 'v1')",
        "1"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_mapContainsValue = {25, 6};
    FunctionDocumentation::Category category_mapContainsValue = FunctionDocumentation::Category::Map;
    FunctionDocumentation documentation_mapContainsValue = {description_mapContainsValue, syntax_mapContainsValue, arguments_mapContainsValue, {}, returned_value_mapContainsValue, examples_mapContainsValue, introduced_in_mapContainsValue, category_mapContainsValue};
    factory.registerFunction<FunctionMapContainsValue>(documentation_mapContainsValue);

    /// mapFilter documentation
    FunctionDocumentation::Description description_mapFilter = R"(
Filters a map by applying a function to each map element.
)";
    FunctionDocumentation::Syntax syntax_mapFilter = "mapFilter(func, map)";
    FunctionDocumentation::Arguments arguments_mapFilter = {
        {"func", "Lambda function.", {"Lambda function"}},
        {"map", "Map to filter.", {"Map(K, V)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_mapFilter = {"Returns a map containing only the elements in the map for which `func` returns something other than `0`.", {"Map(K, V)"}};
    FunctionDocumentation::Examples examples_mapFilter = {
    {
        "Usage example",
        "SELECT mapFilter((k, v) -> v > 1, map('k1', 1, 'k2', 2))",
        "{'k2':2}"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_mapFilter = {22, 3};
    FunctionDocumentation::Category category_mapFilter = FunctionDocumentation::Category::Map;
    FunctionDocumentation documentation_mapFilter = {description_mapFilter, syntax_mapFilter, arguments_mapFilter, {}, returned_value_mapFilter, examples_mapFilter, introduced_in_mapFilter, category_mapFilter};
    factory.registerFunction<FunctionMapFilter>(documentation_mapFilter);

    FunctionDocumentation::Description description_mapRemove = R"(
Removes all entries from a map whose key equals the specified key. If several entries have the same key, all matching entries are removed.
NULLs are compared as values: a NULL removal key does not match a non-NULL key, and NULL components in composite keys match other NULL components.
For key types with a common supertype, NaN keys follow map lookup semantics, so a NaN removal key matches a NaN map key.
)";
    FunctionDocumentation::Syntax syntax_mapRemove = "mapRemove(map, key)";
    FunctionDocumentation::Arguments arguments_mapRemove = {
        {"map", "Map to remove matching entries from.", {"Map(K, V)"}},
        {"key", "Key whose matching entries are removed. Type must be comparable with the key type of the map.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_mapRemove = {"Returns the map with all entries whose key does not match the specified key.", {"Map(K, V)"}};
    FunctionDocumentation::Examples examples_mapRemove = {
        {
            "Usage example",
            "SELECT mapRemove(map('k1', 1, 'k2', 2), 'k1')",
            "{'k2':2}"
        }
    };
    FunctionDocumentation::IntroducedIn introduced_in_mapRemove = {26, 10};
    FunctionDocumentation::Category category_mapRemove = FunctionDocumentation::Category::Map;
    FunctionDocumentation documentation_mapRemove = {description_mapRemove, syntax_mapRemove, arguments_mapRemove, {}, returned_value_mapRemove, examples_mapRemove, introduced_in_mapRemove, category_mapRemove};
    factory.registerFunction<FunctionMapRemove>(documentation_mapRemove);

    FunctionDocumentation::Description description_mapPick = R"(
Returns a map containing all entries whose key equals at least one of the specified keys.
Missing keys are ignored, duplicate requested keys have no additional effect, and all matching duplicate entries in the input map are preserved.
The relative order of entries from the input map is preserved.
NULLs are compared as values: a NULL requested key does not match a non-NULL key, and NULL components in composite keys match other NULL components.
For key types with a common supertype, a NaN requested key matches a NaN map key, including NaN components in composite keys.
)";
    FunctionDocumentation::Syntax syntax_mapPick = "mapPick(map, key1 [, key2, ...])";
    FunctionDocumentation::Arguments arguments_mapPick = {
        {"map", "Map to select matching entries from.", {"Map(K, V)"}},
        {"key1 [, key2, ...]", "One or more keys to keep. Each key type must be comparable with the key type of the map.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_mapPick = {"Returns the map with entries whose key matches at least one specified key.", {"Map(K, V)"}};
    FunctionDocumentation::Examples examples_mapPick = {
        {
            "Usage example",
            "SELECT mapPick(map('k1', 1, 'k2', 2, 'k3', 3), 'k1', 'k3')",
            "{'k1':1,'k3':3}"
        }
    };
    FunctionDocumentation::IntroducedIn introduced_in_mapPick = {26, 10};
    FunctionDocumentation::Category category_mapPick = FunctionDocumentation::Category::Map;
    FunctionDocumentation documentation_mapPick = {description_mapPick, syntax_mapPick, arguments_mapPick, {}, returned_value_mapPick, examples_mapPick, introduced_in_mapPick, category_mapPick};
    factory.registerFunction<FunctionMapPick>(documentation_mapPick);

    /// mapApply documentation
    FunctionDocumentation::Description description_mapApply = R"(
Applies a function to each element of a map.
)";
    FunctionDocumentation::Syntax syntax_mapApply = "mapApply(func, map)";
    FunctionDocumentation::Arguments arguments_mapApply = {
        {"func", "Lambda function.", {"Lambda function"}},
        {"map", "Map to apply function to.", {"Map(K, V)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_mapApply = {"Returns a new map obtained from the original map by application of `func` for each element.", {"Map(K, V)"}};
    FunctionDocumentation::Examples examples_mapApply = {
    {
        "Usage example",
        "SELECT mapApply((k, v) -> (k, v * 2), map('k1', 1, 'k2', 2))",
        "{'k1':2,'k2':4}"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_mapApply = {22, 3};
    FunctionDocumentation::Category category_mapApply = FunctionDocumentation::Category::Map;
    FunctionDocumentation documentation_mapApply = {description_mapApply, syntax_mapApply, arguments_mapApply, {}, returned_value_mapApply, examples_mapApply, introduced_in_mapApply, category_mapApply};
    factory.registerFunction<FunctionMapApply>(documentation_mapApply);

    /// mapExists documentation
    FunctionDocumentation::Description description_mapExists = R"(
Tests whether a condition holds for at least one key-value pair in a map.
`mapExists` is a higher-order function.
You can pass a lambda function to it as the first argument.
)";
    FunctionDocumentation::Syntax syntax_mapExists = "mapExists([func,] map)";
    FunctionDocumentation::Arguments arguments_mapExists = {
        {"func", "Optional. Lambda function.", {"Lambda function"}},
        {"map", "Map to check.", {"Map(K, V)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_mapExists = {"Returns `1` if at least one key-value pair satisfies the condition, `0` otherwise.", {"UInt8"}};
    FunctionDocumentation::Examples examples_mapExists = {
    {
        "Usage example",
        "SELECT mapExists((k, v) -> v = 1, map('k1', 1, 'k2', 2))",
        "1"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_mapExists = {23, 4};
    FunctionDocumentation::Category category_mapExists = FunctionDocumentation::Category::Map;
    FunctionDocumentation documentation_mapExists = {description_mapExists, syntax_mapExists, arguments_mapExists, {}, returned_value_mapExists, examples_mapExists, introduced_in_mapExists, category_mapExists};
    factory.registerFunction<FunctionMapExists>(documentation_mapExists);

    /// mapAll documentation
    FunctionDocumentation::Description description_mapAll = R"(
Tests whether a condition holds for all key-value pairs in a map.
`mapAll` is a higher-order function.
You can pass a lambda function to it as the first argument.
)";
    FunctionDocumentation::Syntax syntax_mapAll = "mapAll([func,] map)";
    FunctionDocumentation::Arguments arguments_mapAll = {
        {"func", "Lambda function.", {"Lambda function"}},
        {"map", "Map to check.", {"Map(K, V)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_mapAll = {"Returns `1` if all key-value pairs satisfy the condition, `0` otherwise.", {"UInt8"}};
    FunctionDocumentation::Examples examples_mapAll = {
    {
        "Usage example",
        "SELECT mapAll((k, v) -> v = 1, map('k1', 1, 'k2', 2))",
        "0"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_mapAll = {23, 4};
    FunctionDocumentation::Category category_mapAll = FunctionDocumentation::Category::Map;
    FunctionDocumentation documentation_mapAll = {description_mapAll, syntax_mapAll, arguments_mapAll, {}, returned_value_mapAll, examples_mapAll, introduced_in_mapAll, category_mapAll};
    factory.registerFunction<FunctionMapAll>(documentation_mapAll);

    /// mapSort documentation
    FunctionDocumentation::Description description_mapSort = R"(
Sorts the elements of a map in ascending order.
If the func function is specified, the sorting order is determined by the result of the func function applied to the keys and values of the map.
If `func` returns equal values for unequal elements, they keep their order in the map.
)";
    FunctionDocumentation::Syntax syntax_mapSort = "mapSort([func,] map)";
    FunctionDocumentation::Arguments arguments_mapSort = {
        {"func", "Optional. Lambda function.", {"Lambda function"}},
        {"map", "Map to sort.", {"Map(K, V)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_mapSort = {"Returns a map sorted in ascending order.", {"Map(K, V)"}};
    FunctionDocumentation::Examples examples_mapSort = {
    {
        "Usage example",
        "SELECT mapSort((k, v) -> v, map('k1', 3, 'k2', 1, 'k3', 2))",
        "{'k2':1,'k3':2,'k1':3}"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_mapSort = {23, 4};
    FunctionDocumentation::Category category_mapSort = FunctionDocumentation::Category::Map;
    FunctionDocumentation documentation_mapSort = {description_mapSort, syntax_mapSort, arguments_mapSort, {}, returned_value_mapSort, examples_mapSort, introduced_in_mapSort, category_mapSort};
    factory.registerFunction<FunctionMapSort>(documentation_mapSort);

    /// mapReverseSort documentation
    FunctionDocumentation::Description description_mapReverseSort = R"(
Sorts the elements of a map in descending order.
If the func function is specified, the sorting order is determined by the result of the func function applied to the keys and values of the map.
If `func` returns equal values for unequal elements, they keep their order in the map.
)";
    FunctionDocumentation::Syntax syntax_mapReverseSort = "mapReverseSort([func,] map)";
    FunctionDocumentation::Arguments arguments_mapReverseSort = {
        {"func", "Optional. Lambda function.", {"Lambda function"}},
        {"map", "Map to sort.", {"Map(K, V)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_mapReverseSort = {"Returns a map sorted in descending order.", {"Map(K, V)"}};
    FunctionDocumentation::Examples examples_mapReverseSort = {
    {
        "Usage example",
        "SELECT mapReverseSort((k, v) -> v, map('k1', 3, 'k2', 1, 'k3', 2))",
        "{'k1':3,'k3':2,'k2':1}"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_mapReverseSort = {23, 4};
    FunctionDocumentation::Category category_mapReverseSort = FunctionDocumentation::Category::Map;
    FunctionDocumentation documentation_mapReverseSort = {description_mapReverseSort, syntax_mapReverseSort, arguments_mapReverseSort, {}, returned_value_mapReverseSort, examples_mapReverseSort, introduced_in_mapReverseSort, category_mapReverseSort};
    factory.registerFunction<FunctionMapReverseSort>(documentation_mapReverseSort);

    /// mapPartialSort documentation
    FunctionDocumentation::Description description_mapPartialSort = R"(
Sorts the elements of a map in ascending order with additional limit argument allowing partial sorting.
If the func function is specified, the sorting order is determined by the result of the func function applied to the keys and values of the map.
)";
    FunctionDocumentation::Syntax syntax_mapPartialSort = "mapPartialSort([func,] limit, map)";
    FunctionDocumentation::Arguments arguments_mapPartialSort = {
        {"func", "Optional. Lambda function.", {"Lambda function"}},
        {"limit", "Elements in the range `[1..limit]` are sorted.", {"(U)Int*"}},
        {"map", "Map to sort.", {"Map(K, V)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_mapPartialSort = {"Returns a partially sorted map.", {"Map(K, V)"}};
    FunctionDocumentation::Examples examples_mapPartialSort = {
    {
        "Usage example",
        "SELECT mapPartialSort((k, v) -> v, 2, map('k1', 3, 'k2', 1, 'k3', 2))",
        "{'k2':1,'k3':2,'k1':3}"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_mapPartialSort = {23, 4};
    FunctionDocumentation::Category category_mapPartialSort = FunctionDocumentation::Category::Map;
    FunctionDocumentation documentation_mapPartialSort = {description_mapPartialSort, syntax_mapPartialSort, arguments_mapPartialSort, {}, returned_value_mapPartialSort, examples_mapPartialSort, introduced_in_mapPartialSort, category_mapPartialSort};
    factory.registerFunction<FunctionMapPartialSort>(documentation_mapPartialSort);

    /// mapPartialReverseSort documentation
    FunctionDocumentation::Description description_mapPartialReverseSort = R"(
Sorts the elements of a map in descending order with additional limit argument allowing partial sorting.
If the func function is specified, the sorting order is determined by the result of the func function applied to the keys and values of the map.
)";
    FunctionDocumentation::Syntax syntax_mapPartialReverseSort = "mapPartialReverseSort([func,] limit, map)";
    FunctionDocumentation::Arguments arguments_mapPartialReverseSort = {
        {"func", "Optional. Lambda function.", {"Lambda function"}},
        {"limit", "Elements in the range `[1..limit]` are sorted.", {"(U)Int*"}},
        {"map", "Map to sort.", {"Map(K, V)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_mapPartialReverseSort = {"Returns a partially sorted map in descending order.", {"Map(K, V)"}};
    FunctionDocumentation::Examples examples_mapPartialReverseSort = {
    {
        "Usage example",
        "SELECT mapPartialReverseSort((k, v) -> v, 2, map('k1', 3, 'k2', 1, 'k3', 2))",
        "{'k1':3,'k3':2,'k2':1}"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_mapPartialReverseSort = {23, 4};
    FunctionDocumentation::Category category_mapPartialReverseSort = FunctionDocumentation::Category::Map;
    FunctionDocumentation documentation_mapPartialReverseSort = {description_mapPartialReverseSort, syntax_mapPartialReverseSort, arguments_mapPartialReverseSort, {}, returned_value_mapPartialReverseSort, examples_mapPartialReverseSort, introduced_in_mapPartialReverseSort, category_mapPartialReverseSort};
    factory.registerFunction<FunctionMapPartialReverseSort>(documentation_mapPartialReverseSort);

    /// mapContainsKeyLike documentation
    FunctionDocumentation::Description description_mapContainsKeyLike = R"(
Checks whether map contains key `LIKE` specified pattern.
)";
    FunctionDocumentation::Syntax syntax_mapContainsKeyLike = "mapContainsKeyLike(map, pattern)";
    FunctionDocumentation::Arguments arguments_mapContainsKeyLike = {
        {"map", "Map to search in.", {"Map(K, V)"}},
        {"pattern", "Pattern to match keys against.", {"const String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_mapContainsKeyLike = {"Returns `1` if `map` contains a key matching `pattern`, `0` otherwise.", {"UInt8"}};
    FunctionDocumentation::Examples examples_mapContainsKeyLike = {
    {
        "Usage example",
        R"(
CREATE TABLE tab (a Map(String, String))
ENGINE = MergeTree
ORDER BY tuple();

INSERT INTO tab VALUES ({'abc':'abc','def':'def'}), ({'hij':'hij','klm':'klm'});

SELECT mapContainsKeyLike(a, 'a%') FROM tab;
        )",
        R"(
┌─mapContainsKeyLike(a, 'a%')─┐
│                           1 │
│                           0 │
└─────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_mapContainsKeyLike = {23, 4};
    FunctionDocumentation::Category category_mapContainsKeyLike = FunctionDocumentation::Category::Map;
    FunctionDocumentation documentation_mapContainsKeyLike = {description_mapContainsKeyLike, syntax_mapContainsKeyLike, arguments_mapContainsKeyLike, {}, returned_value_mapContainsKeyLike, examples_mapContainsKeyLike, introduced_in_mapContainsKeyLike, category_mapContainsKeyLike};
    factory.registerFunction<FunctionMapContainsKeyLike>(documentation_mapContainsKeyLike);

    /// mapContainsValueLike documentation
    FunctionDocumentation::Description description_mapContainsValueLike = R"(
Checks whether a map contains a value `LIKE` the specified pattern.
)";
    FunctionDocumentation::Syntax syntax_mapContainsValueLike = "mapContainsValueLike(map, pattern)";
    FunctionDocumentation::Arguments arguments_mapContainsValueLike = {
        {"map", "Map to search in.", {"Map(K, V)"}},
        {"pattern", "Pattern to match values against.", {"const String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_mapContainsValueLike = {"Returns `1` if `map` contains a value matching `pattern`, `0` otherwise.", {"UInt8"}};
    FunctionDocumentation::Examples examples_mapContainsValueLike = {
    {
        "Usage example",
        R"(
CREATE TABLE tab (a Map(String, String))
ENGINE = MergeTree
ORDER BY tuple();

INSERT INTO tab VALUES ({'abc':'abc','def':'def'}), ({'hij':'hij','klm':'klm'});

SELECT mapContainsValueLike(a, 'a%') FROM tab;
        )",
        R"(
┌─mapContainsValueLike(a, 'a%')─┐
│                             1 │
│                             0 │
└───────────────────────────────┘
        )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in_mapContainsValueLike = {25, 5};
    FunctionDocumentation::Category category_mapContainsValueLike = FunctionDocumentation::Category::Map;
    FunctionDocumentation documentation_mapContainsValueLike = {description_mapContainsValueLike, syntax_mapContainsValueLike, arguments_mapContainsValueLike, {}, returned_value_mapContainsValueLike, examples_mapContainsValueLike, introduced_in_mapContainsValueLike, category_mapContainsValueLike};
    factory.registerFunction<FunctionMapContainsValueLike>(documentation_mapContainsValueLike);

    /// mapExtractKeyLike documentation
    FunctionDocumentation::Description description_mapExtractKeyLike = R"(
Give a map with string keys and a `LIKE` pattern, this function returns a map with elements where the key matches the pattern.
)";
    FunctionDocumentation::Syntax syntax_mapExtractKeyLike = "mapExtractKeyLike(map, pattern)";
    FunctionDocumentation::Arguments arguments_mapExtractKeyLike = {
        {"map", "Map to extract from.", {"Map(K, V)"}},
        {"pattern", "Pattern to match keys against.", {"const String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_mapExtractKeyLike = {"Returns a map containing elements the key matching the specified pattern. If no elements match the pattern, an empty map is returned.", {"Map(K, V)"}};
    FunctionDocumentation::Examples examples_mapExtractKeyLike = {
    {
        "Usage example",
        R"(
CREATE TABLE tab (a Map(String, String))
ENGINE = MergeTree
ORDER BY tuple();

INSERT INTO tab VALUES ({'abc':'abc','def':'def'}), ({'hij':'hij','klm':'klm'});

SELECT mapExtractKeyLike(a, 'a%') FROM tab;
        )",
        R"(
┌─mapExtractKeyLike(a, 'a%')─┐
│ {'abc':'abc'}              │
│ {}                         │
└────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_mapExtractKeyLike = {23, 4};
    FunctionDocumentation::Category category_mapExtractKeyLike = FunctionDocumentation::Category::Map;
    FunctionDocumentation documentation_mapExtractKeyLike = {description_mapExtractKeyLike, syntax_mapExtractKeyLike, arguments_mapExtractKeyLike, {}, returned_value_mapExtractKeyLike, examples_mapExtractKeyLike, introduced_in_mapExtractKeyLike, category_mapExtractKeyLike};
    factory.registerFunction<FunctionMapExtractKeyLike>(documentation_mapExtractKeyLike);

    /// mapExtractValueLike documentation
    FunctionDocumentation::Description description_mapExtractValueLike = R"(
Given a map with string values and a `LIKE` pattern, this function returns a map with elements where the value matches the pattern.
)";
    FunctionDocumentation::Syntax syntax_mapExtractValueLike = "mapExtractValueLike(map, pattern)";
    FunctionDocumentation::Arguments arguments_mapExtractValueLike = {
        {"map", "Map to extract from.", {"Map(K, V)"}},
        {"pattern", "Pattern to match values against.", {"const String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_mapExtractValueLike = {"Returns a map containing elements the value matching the specified pattern. If no elements match the pattern, an empty map is returned.", {"Map(K, V)"}};
    FunctionDocumentation::Examples examples_mapExtractValueLike = {
    {
        "Usage example",
        R"(
CREATE TABLE tab (a Map(String, String))
ENGINE = MergeTree
ORDER BY tuple();

INSERT INTO tab VALUES ({'abc':'abc','def':'def'}), ({'hij':'hij','klm':'klm'});

SELECT mapExtractValueLike(a, 'a%') FROM tab;
        )",
        R"(
┌─mapExtractValueLike(a, 'a%')─┐
│ {'abc':'abc'}                │
│ {}                           │
└──────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_mapExtractValueLike = {25, 5};
    FunctionDocumentation::Category category_mapExtractValueLike = FunctionDocumentation::Category::Map;
    FunctionDocumentation documentation_mapExtractValueLike = {description_mapExtractValueLike, syntax_mapExtractValueLike, arguments_mapExtractValueLike, {}, returned_value_mapExtractValueLike, examples_mapExtractValueLike, introduced_in_mapExtractValueLike, category_mapExtractValueLike};
    factory.registerFunction<FunctionMapExtractValueLike>(documentation_mapExtractValueLike);
}

}
