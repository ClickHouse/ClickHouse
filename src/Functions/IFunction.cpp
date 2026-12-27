#include <Functions/FunctionDynamicAdaptor.h>
#include <Functions/FunctionVariantAdaptor.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNothing.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnsCommon.h>
#include <Core/Block.h>
#include <Core/Settings.h>
#include <Core/TypeId.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/FunctionSignature.h>
#include <DataTypes/Native.h>
#include <DataTypes/Utils.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Interpreters/Context.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Common/assert_cast.h>
#include <Common/Stopwatch.h>
#include <Common/typeid_cast.h>
#include <Common/VectorWithMemoryTracking.h>

#include "config.h"

#include <cstdlib>
#include <memory>
#include <algorithm>

#if USE_EMBEDDED_COMPILER
#    include <llvm/IR/IRBuilder.h>
#endif

namespace ProfileEvents
{
    extern const Event DefaultImplementationForNullsRows;
    extern const Event DefaultImplementationForNullsRowsWithNulls;
}

namespace DB
{

namespace Setting
{
extern const SettingsBool short_circuit_function_evaluation_for_nulls;
extern const SettingsDouble short_circuit_function_evaluation_for_nulls_threshold;
extern const SettingsBool use_variant_default_implementation_for_comparisons;
}

namespace ErrorCodes
{
extern const int BAD_FUNCTION_SIGNATURE;
extern const int ILLEGAL_COLUMN;
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
extern const int LOGICAL_ERROR;
extern const int NOT_IMPLEMENTED;
extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

namespace
{

bool allArgumentsAreConstants(const ColumnsWithTypeAndName & args)
{
    for (const auto & arg : args)
        if (!isColumnConst(*arg.column))
            return false;
    return true;
}

/// Whether any of the `Nullable` arguments actually holds a NULL among the first `input_rows_count`
/// rows. Cheaper than building the combined null map of all arguments, and it is all that is needed
/// to decide whether the null rows have to be filtered out before execution.
bool anyArgumentHasNullRows(const ColumnsWithTypeAndName & args, size_t input_rows_count)
{
    for (const auto & arg : args)
    {
        if (!arg.type->isNullable())
            continue;

        if (isColumnConst(*arg.column))
        {
            if (arg.column->onlyNull())
                return true;
            continue;
        }

        auto null_map = assert_cast<const ColumnNullable &>(*arg.column).tryGetNullMapData();
        if (null_map && !memoryIsZero(null_map->data(), 0, input_rows_count))
            return true;
    }

    return false;
}

/// Average size of the String values the rows use, counted once per row; 0 for other types.
size_t bytesPerRowOfUsedValues(const ColumnLowCardinality & column)
{
    const auto * strings = typeid_cast<const ColumnString *>(column.getDictionary().getNestedNotNullableColumn().get());
    const IColumn & positions = column.getIndexes();
    if (!strings || positions.empty())
        return 0;

    size_t bytes = 0;
    auto add = [&](const auto & data)
    {
        for (const auto position : data)
            bytes += strings->byteSizeAt(position);
    };
    if (const auto * positions8 = typeid_cast<const ColumnUInt8 *>(&positions))
        add(positions8->getData());
    else if (const auto * positions16 = typeid_cast<const ColumnUInt16 *>(&positions))
        add(positions16->getData());
    else if (const auto * positions32 = typeid_cast<const ColumnUInt32 *>(&positions))
        add(positions32->getData());
    else
        for (size_t row = 0; row < positions.size(); ++row)
            bytes += strings->byteSizeAt(positions.getUInt(row));
    return bytes / positions.size();
}

/// If the single-dictionary fast path applies (exactly one full LowCardinality argument and every
/// other argument constant), replace that column with its nested dictionary, resize the constants
/// to the dictionary size and return the dictionary indexes for the result. Otherwise return
/// nullptr and leave args unchanged: the declared LowCardinality result type may rest on a
/// constness that was lost at a pipeline boundary (e.g. a merged aggregation key), and the caller
/// falls back to full materialization.
/// It is a template on the profile pack of its caller, `executeWithoutSparseColumns`, so that every instantiation
/// of the caller has its own copy with a single caller. Then it is inlined into the plain (unprofiled) instantiation
/// the same way as without profiling, and the profiled instantiation does not change its stack frame.
template <FunctionExecutionProfilePointer... Profile>
ColumnPtr replaceLowCardinalityColumnByNestedAndGetDictionaryIndexes(
    ColumnsWithTypeAndName & args, bool can_be_executed_on_default_arguments, bool result_is_independent_of_values)
{
    /// Scan first, mutate after: a second LowCardinality column may be discovered after the first
    /// one, and args must stay intact for the caller's fallback.
    const ColumnLowCardinality * low_cardinality_column = nullptr;
    size_t low_cardinality_arg = 0;
    for (size_t i = 0; i < args.size(); ++i)
    {
        if (const auto * lc = checkAndGetColumn<ColumnLowCardinality>(args[i].column.get()))
        {
            if (low_cardinality_column)
                return nullptr;
            low_cardinality_column = lc;
            low_cardinality_arg = i;
        }
        else if (!isColumnConst(*args[i].column))
            return nullptr;
    }

    if (!low_cardinality_column)
        return nullptr;

    auto & column = args[low_cardinality_arg];
    const auto * low_cardinality_type = checkAndGetDataType<DataTypeLowCardinality>(column.type.get());
    if (!low_cardinality_type)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Incompatible type for LowCardinality column: {}", column.type->getName());

    /// A block can carry a dictionary much larger than itself; then only the keys its rows use are evaluated, unless the
    /// result does not depend on the values. That hashes the indexes and copies the used values. The ratio is where the
    /// cheapest functions break even (measured in #134030): `=` on short values at about 16 times the block's rows,
    /// `empty` at one more per 16 bytes of value, taken both as the dictionary's average and as the average over the rows.
    const size_t block_rows = low_cardinality_column->size();
    const auto & dictionary = low_cardinality_column->getDictionary();
    auto is_much_larger_than_block = [&](size_t value_bytes) { return dictionary.size() > (16 + value_bytes / 16) * block_rows; };
    const bool dictionary_is_much_larger_than_block = !result_is_independent_of_values && block_rows != 0
        && is_much_larger_than_block(dictionary.byteSize() / dictionary.size())
        && is_much_larger_than_block(bytesPerRowOfUsedValues(*low_cardinality_column));

    ColumnPtr indexes;
    if (can_be_executed_on_default_arguments && !dictionary_is_much_larger_than_block)
    {
        /// Normal case, when function can be executed on values' default.
        indexes = low_cardinality_column->getIndexesPtr();
        column.column = low_cardinality_column->getDictionary().getNestedColumn();
    }
    else
    {
        /// Large dictionary, or default value can't be used. Example: 1 % LowCardinality(Int).
        /// LowCardinality always contains default, so 1 % 0 will throw exception in normal case.
        auto dict_encoded = low_cardinality_column->getMinimalDictionaryEncodedColumn(0, block_rows);
        indexes = dict_encoded.indexes;
        column.column = dict_encoded.dictionary;
    }
    column.type = low_cardinality_type->getDictionaryType();

    /// Change size of constants.
    size_t num_rows = column.column->size();
    for (auto & arg : args)
    {
        if (const auto * column_const = checkAndGetColumn<ColumnConst>(arg.column.get()))
        {
            arg.column = ColumnConst::create(recursiveRemoveLowCardinality(column_const->getDataColumnPtr()), num_rows);
            arg.type = recursiveRemoveLowCardinality(arg.type);
        }
    }

    return indexes;
}

bool lowCardinalityStringArgumentHasRepeatedValues(const ColumnsWithTypeAndName & args, size_t input_rows_count)
{
    for (const auto & arg : args)
    {
        if (const auto * low_cardinality = checkAndGetColumn<ColumnLowCardinality>(arg.column.get()))
        {
            const IColumn * dictionary_values = low_cardinality->getDictionary().getNestedNotNullableColumn().get();
            return (typeid_cast<const ColumnString *>(dictionary_values) || typeid_cast<const ColumnFixedString *>(dictionary_values))
                && low_cardinality->getDictionary().size() * 2 <= input_rows_count;
        }
    }
    return false;
}

}

bool haveSameUsedArgumentNames(const IFunctionBase & lhs, const IFunctionBase & rhs)
{
    if (!lhs.dependsOnArgumentNames() && !rhs.dependsOnArgumentNames())
        return true;

    auto lhs_names = lhs.getUsedArgumentNames();
    auto rhs_names = rhs.getUsedArgumentNames();
    return lhs_names && rhs_names && *lhs_names == *rhs_names;
}

bool IExecutableFunction::isNullPropagating(const DataTypePtr & result_type) const
{
    return useDefaultImplementationForNulls() && isNullableOrLowCardinalityNullable(result_type);
}


template <FunctionExecutionProfilePointer... Profile>
ColumnPtr IExecutableFunction::defaultImplementationForConstantArguments(
    const ColumnsWithTypeAndName & args,
    const DataTypePtr & result_type,
    size_t input_rows_count,
    bool dry_run,
    Profile... profile) const
{
    ColumnNumbers arguments_to_remain_constants = getArgumentsThatAreAlwaysConstant();

    /// Check that these arguments are really constant.
    for (auto arg_num : arguments_to_remain_constants)
        if (arg_num < args.size() && !isColumnConst(*args[arg_num].column))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Argument at index {} for function {} must be constant", arg_num, getName());

    if (args.empty() || !useDefaultImplementationForConstants() || !allArgumentsAreConstants(args))
        return nullptr;

    ColumnsWithTypeAndName temporary_columns;
    bool have_converted_columns = false;

    size_t arguments_size = args.size();
    temporary_columns.reserve(arguments_size);
    for (size_t arg_num = 0; arg_num < arguments_size; ++arg_num)
    {
        const ColumnWithTypeAndName & column = args[arg_num];

        if (arguments_to_remain_constants.end()
            != std::find(arguments_to_remain_constants.begin(), arguments_to_remain_constants.end(), arg_num))
        {
            temporary_columns.emplace_back(ColumnWithTypeAndName{column.column->cloneResized(1), column.type, column.name});
        }
        else
        {
            have_converted_columns = true;
            temporary_columns.emplace_back(
                ColumnWithTypeAndName{assert_cast<const ColumnConst *>(column.column.get())->getDataColumnPtr(), column.type, column.name});
        }
    }

    /** When using default implementation for constants, the function requires at least one argument
      *  not in "arguments_to_remain_constants" set. Otherwise we get infinite recursion.
      */
    if (!have_converted_columns)
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Number of arguments for function {} doesn't match: the function requires more arguments",
            getName());

    ColumnPtr result_column = executeWithoutLowCardinalityColumns(temporary_columns, result_type, 1, dry_run, profile...);

    /// extremely rare case, when we have function with completely const arguments
    /// but some of them produced by non isDeterministic function
    if (result_column->size() > 1)
        result_column = result_column->cloneResized(1);

    return ColumnConst::create(result_column, input_rows_count);
}


namespace
{

/// `createBlockWithNestedColumns` only strips the null map, it does not touch the values under it, so
/// the nested value of a null slot is whatever happened to be stored there. For a `Nullable(Enum)`
/// that value is usually not a member of the type: both `INSERT ... VALUES (NULL)` and the padding of
/// non-joined rows in a `LEFT JOIN` leave a raw 0 there, and 0 is a declared value only if the enum
/// happens to define it. A function that reads the nested column of such an argument - `like`,
/// `match`, anything that turns an `Enum` into its name - is then handed a code that does not exist
/// and throws `UNKNOWN_ELEMENT_OF_ENUM` for a row whose result is NULL anyway.
/// The same applies to an enum nested in a tuple or a typed object path.
///
/// Normalize the null slots to the default of the nested type, which for an `Enum` is a declared
/// value. With the flag set, the other argument types are left alone, which is what the paths that
/// discard the values of null rows afterwards want; the path that has to produce `f(default(input))`
/// for a null row (see below) passes false and normalizes everything.
///
/// `isDefaultInsertTrivial()` currently identifies non-trivial defaults for Enum and recursively for Tuple/Object.
/// Revisit this check if another type gains a non-trivial default.
///
/// This mode is deliberately not "every type whose payload some function might reject". An `Enum`
/// payload is outside the domain of its own type - no valid `Enum` column can hold it - so
/// `createBlockWithNestedColumns` hands the function a malformed column, and installing the type's
/// default repairs a type invariant. A `String` or a number under a null map, in contrast, is a well
/// formed value of its type, and a function that rejects it - `match` handed an invalid regular
/// expression, `hasToken` handed a token separator - rejects it as data, exactly as it would in a
/// non-null row. Installing the type default there would only swap one arbitrary value for another,
/// while costing a copy of every `Nullable` argument on paths whose whole point is to avoid even a
/// `countBytesInFilter`. The fix for that family is to stop evaluating the discarded rows, which is
/// what the short-circuit branch below already does when
/// `short_circuit_function_evaluation_for_nulls_threshold` lets it;
/// see https://github.com/ClickHouse/ClickHouse/issues/119614.
void patchNullSlots(
    const ColumnsWithTypeAndName & args, ColumnsWithTypeAndName & nested_args, size_t input_rows_count, bool only_enum_containing_types)
{
    for (size_t i = 0; i < args.size(); ++i)
    {
        if (!args[i].type->isNullable())
            continue;
        if (only_enum_containing_types && removeNullable(args[i].type)->isDefaultInsertTrivial())
            continue;

        const auto & nested_type = nested_args[i].type;

        if (isColumnConst(*args[i].column))
        {
            if (args[i].column->onlyNull())
                nested_args[i].column = nested_type->createColumnConstWithDefaultValue(input_rows_count);
            continue;
        }

        auto null_map_ptr = assert_cast<const ColumnNullable &>(*args[i].column).tryGetNullMapData();
        if (!null_map_ptr)
            continue;
        const auto & null_map = *null_map_ptr;
        if (memoryIsZero(null_map.data(), 0, input_rows_count))
            continue;

        /// The default as `insertDefaultInto` defines it, which for an `Enum` is its lowest value, not 0.
        auto default_value = nested_type->createColumn();
        nested_type->insertDefaultInto(*default_value);

        auto patched = nested_type->createColumn();
        patched->reserve(input_rows_count);
        patched->insertFromEither(
            *default_value, /*src_true_is_const=*/ true, *nested_args[i].column, /*src_false_is_const=*/ false, null_map);
        nested_args[i].column = std::move(patched);
    }
}

}

template <FunctionExecutionProfilePointer... Profile>
ColumnPtr IExecutableFunction::defaultImplementationForNulls(
    const ColumnsWithTypeAndName & args,
    const DataTypePtr & result_type,
    size_t input_rows_count,
    bool dry_run,
    Profile... profile) const
{
    if (args.empty() || !useDefaultImplementationForNulls())
        return nullptr;

    NullPresence null_presence = getNullPresense(args);

    if (null_presence.has_null_constant)
    {
        // Default implementation for nulls returns null result for null arguments,
        // so the result type must be nullable.
        if (!result_type->isNullable())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Function {} with Null argument and default implementation for Nulls "
                "is expected to return Nullable result, got {}",
                getName(),
                result_type->getName());

        /// If any of the input arguments is null literal, the result is null constant.
        return result_type->createColumnConstWithDefaultValue(input_rows_count);
    }

    if (null_presence.has_nullable)
    {
        /// A `Nullable`-typed argument may still be wrapped in `ColumnReplicated` when the function
        /// opted out of the default implementation for replicated columns (e.g. `arrayElement`).
        for (const auto & arg : args)
        {
            if (arg.type->isNullable() && typeid_cast<const ColumnReplicated *>(arg.column.get()))
            {
                ColumnsWithTypeAndName materialized_args = args;
                for (auto & materialized_arg : materialized_args)
                {
                    if (materialized_arg.type->isNullable())
                        materialized_arg.column = materialized_arg.column->convertToFullColumnIfReplicated();
                }
                return defaultImplementationForNulls(materialized_args, result_type, input_rows_count, dry_run, profile...);
            }
        }

        const bool result_is_nullable = result_type->isNullable();

        if (!result_is_nullable)
        {
            /// The result type cannot be Nullable (e.g. `Array`, `Tuple`, `Map`).
            /// The framework convention here is `f(default(input))` for null rows: the function
            /// runs over inputs where null rows have been normalized to the default value of
            /// the (nested) input type. This is necessary because `createBlockWithNestedColumns`
            /// alone does not overwrite null rows -- e.g. `nullIf(materialize('x'), materialize('x'))`
            /// produces a Nullable column whose nested data still contains `'x'`, so running the
            /// function on it would return `f('x')` instead of the desired `f('')`.
            ColumnsWithTypeAndName patched_columns = createBlockWithNestedColumns(args);
            patchNullSlots(args, patched_columns, input_rows_count, /*only_enum_containing_types=*/ false);
            auto temporary_result_type = removeNullable(result_type);

            return executeWithoutLowCardinalityColumns(patched_columns, temporary_result_type, input_rows_count, dry_run, profile...);
        }

        /// A function that declines execution on default arguments must not be executed on the rows
        /// behind a NULL either. `createBlockWithNestedColumns` does not overwrite those rows, so the
        /// nested column keeps whatever it holds there - for a column that was built as `Nullable`
        /// from the start that is the type's default value - and a function that throws on it fails
        /// on entirely valid data, e.g. `parseDateTime` over a `Nullable(String)` containing a NULL.
        /// The result for those rows is masked out by [[wrapInNullable]] anyway, so filter them out
        /// before executing instead. This is only needed when the input really contains a NULL: an
        /// argument that is `Nullable` but has no NULL in it keeps every regular path, including the
        /// numeric fast path below.
        const bool must_filter_null_rows
            = !canBeExecutedOnDefaultArguments(args) && anyArgumentHasNullRows(args, input_rows_count);

        bool all_columns_constant = true;
        bool all_numeric_types = true;
        for (const auto & arg: args)
        {
            if (!isColumnConst(*arg.column))
                all_columns_constant = false;

            if (arg.type->isNullable() && isColumnConst(*arg.column) && arg.column->onlyNull())
            {
                /// If any of input columns contains a null constant, the result is null constant.
                return result_type->createColumnConstWithDefaultValue(input_rows_count);
            }

            WhichDataType which(removeNullable(arg.type));
            if (!which.isNumber() && !which.isEnum() && !which.isDateOrDate32OrDateTimeOrDateTime64() && !which.isInterval())
                all_numeric_types = false;
        }

        if (input_rows_count == 0 && !all_columns_constant)
        {
            /// With 0 rows and non-constant columns, we cannot determine the result's constness,
            /// so return a non-constant empty column. When all columns ARE constant, we fall through
            /// to the normal paths (all_columns_constant or all_numeric_types) which correctly
            /// produce a constant result, preserving constness consistency between
            /// ExpressionActions::execute and ActionsDAG::updateHeader.
            return result_type->createColumn();
        }

        if (all_columns_constant || (all_numeric_types && !must_filter_null_rows))
        {
            /// When all columns are constant or numeric, the cost of [[countBytesInFilter]] or [[ColumnUInt8::create]] should not be ignored.
            /// That's why we add a fast path for this case.
            ColumnsWithTypeAndName temporary_columns = createBlockWithNestedColumns(args);
            patchNullSlots(args, temporary_columns, input_rows_count, /*only_enum_containing_types=*/ true);
            auto temporary_result_type = removeNullable(result_type);

            auto res = executeWithoutLowCardinalityColumns(temporary_columns, temporary_result_type, input_rows_count, dry_run, profile...);
            return wrapInNullable(res, args, result_type, input_rows_count);
        }

        ColumnPtr result_null_map;
        for (const auto & arg : args)
        {
            if (arg.type->isNullable() && !isColumnConst(*arg.column))
            {
                /// The arguments without a null map have no NULLs.
                const auto & arg_nullable = assert_cast<const ColumnNullable &>(*arg.column);
                if (!arg_nullable.hasNullMap())
                    continue;

                if (result_null_map)
                {
                    MutableColumnPtr mut = IColumn::mutate(std::move(result_null_map));
                    auto & result_null_map_data = assert_cast<ColumnUInt8 &>(*mut).getData();
                    NullMapView null_map = *arg_nullable.tryGetNullMapData();
                    for (size_t i = 0; i < input_rows_count; ++i)
                        result_null_map_data[i] |= null_map[i];
                    result_null_map = std::move(mut);
                }
                else
                {
                    /// If only one arg is nullable, share its null map between the arg and the result.
                    result_null_map = arg_nullable.tryGetNullMapColumnPtr();
                }
            }
        }

        size_t rows_with_nulls = result_null_map ?
            countBytesInFilter(assert_cast<const ColumnUInt8 &>(*result_null_map).getData().data(),
                               0, input_rows_count) : 0;
        size_t rows_without_nulls = input_rows_count - rows_with_nulls;
        ProfileEvents::increment(ProfileEvents::DefaultImplementationForNullsRows, input_rows_count);
        ProfileEvents::increment(ProfileEvents::DefaultImplementationForNullsRowsWithNulls, rows_with_nulls);

        if (rows_without_nulls == 0)
        {
            /// Don't need to evaluate function if each row contains at least one null value and not all input columns are constant.
            return result_type->createColumnConstWithDefaultValue(input_rows_count)->convertToFullColumnIfConst();
        }

        double null_ratio = static_cast<double>(rows_with_nulls) / static_cast<double>(input_rows_count);
        bool should_short_circuit = result_null_map && rows_with_nulls > 0
            && (must_filter_null_rows
                || (short_circuit_function_evaluation_for_nulls
                    && null_ratio >= short_circuit_function_evaluation_for_nulls_threshold));

        ColumnsWithTypeAndName temporary_columns = createBlockWithNestedColumns(args);
        auto temporary_result_type = removeNullable(result_type);

        if (!should_short_circuit)
        {
            /// Each row should be evaluated if there are no nulls or short circuiting is disabled.
            patchNullSlots(args, temporary_columns, input_rows_count, /*only_enum_containing_types=*/ true);
            auto res = executeWithoutLowCardinalityColumns(temporary_columns, temporary_result_type, input_rows_count, dry_run, profile...);
            auto new_res = wrapInNullable(res, std::move(result_null_map));
            return new_res;
        }
        else
        {
            /// If short circuit is enabled, we only execute the function on rows with all arguments not null.
            /// The null slots are among the rows filtered out below, so there is nothing to patch.

            /// Generate Filter
            IColumn::Filter filter_mask(input_rows_count);
            const auto & result_null_map_data = assert_cast<const ColumnUInt8 &>(*result_null_map).getData();
            for (size_t i = 0; i < input_rows_count; ++i)
                filter_mask[i] = !result_null_map_data[i];

            /// Filter every column by mask
            for (auto & col : temporary_columns)
                col.column = col.column->filter(filter_mask, rows_without_nulls);

            auto res = executeWithoutLowCardinalityColumns(temporary_columns, temporary_result_type, rows_without_nulls, dry_run, profile...);
            auto mutable_res = IColumn::mutate(std::move(res));
            mutable_res->expand(filter_mask, false);

            auto new_res = wrapInNullable(std::move(mutable_res), std::move(result_null_map));
            return new_res;
        }
    }

    return nullptr;
}

/// Inlined into its single caller, `executeWithoutLowCardinalityColumns`, which is instantiated for both the plain and
/// the profiled execution. With two instantiations of the caller the compiler stopped inlining it, which added
/// an out-of-line call with its own stack frame to every plain function call (`hasAny` with constant needles on AMD).
ALWAYS_INLINE ColumnPtr IExecutableFunction::defaultImplementationForNothing(
    const ColumnsWithTypeAndName & args, const DataTypePtr & result_type, size_t input_rows_count) const
{
    if (!useDefaultImplementationForNothing())
        return nullptr;

    bool is_nothing_type_presented = false;
    for (const auto & arg : args)
        is_nothing_type_presented |= isNothing(arg.type);

    if (!is_nothing_type_presented)
        return nullptr;

    if (!isNothing(result_type))
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Function {} with argument with type Nothing and default implementation for Nothing "
            "is expected to return result with type Nothing, got {}",
            getName(),
            result_type->getName());

    if (input_rows_count > 0)
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot create non-empty column with type Nothing");
    return ColumnNothing::create(0);
}

template <FunctionExecutionProfilePointer... Profile>
ColumnPtr IExecutableFunction::executeWithoutLowCardinalityColumns(
    const ColumnsWithTypeAndName & args,
    const DataTypePtr & result_type,
    size_t input_rows_count,
    bool dry_run,
    Profile... profile) const
{
    if (auto res = defaultImplementationForNothing(args, result_type, input_rows_count))
        return res;

    if (auto res = defaultImplementationForConstantArguments(args, result_type, input_rows_count, dry_run, profile...))
        return res;

    if (auto res = defaultImplementationForNulls(args, result_type, input_rows_count, dry_run, profile...))
        return res;

    ColumnPtr res;
    if (dry_run)
        res = executeDryRunImpl(args, result_type, input_rows_count);
    else if constexpr (sizeof...(Profile) != 0)
        res = executeImplWithProfile(args, result_type, input_rows_count, profile...);
    else
        /// Keep the unprofiled path, which is used by almost every expression, as cheap as it was:
        /// `executeImplWithProfile` adds a dispatch through the adaptor and its own stack frame.
        res = executeImpl(args, result_type, input_rows_count);

    if (!res)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Empty column was returned by function {}", getName());

    return res;
}

static void convertSparseColumnsToFull(ColumnsWithTypeAndName & args)
{
    for (auto & column : args)
        column.column = recursiveRemoveSparse(column.column);
}

static void convertReplicatedColumnsToFull(ColumnsWithTypeAndName & args)
{
    for (auto & column : args)
        column.column = column.column->convertToFullColumnIfReplicated();
}

IExecutableFunction::IExecutableFunction()
{
    if (CurrentThread::isInitialized())
    {
        auto query_context = CurrentThread::get().tryGetQueryContext();
        if (query_context && query_context->getSettingsRef()[Setting::short_circuit_function_evaluation_for_nulls])
        {
            short_circuit_function_evaluation_for_nulls = true;
            short_circuit_function_evaluation_for_nulls_threshold = query_context->getSettingsRef()[Setting::short_circuit_function_evaluation_for_nulls_threshold];
        }
    }
}

bool IExecutableFunction::isCallDeterministicInScopeOfQuery(const ColumnsWithTypeAndName & arguments) const
{
    if (!isDeterministicInScopeOfQuery())
        return false;

    /// A lambda argument is as deterministic as its body: `arrayMap(i -> rand64(i), ...)` must run per output row.
    return std::ranges::all_of(arguments, [](const auto & argument)
    {
        return allColumnFunctions(*argument.column, [](const IFunctionBase & function) { return function.isDeterministicInScopeOfQuery(); });
    });
}

template <FunctionExecutionProfilePointer... Profile>
ColumnPtr IExecutableFunction::executeWithoutSparseColumns(
    const ColumnsWithTypeAndName & arguments,
    const DataTypePtr & result_type,
    size_t input_rows_count,
    bool dry_run,
    Profile... profile) const
{
    ColumnPtr result;
    if (useDefaultImplementationForLowCardinalityColumns())
    {
        if (const auto * res_low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(result_type.get()))
        {
            if (auto res = executeForLowCardinalityResultImpl(arguments, result_type, input_rows_count))
                return res;

            ColumnsWithTypeAndName columns_without_low_cardinality = arguments;

            bool can_be_executed_on_default_arguments = canBeExecutedOnDefaultArguments(arguments);

            const auto & dictionary_type = res_low_cardinality_type->getDictionaryType();

            /// getReturnType() chose a LowCardinality result type assuming the single-dictionary
            /// fast path applies, but a constant argument can arrive as a non-constant column at
            /// runtime and break that assumption. The helper returns the dictionary indexes on the
            /// fast path (and resizes the constants to the dictionary size); it returns nullptr and
            /// leaves the arguments intact when the assumption no longer holds, and we fall back to
            /// full materialization.
            ColumnPtr indexes;
            if (isDeterministicInScopeOfQuery())
                indexes = replaceLowCardinalityColumnByNestedAndGetDictionaryIndexes<Profile...>(
                    columns_without_low_cardinality, can_be_executed_on_default_arguments, isResultIndependentOfArgumentValues(arguments));

            /// Fast path: the row count comes from the (resized) nested dictionary column. Fallback:
            /// the constants keep their original row counts, so it is the original input_rows_count,
            /// just like the non-LowCardinality result branch below.
            size_t new_input_rows_count = input_rows_count;
            if (indexes)
            {
                new_input_rows_count
                    = columns_without_low_cardinality.empty() ? input_rows_count : columns_without_low_cardinality.front().column->size();
            }
            else
            {
                convertLowCardinalityColumnsToFull(columns_without_low_cardinality);
            }
            checkFunctionArgumentSizes(columns_without_low_cardinality, new_input_rows_count);

            auto res = executeWithoutLowCardinalityColumns(columns_without_low_cardinality, dictionary_type, new_input_rows_count, dry_run, profile...);
            bool res_is_constant = isColumnConst(*res);

            auto keys = res_is_constant ? res->cloneResized(1)->convertToFullColumnIfConst() : res;

            auto res_mut_dictionary = DataTypeLowCardinality::createColumnUnique(*res_low_cardinality_type->getDictionaryType());
            ColumnPtr res_indexes = res_mut_dictionary->uniqueInsertRangeFrom(*keys, 0, keys->size());
            ColumnUniquePtr res_dictionary = std::move(res_mut_dictionary);

            if (indexes && !res_is_constant)
                result = ColumnLowCardinality::create(res_dictionary, res_indexes->index(*indexes, 0), /*is_shared=*/false);
            else
                result = ColumnLowCardinality::create(res_dictionary, res_indexes, /*is_shared=*/false);

            if (res_is_constant)
                result = ColumnConst::create(std::move(result), input_rows_count);
        }
        else
        {
            /// Fast path: detect low-cardinality via types only (a column is low-cardinality iff its type
            /// is), which is cheap for scalar types and lets us avoid copying/converting the (potentially
            /// very wide) argument list when nothing is low-cardinality.
            bool has_low_cardinality = false;
            for (const auto & argument : arguments)
            {
                /// Only types with subtypes and `LowCardinality` itself can change, skip the type copy for the rest.
                if (!argument.type->haveSubtypes() && !argument.type->lowCardinality())
                    continue;

                if (recursiveRemoveLowCardinality(argument.type).get() != argument.type.get())
                {
                    has_low_cardinality = true;
                    break;
                }
            }

            if (!has_low_cardinality)
                return executeWithoutLowCardinalityColumns(arguments, result_type, input_rows_count, dry_run, profile...);

            ColumnsWithTypeAndName columns_without_low_cardinality = arguments;

            /// Run the function once per dictionary value the rows use and expand the result to the rows.
            if (!result_type->canBeInsideLowCardinality() && !isArray(result_type)
                && isCallDeterministicInScopeOfQuery(arguments)
                && lowCardinalityStringArgumentHasRepeatedValues(arguments, input_rows_count))
            {
                if (ColumnPtr indexes = replaceLowCardinalityColumnByNestedAndGetDictionaryIndexes<Profile...>(
                        columns_without_low_cardinality,
                        /*can_be_executed_on_default_arguments=*/ false,
                        /*result_is_independent_of_values=*/ false))
                {
                    size_t num_values = columns_without_low_cardinality.front().column->size();
                    checkFunctionArgumentSizes(columns_without_low_cardinality, num_values);
                    return executeWithoutLowCardinalityColumns(columns_without_low_cardinality, result_type, num_values, dry_run, profile...)
                        ->index(*indexes, 0);
                }
            }

            convertLowCardinalityColumnsToFull(columns_without_low_cardinality);
            result = executeWithoutLowCardinalityColumns(columns_without_low_cardinality, result_type, input_rows_count, dry_run, profile...);
        }
    }
    else
        result = executeWithoutLowCardinalityColumns(arguments, result_type, input_rows_count, dry_run, profile...);

    return result;
}

ColumnPtr IExecutableFunction::executeImplWithProfile(
    const ColumnsWithTypeAndName & arguments,
    const DataTypePtr & result_type,
    size_t input_rows_count,
    FunctionExecutionProfile * profile) const
{
    if (profile)
    {
        Stopwatch watch;
        auto res = executeImpl(arguments, result_type, input_rows_count);
        profile->executed_rows = input_rows_count;
        profile->execution_elapsed = watch.elapsed();
        return res;
    }
    else
    {
        return executeImpl(arguments, result_type, input_rows_count);
    }
}

ColumnPtr IExecutableFunction::execute(
    const ColumnsWithTypeAndName & arguments,
    const DataTypePtr & result_type,
    size_t input_rows_count,
    bool dry_run,
    FunctionExecutionProfile * profile) const
{
    /// Almost every expression is executed without a profile. Its wrappers below are the instantiation
    /// with an empty profile pack, which has the same signature and code as the wrappers without profiling.
    /// Both an always-null pointer passed through them and a template flag which changed their stack frames
    /// were measurably slower for the functions sensitive to the stack layout (the `Decimal256` conversions,
    /// `LIKE` on ARM).
    if (!profile)
        return executeWithoutProfiledRows(arguments, result_type, input_rows_count, dry_run);

    auto res = executeWithoutProfiledRows(arguments, result_type, input_rows_count, dry_run, profile);
    /// The default implementations execute the function on fewer rows than the caller passed: on the dictionary
    /// of a `LowCardinality` column, on the values of a sparse column, on the nested column of a replicated column,
    /// on a single row of constants or on the rows without NULLs. The callers measure the elapsed time of the whole
    /// call and extrapolate it to the other rows, so record the logical rows of the call here, not the compacted ones.
    profile->executed_rows = input_rows_count;
    return res;
}

template <FunctionExecutionProfilePointer... Profile>
ColumnPtr IExecutableFunction::executeWithoutProfiledRows(
    const ColumnsWithTypeAndName & arguments,
    const DataTypePtr & result_type,
    size_t input_rows_count,
    bool dry_run,
    Profile... profile) const
{
    checkFunctionArgumentSizes(arguments, input_rows_count);

    if (useDefaultImplementationForReplicatedColumns())
    {
        /// Fast path: with no replicated columns there is nothing to convert, so skip copying the
        /// (potentially very wide) argument list and pass it straight through.
        bool has_replicated_column = false;
        for (const auto & argument : arguments)
        {
            if (typeid_cast<const ColumnReplicated *>(argument.column.get()))
            {
                has_replicated_column = true;
                break;
            }
        }

        if (!has_replicated_column)
            return executeWithoutReplicatedColumns(arguments, result_type, input_rows_count, dry_run, profile...);

        /// If we have only constants and replicated columns with the same indexes
        /// we can execute function on nested columns and create replicated column
        /// from the result using common indexes.
        DataTypesWithConstInfo argument_types;
        ColumnPtr common_replicated_indexes;
        Columns nested_columns;
        bool has_full_columns = false;
        for (const auto & argument : arguments)
        {
            argument_types.push_back({argument.type, isColumnConst(*argument.column)});
            if (const auto * column_replicated = typeid_cast<const ColumnReplicated *>(argument.column.get()))
            {
                nested_columns.push_back(column_replicated->getNestedColumn());
                if (!common_replicated_indexes)
                    common_replicated_indexes = column_replicated->getIndexesColumn();
                else if (common_replicated_indexes != column_replicated->getIndexesColumn())
                {
                    common_replicated_indexes.reset();
                    break;
                }
            }
            else if (!isColumnConst(*argument.column))
            {
                has_full_columns = true;
                break;
            }
        }

        auto arguments_without_replicated = arguments;
        if (has_full_columns || !common_replicated_indexes || !isCallDeterministicInScopeOfQuery(arguments))
        {
            convertReplicatedColumnsToFull(arguments_without_replicated);
            return executeWithoutReplicatedColumns(arguments_without_replicated, result_type, input_rows_count, dry_run, profile...);
        }

        /// In case the function might throw an exception replicated columns must be compacted
        // to avoid throwing on unused rows in the nested data.
        if (canThrow(argument_types))
        {
            ColumnIndex column_index(common_replicated_indexes);
            auto res = column_index.buildCompactIndexedColumns(nested_columns);
            common_replicated_indexes = std::move(res.compact_indexes);
            nested_columns = std::move(res.compact_indexed_columns);
        }

        size_t nested_column_size = nested_columns.empty() ? 0 : nested_columns[0]->size();
        size_t col_idx = 0;
        for (auto & argument : arguments_without_replicated)
        {
            /// Replace replicated columns to their filtered nested columns.
            if (typeid_cast<const ColumnReplicated *>(argument.column.get()))
            {
                argument.column = nested_columns[col_idx];
                ++col_idx;
            }
            /// Change size for constants.
            else if (const auto * column_const = checkAndGetColumn<ColumnConst>(argument.column.get()))
                argument.column = ColumnConst::create(column_const->getDataColumnPtr(), nested_column_size);
        }

        auto result = executeWithoutReplicatedColumns(arguments_without_replicated, result_type, nested_column_size, dry_run, profile...);

        if (isLazyReplicationUseful(result))
            return ColumnReplicated::create(result, common_replicated_indexes);

        return result->index(*common_replicated_indexes, 0);
    }

    return executeWithoutReplicatedColumns(arguments, result_type, input_rows_count, dry_run, profile...);
}

template <FunctionExecutionProfilePointer... Profile>
ColumnPtr IExecutableFunction::executeWithoutReplicatedColumns(
    const ColumnsWithTypeAndName & arguments,
    const DataTypePtr & result_type,
    size_t input_rows_count,
    bool dry_run,
    Profile... profile) const
{
    bool use_default_implementation_for_sparse_columns = useDefaultImplementationForSparseColumns();
    /// DataTypeFunction does not support obtaining default (isDefaultAt())
    /// ColumnFunction does not support getting specific values.
    if (result_type->getTypeId() != TypeIndex::Function && use_default_implementation_for_sparse_columns)
    {
        size_t num_sparse_columns = 0;
        size_t num_full_columns = 0;
        size_t sparse_column_position = 0;
        bool has_any_sparse_column = false;

        for (size_t i = 0; i < arguments.size(); ++i)
        {
            const auto * column_sparse = checkAndGetColumn<ColumnSparse>(arguments[i].column.get());
            /// A sparse column may also be nested inside a Tuple or Replicated column, in which case
            /// `recursiveRemoveSparse` (used below) still has to convert it, so detect it recursively.
            has_any_sparse_column |= recursiveHasSparse(arguments[i].column);
            /// In rare case, when sparse column doesn't have default values,
            /// it's more convenient to convert it to full before execution of function.
            if (column_sparse && column_sparse->getNumberOfDefaultRows())
            {
                sparse_column_position = i;
                ++num_sparse_columns;
            }
            else if (!isColumnConst(*arguments[i].column))
            {
                ++num_full_columns;
            }
        }

        /// Fast path: with no sparse columns there is nothing to convert, so skip copying the
        /// (potentially very wide) argument list and pass it straight through.
        if (!has_any_sparse_column)
            return executeWithoutSparseColumns(arguments, result_type, input_rows_count, dry_run, profile...);

        auto columns_without_sparse = arguments;
        if (num_sparse_columns == 1 && num_full_columns == 0 && isCallDeterministicInScopeOfQuery(arguments))
        {
            auto & arg_with_sparse = columns_without_sparse[sparse_column_position];
            ColumnPtr sparse_offsets;
            {
                /// New scope to avoid possible mistakes on dangling reference.
                const auto & column_sparse = assert_cast<const ColumnSparse &>(*arg_with_sparse.column);
                sparse_offsets = column_sparse.getOffsetsPtr();
                arg_with_sparse.column = column_sparse.getValuesPtr();
            }

            size_t values_size = arg_with_sparse.column->size();
            for (size_t i = 0; i < columns_without_sparse.size(); ++i)
            {
                if (i == sparse_column_position)
                    continue;

                columns_without_sparse[i].column = columns_without_sparse[i].column->cloneResized(values_size);
            }

            auto res = executeWithoutSparseColumns(columns_without_sparse, result_type, values_size, dry_run, profile...);

            if (isColumnConst(*res))
                return res->cloneResized(input_rows_count);

            /// If default of sparse column is changed after execution of function, convert to full column.
            /// If there are any default in non-zero position after execution of function, convert to full column.
            /// Currently there is no easy way to rebuild sparse column with new offsets.
            if (!result_type->canBeInsideSparseColumns() || !res->isDefaultAt(0) || res->getNumberOfDefaultRows() != 1)
            {
                const auto & offsets_data = assert_cast<const ColumnVector<UInt64> &>(*sparse_offsets).getData();
                return res->createWithOffsets(offsets_data, *createColumnConst(res, 0), input_rows_count, /*shift=*/1);
            }

            return ColumnSparse::create(res, sparse_offsets, input_rows_count);
        }

        convertSparseColumnsToFull(columns_without_sparse);
        return executeWithoutSparseColumns(columns_without_sparse, result_type, input_rows_count, dry_run, profile...);
    }
    if (use_default_implementation_for_sparse_columns)
    {
        auto columns_without_sparse = arguments;
        convertSparseColumnsToFull(columns_without_sparse);
        return executeWithoutSparseColumns(columns_without_sparse, result_type, input_rows_count, dry_run, profile...);
    }
    return executeWithoutSparseColumns(arguments, result_type, input_rows_count, dry_run, profile...);
}

ColumnPtr IFunctionBase::execute(
    const DB::ColumnsWithTypeAndName& arguments,
    const DB::DataTypePtr& result_type,
    size_t input_rows_count,
    bool dry_run,
    FunctionExecutionProfile * profile) const
{
    checkFunctionArgumentSizes(arguments, input_rows_count);
    return prepare(arguments)->execute(arguments, result_type, input_rows_count, dry_run, profile);
}

ColumnPtr IFunctionBase::execute(const DB::ColumnsWithTypeAndName& arguments, const DB::DataTypePtr& result_type,
        size_t input_rows_count, bool dry_run) const
{
    checkFunctionArgumentSizes(arguments, input_rows_count);
    return prepare(arguments)->execute(arguments, result_type, input_rows_count, dry_run);
}

const Array & IFunctionBase::getParameters() const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "IFunctionBase doesn't support getParameters method");
}

IFunctionBase::Monotonicity IFunctionBase::getMonotonicityForRange(const IDataType & /*type*/, const Field & /*left*/, const Field & /*right*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Function {} has no information about its monotonicity", getName());
}

FieldIntervalPtr IFunctionBase::getPreimage(const IDataType & /*type*/, const Field & /*point*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Function {} has no information about its preimage", getName());
}

void IFunctionOverloadResolver::checkNumberOfArguments(size_t number_of_arguments) const
{
    if (isVariadic())
        return;

    size_t expected_number_of_arguments = getNumberOfArguments();

    if (number_of_arguments != expected_number_of_arguments)
        throw Exception(
            getWrongNumberOfArgumentsErrorCode(number_of_arguments),
            "Number of arguments for function {} doesn't match: passed {}, should be {}",
            getName(),
            number_of_arguments,
            expected_number_of_arguments);
}

int IFunctionOverloadResolver::getWrongNumberOfArgumentsErrorCode(size_t /*number_of_arguments*/) const
{
    return ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

int IFunction::getWrongNumberOfArgumentsErrorCode(size_t /*number_of_arguments*/) const
{
    return ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

DataTypePtr IFunctionOverloadResolver::getReturnType(const ColumnsWithTypeAndName & arguments) const
{
    if (useDefaultImplementationForLowCardinalityColumns())
    {
        bool has_low_cardinality = false;
        size_t num_full_low_cardinality_columns = 0;
        size_t num_full_ordinary_columns = 0;

        ColumnsWithTypeAndName args_without_low_cardinality(arguments);

        for (ColumnWithTypeAndName & arg : args_without_low_cardinality)
        {
            /// A Set-typed argument always becomes a constant column in the plan (`ColumnSet` is
            /// always wrapped in `ColumnConst`); during analysis the set from a subquery is not
            /// built yet and has no column, so without this it would count as a full column and
            /// the same expression would get a different type than with a literal set.
            bool is_const = (arg.column && isColumnConst(*arg.column)) || WhichDataType(arg.type).isSet();
            if (is_const && arg.column)
                arg.column = arg.column->convertToFullColumnIfLowCardinality();

            if (const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(arg.type.get()))
            {
                arg.type = low_cardinality_type->getDictionaryType();
                has_low_cardinality = true;

                if (!is_const)
                    ++num_full_low_cardinality_columns;
            }
            else if (!is_const)
                ++num_full_ordinary_columns;
        }

        convertLowCardinalityColumnsToFull(args_without_low_cardinality);

        auto type_without_low_cardinality = getReturnTypeWithoutLowCardinality(args_without_low_cardinality);

        if (canBeExecutedOnLowCardinalityDictionary() && has_low_cardinality && num_full_low_cardinality_columns <= 1
            && num_full_ordinary_columns == 0 && type_without_low_cardinality->canBeInsideLowCardinality())
            return make_intrusive<DataTypeLowCardinality>(removeSimpleAggregateFunction(type_without_low_cardinality));
        return type_without_low_cardinality;
    }

    return getReturnTypeWithoutLowCardinality(arguments);
}

FunctionBasePtr IFunctionOverloadResolver::build(const ColumnsWithTypeAndName & arguments) const
{
    checkAccessOnBuild();
    checkArgumentsAccessOnBuild(arguments);

    FunctionBasePtr base;

    /// Use FunctionBaseDynamicAdaptor if default implementation for Dynamic is enabled and we have Dynamic type in arguments.
    if (useDefaultImplementationForDynamic())
    {
        checkNumberOfArguments(arguments.size());
        for (size_t i = 0; i != arguments.size(); ++i)
        {
            if (isDynamic(arguments[i].type) && useDefaultImplementationForDynamicOrVariantArgument(arguments, i))
            {
                DataTypes data_types(arguments.size());
                for (size_t j = 0; j < arguments.size(); ++j)
                    data_types[j] = arguments[j].type;
                base = std::make_shared<FunctionBaseDynamicAdaptor>(shared_from_this(), std::move(data_types), i);
                break;
            }
        }
    }

    /// Use FunctionBaseVariantAdaptor if default implementation for Variant is enabled and we have Variant type in arguments.
    if (!base && useDefaultImplementationForVariant())
    {
        checkNumberOfArguments(arguments.size());

        for (size_t i = 0; i != arguments.size(); ++i)
        {
            const auto & type = arguments[i].type;
            if (isVariant(type))
            {
                /// A custom-named `Variant` (e.g. `Geometry`) can be excluded separately, so a function
                /// handles it directly and keeps the custom name, while ordinary `Variant` inputs still go
                /// through the adaptor. Keep scanning: another argument may still need the adaptor.
                if (type->hasCustomName() && !useDefaultImplementationForVariantWithCustomName(type))
                    continue;
                if (!useDefaultImplementationForDynamicOrVariantArgument(arguments, i))
                    continue;

                ColumnsWithTypeAndName args_copy = arguments;
                base = std::make_shared<FunctionBaseVariantAdaptor>(shared_from_this(), std::move(args_copy), i);
                break;
            }
        }
    }

    if (!base)
    {
        auto return_type = getReturnType(arguments);
        base = buildImpl(arguments, return_type);
    }

    if (base && factory_handle)
        base->setFactoryHandle(factory_handle);

    return base;
}

ColumnPtr IFunction::executeImplWithProfile(
    const ColumnsWithTypeAndName & arguments,
    const DataTypePtr & result_type,
    size_t input_rows_count,
    FunctionExecutionProfile * profile) const
{
    if (profile)
    {
        Stopwatch watch;
        auto res = executeImpl(arguments, result_type, input_rows_count);
        profile->executed_rows = input_rows_count;
        profile->execution_elapsed = watch.elapsed();
        return res;
    }
    else
    {
        return executeImpl(arguments, result_type, input_rows_count);
    }
}

void IFunctionOverloadResolver::getLambdaArgumentTypes(DataTypes & arguments [[maybe_unused]]) const
{
    checkNumberOfArguments(arguments.size());
    getLambdaArgumentTypesImpl(arguments);
}

DataTypePtr IFunctionOverloadResolver::getReturnTypeWithoutLowCardinality(const ColumnsWithTypeAndName & arguments) const
{
    checkNumberOfArguments(arguments.size());

    if (!arguments.empty() && useDefaultImplementationForNothing())
    {
        for (const auto & arg : arguments)
        {
            if (isNothing(arg.type))
                return make_intrusive<DataTypeNothing>();
        }
    }

    if (!arguments.empty() && useDefaultImplementationForNulls())
    {
        NullPresence null_presence = getNullPresense(arguments);

        if (null_presence.has_null_constant)
        {
            return makeNullable(make_intrusive<DataTypeNothing>());
        }
        if (null_presence.has_nullable)
        {
            Block nested_columns = createBlockWithNestedColumns(arguments);
            auto return_type = getReturnTypeImpl(ColumnsWithTypeAndName(nested_columns.begin(), nested_columns.end()));
            /// If the return type cannot be Nullable (e.g. Array, Tuple, Map),
            /// return it as-is. For null input rows, the function will be evaluated
            /// over the default values of the nested column and produce the corresponding default result
            /// (e.g. an empty array), instead of failing the type check.
            return makeNullableSafe(return_type);
        }
    }

    return getReturnTypeImpl(arguments);
}

void IFunctionOverloadResolver::getLambdaArgumentTypesImpl(DataTypes & arguments [[maybe_unused]]) const
{
    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Function {} can't have lambda-expressions as arguments", getName());
}

FunctionBasePtr IFunctionOverloadResolver::buildImpl(const ColumnsWithTypeAndName & /* arguments */, const DataTypePtr & /* result_type */) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "buildImpl is not implemented for {}", getName());
}

namespace
{
    /// Parse and cache function signatures globally.
    DataTypePtr applyFunctionSignature(const String & signature_str, const String & function_name, const ColumnsWithTypeAndName & arguments, bool types_only = false, bool propagate_nullability = false, int wrong_arity_error_code = ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH)
    {
        static std::mutex cache_mutex;
        static std::unordered_map<String, std::shared_ptr<FunctionSignature>> cache; // STYLE_CHECK_ALLOW_STD_CONTAINERS

        /// Parsing *and* applying a signature resolves its internal type and aggregate-function
        /// names through `DataTypeFactory` / `AggregateFunctionFactory`, which record them in
        /// `query_log.used_data_type_families` / `used_aggregate_functions` via
        /// `Context::addQueryFactoriesInfo`. These names come from the signature text, not from the
        /// user's query (e.g. parsing resolves a literal `UInt8`, and evaluating `bitmapBuild`'s
        /// return type resolves `AggregateFunction('groupBitmap', T)`), so suppress factory-usage
        /// tracking for the whole parse + check — otherwise analyzing a converted function pollutes
        /// the user-facing factory attribution (`01656_test_query_log_factories_info`). User-written
        /// types and aggregates are resolved on other paths (CAST, DDL, the analyzer's aggregate
        /// resolution) and keep being recorded.
        Context::SuppressQueryFactoriesInfoScope suppress_factory_info;

        std::shared_ptr<FunctionSignature> sig;
        {
            std::lock_guard lock(cache_mutex);
            auto it = cache.find(signature_str);
            if (it == cache.end())
            {
                sig = std::make_shared<FunctionSignature>(signature_str);
                cache.emplace(signature_str, sig);
            }
            else
                sig = it->second;
        }

        /// See IFunction::signaturePropagatesNullability: apply the signature to the arguments with
        /// the outer Nullable removed and re-wrap the result, instead of letting the signature match
        /// Nullable literally.
        if (propagate_nullability)
        {
            const NullPresence null_presence = getNullPresense(arguments);
            if (null_presence.has_null_constant)
                return makeNullable(make_intrusive<DataTypeNothing>());
            if (null_presence.has_nullable)
            {
                const ColumnsWithTypeAndName nested_columns = createBlockWithNestedColumns(arguments);
                return makeNullable(applyFunctionSignature(signature_str, function_name, nested_columns, types_only, /*propagate_nullability=*/false, wrong_arity_error_code));
            }
        }

        std::string reason;
        DataTypePtr result = sig->check(arguments, reason, types_only);
        if (!result)
        {
            /// Surface the legacy arity code (`NUMBER_OF_ARGUMENTS_DOESNT_MATCH` by default,
            /// or whatever the function's `getWrongNumberOfArgumentsErrorCode` selects) when every
            /// alternative failed for arity reasons only. The DSL phrases arity
            /// problems with one of three exact prefixes ("too few arguments...",
            /// "too many arguments...", "number of arguments..."); type problems
            /// never start with those words. So: if the reason contains any of
            /// those phrases *and* nothing that looks like a type mismatch
            /// (a matcher's "value provided as Nth argument ... has type X that is not Y" prefix),
            /// we're confident this is an arity-only failure. This keeps the arity
            /// diagnostics of a function unchanged after it adopts a declarative signature.
            const bool mentions_arity =
                reason.contains("too few arguments")
                || reason.contains("too many arguments")
                || reason.contains("number of arguments");
            /// `has type ` and `must be of type ` are produced by the type-matcher
            /// `ArgumentDescription` wrapper for every type-mismatch; arity-only
            /// reasons never include them. `doesn't match` appears in the
            /// outer alternatives wrapper (`Variant ... doesn't match because ...`)
            /// even for pure-arity failures, so we cannot use it as the type-marker.
            const bool mentions_type_mismatch =
                reason.contains(" has type ")
                || reason.contains("must be of type ");
            /// `ArgumentDescription::match` produces "must be ..., but it is not constant"
            /// when the only problem is that a `const` matcher position received a
            /// non-constant column. Map that to the legacy `ILLEGAL_COLUMN` so existing
            /// `serverError ILLEGAL_COLUMN` test annotations keep working.
            const bool mentions_non_const = reason.contains("but it is not constant");

            /// Authoritative arity signal: when the call has more or fewer arguments than
            /// *any* alternative of the signature can accept, this is unambiguously an
            /// arity error regardless of which per-alternative reason the matcher reported
            /// (a too-many-arguments alternative and a type-mismatch alternative can both
            /// appear in the combined reason for a multi-`OR` signature). The string
            /// heuristic below still handles in-range arity problems the bounds can't see,
            /// such as a parity requirement (`caseWithExpression`: `4 + n * 2`).
            const bool argument_count_out_of_range = !sig->isArgumentCountInRange(arguments.size());

            int code = ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT;
            if (argument_count_out_of_range || (mentions_arity && !mentions_type_mismatch && !mentions_non_const))
                code = wrong_arity_error_code;
            else if (mentions_non_const && !mentions_type_mismatch)
                code = ErrorCodes::ILLEGAL_COLUMN;

            throw Exception(code,
                "Arguments of function {} do not match its signature ({}): {}",
                function_name, signature_str, reason);
        }
        return result;
    }
}

DataTypePtr IFunctionOverloadResolver::getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const
{
    if (auto signature_str = getSignatureString(); !signature_str.empty())
        return applyFunctionSignature(signature_str, getName(), arguments, /*types_only=*/false, signaturePropagatesNullability(), getWrongNumberOfArgumentsErrorCode(arguments.size()));

    DataTypes data_types(arguments.size());
    for (size_t i = 0; i < arguments.size(); ++i)
        data_types[i] = arguments[i].type;
    return getReturnTypeImpl(data_types);
}

DataTypePtr IFunctionOverloadResolver::getReturnTypeImpl(const DataTypes & /*arguments*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "getReturnType is not implemented for {}", getName());
}

bool IFunction::isNullPropagating(const DataTypePtr & result_type) const
{
    return useDefaultImplementationForNulls() && isNullableOrLowCardinalityNullable(result_type);
}

IFunctionBase::Monotonicity IFunction::getMonotonicityForRange(const IDataType & /*type*/, const Field & /*left*/, const Field & /*right*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Function {} has no information about its monotonicity", getName());
}

FieldIntervalPtr IFunction::getPreimage(const IDataType & /*type*/, const Field & /*point*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Function {} has no information about its preimage", getName());
}

DataTypePtr IFunction::getReturnTypeImpl(const DataTypes & arguments) const
{
    /// Several call sites (e.g. EXISTS decorrelation, MergeTree text-index pruning that
    /// constructs a synthetic `like` call) reach the function through the `DataTypes`
    /// overload directly, without column-level information. Honor the declarative
    /// signature here too — the `ColumnsWithTypeAndName` overload already does so —
    /// so functions that only declare `getSignatureString` keep working on this path.
    if (auto signature_str = getSignatureString(); !signature_str.empty())
    {
        ColumnsWithTypeAndName columns;
        columns.reserve(arguments.size());
        for (const auto & type : arguments)
            columns.emplace_back(nullptr, type, String{});
        try
        {
            return applyFunctionSignature(signature_str, getName(), columns, /*types_only=*/true, signaturePropagatesNullability(), getWrongNumberOfArgumentsErrorCode(arguments.size()));
        }
        catch (const Exception & e)
        {
            /// A documentation-only signature can spell a result type the DSL cannot construct
            /// from argument types alone — e.g. `(const String) -> Any` for `getSetting`, where
            /// the result type is the dynamic type of the setting's value. On this column-less
            /// path such a return-side `Any` is an uncaptured variable, and the signature engine
            /// reports it as `BAD_FUNCTION_SIGNATURE`. The authoritative resolver of these
            /// functions lives in their `ColumnsWithTypeAndName` override, so fall back to the
            /// legacy behavior of this entry point instead of surfacing an internal error.
            /// Genuine mismatches of the arguments against the signature are thrown with
            /// user-facing codes and propagate.
            if (e.code() != ErrorCodes::BAD_FUNCTION_SIGNATURE)
                throw;
        }
    }
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "getReturnType is not implemented for {}", getName());
}

DataTypePtr IFunction::getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const
{
    if (auto signature_str = getSignatureString(); !signature_str.empty())
        return applyFunctionSignature(signature_str, getName(), arguments, /*types_only=*/false, signaturePropagatesNullability(), getWrongNumberOfArgumentsErrorCode(arguments.size()));

    DataTypes data_types(arguments.size());
    for (size_t i = 0; i < arguments.size(); ++i)
        data_types[i] = arguments[i].type;
    return getReturnTypeImpl(data_types);
}

void IFunction::getLambdaArgumentTypes(DataTypes & /*arguments*/) const
{
    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Function {} can't have lambda-expressions as arguments", getName());
}


#if USE_EMBEDDED_COMPILER

llvm::Value * IFunctionBase::compile(llvm::IRBuilderBase & /*builder*/, const ValuesWithType & /*arguments*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "{} is not JIT-compilable", getName());
}

static std::optional<DataTypes> removeNullables(const DataTypes & types)
{
    bool has_nullable = false;
    for (const auto & type : types)
    {
        if (!typeid_cast<const DataTypeNullable *>(type.get()))
            continue;

        has_nullable = true;
        break;
    }

    if (has_nullable)
    {
        DataTypes filtered;
        filtered.reserve(types.size());

        for (const auto & sub_type : types)
            filtered.emplace_back(removeNullable(sub_type));

        return filtered;
    }

    return {};
}

bool IFunction::isCompilable(const DataTypes & arguments, const DataTypePtr & result_type) const
{
    if (useDefaultImplementationForNulls())
        if (auto denulled_arguments = removeNullables(arguments))
            return isCompilableImpl(*denulled_arguments, result_type);

    return isCompilableImpl(arguments, result_type);
}

llvm::Value * IFunction::compile(llvm::IRBuilderBase & builder, const ValuesWithType & arguments, const DataTypePtr & result_type) const
{
    DataTypes arguments_types;
    arguments_types.reserve(arguments.size());

    for (const auto & argument : arguments)
        arguments_types.push_back(argument.type);

    auto denulled_arguments_types = removeNullables(arguments_types);
    if (useDefaultImplementationForNulls() && denulled_arguments_types)
    {
        auto & b = static_cast<llvm::IRBuilder<> &>(builder);

        ValuesWithType unwrapped_arguments;
        unwrapped_arguments.reserve(arguments.size());

        VectorWithMemoryTracking<llvm::Value *> is_null_values;

        auto skip_arguments = getArgumentsThatDontParticipateInCompilation(arguments_types);
        for (size_t i = 0; i < arguments.size(); ++i)
        {
            const auto & argument = arguments[i];
            llvm::Value * unwrapped_value = argument.value;

            bool skip_compile = (std::find(skip_arguments.begin(), skip_arguments.end(), i) != skip_arguments.end());
            if (argument.type->isNullable())
            {
                unwrapped_value = skip_compile ? nullptr : b.CreateExtractValue(argument.value, {0});
                is_null_values.emplace_back(skip_compile ? nullptr : b.CreateExtractValue(argument.value, {1}));
            }

            unwrapped_arguments.emplace_back(unwrapped_value, (*denulled_arguments_types)[i]);
        }

        auto unwrapped_return_type = getReturnTypeImpl(*denulled_arguments_types);
        auto * result = compileImpl(builder, unwrapped_arguments, unwrapped_return_type);
        auto * nullable_structure_type = toNativeType(b, makeNullable(unwrapped_return_type));
        auto * nullable_structure_value = llvm::Constant::getNullValue(nullable_structure_type);

        if (!unwrapped_return_type->isNullable())
        {
            auto * nullable_structure_with_result_value = b.CreateInsertValue(nullable_structure_value, result, {0});
            auto * nullable_structure_result_null = b.CreateExtractValue(nullable_structure_with_result_value, {1});

            for (auto * is_null_value : is_null_values)
            {
                if (is_null_value)
                    nullable_structure_result_null = b.CreateOr(nullable_structure_result_null, is_null_value);
            }

            return b.CreateInsertValue(nullable_structure_with_result_value, nullable_structure_result_null, {1});
        }
        else
        {
            /// In case defaultImplementationForNulls returns a nullable structure, we need to merge the null values.
            auto * result_value = b.CreateExtractValue(result, {0});
            auto * result_is_null = b.CreateExtractValue(result, {1});

            auto * nullable_structure_with_result_value = b.CreateInsertValue(nullable_structure_value, result_value, {0});
            auto * nullable_structure_result_null = b.CreateExtractValue(nullable_structure_with_result_value, {1});

            nullable_structure_result_null = b.CreateOr(nullable_structure_result_null, result_is_null);
            for (auto * is_null_value : is_null_values)
            {
                if (is_null_value)
                    nullable_structure_result_null = b.CreateOr(nullable_structure_result_null, is_null_value);
            }

            return b.CreateInsertValue(nullable_structure_with_result_value, nullable_structure_result_null, {1});
        }
    }

    return compileImpl(builder, arguments, result_type);
}

llvm::Value * IFunction::compileImpl(llvm::IRBuilderBase & /*builder*/, const ValuesWithType & /*arguments*/, const DataTypePtr & /*result_type*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "{} is not JIT-compilable", getName());
}

#endif


namespace
{

bool isConstantArgument(const ColumnWithTypeAndName & argument)
{
    return argument.column && isColumnConst(*argument.column);
}

/// A constant of a type with an implicit time zone, e.g. `toDateTime(0)`, has the time zone of the context that created it.
/// The types are compared by the caller: `hasSameResultFor` allows other `Nullable` and `LowCardinality` wrappers.
bool isSameConstant(const ColumnWithTypeAndName & argument, const ColumnWithTypeAndName & other_argument)
{
    return haveSameImplicitTimeZones(*argument.type, *other_argument.type)
        && isSameValue(*argument.column, *argument.type, 0, *other_argument.column, *other_argument.type, 0);
}

/// The same types and the same constants.
bool haveSameTypesAndConstants(
    const ColumnsWithTypeAndName & arguments,
    const DataTypePtr & result_type,
    const ColumnsWithTypeAndName & other_arguments,
    const DataTypePtr & other_result_type)
{
    if (arguments.size() != other_arguments.size() || !isSameType(*result_type, *other_result_type))
        return false;

    for (size_t i = 0; i < arguments.size(); ++i)
    {
        const auto & argument = arguments[i];
        const auto & other_argument = other_arguments[i];
        if (!isSameType(*argument.type, *other_argument.type) || isConstantArgument(argument) != isConstantArgument(other_argument))
            return false;

        if (isConstantArgument(argument) && !isSameConstant(argument, other_argument))
            return false;
    }

    return true;
}

}

bool IFunctionBase::hasSameResultFor(
    const ColumnsWithTypeAndName & arguments, const ColumnsWithTypeAndName & other_arguments, const DataTypePtr & other_result_type) const
{
    return haveSameTypesAndConstants(arguments, getResultType(), other_arguments, other_result_type);
}

bool IFunction::areWrappersTransparent(
    const ColumnsWithTypeAndName & arguments,
    const DataTypePtr & result_type,
    const ColumnsWithTypeAndName & other_arguments,
    const DataTypePtr & other_result_type) const
{
    bool differ_in_low_cardinality = result_type->lowCardinality() != other_result_type->lowCardinality();
    bool differ_in_nullable = removeLowCardinality(result_type)->isNullable() != removeLowCardinality(other_result_type)->isNullable();

    DataTypes argument_types;
    DataTypes other_argument_types;
    for (size_t i = 0; i < arguments.size(); ++i)
    {
        const auto & type = arguments[i].type;
        const auto & other_type = other_arguments[i].type;
        differ_in_low_cardinality = differ_in_low_cardinality || type->lowCardinality() != other_type->lowCardinality();
        differ_in_nullable = differ_in_nullable || removeLowCardinality(type)->isNullable() != removeLowCardinality(other_type)->isNullable();
        argument_types.push_back(type);
        other_argument_types.push_back(other_type);
    }

    if (differ_in_low_cardinality && !useDefaultImplementationForLowCardinalityColumns())
        return false;

    return !differ_in_nullable
        || (isResultIndependentOfNullability(argument_types, result_type)
            && isResultIndependentOfNullability(other_argument_types, other_result_type));
}

bool IFunction::hasSameResultFor(
    const ColumnsWithTypeAndName & arguments,
    const DataTypePtr & result_type,
    const ColumnsWithTypeAndName & other_arguments,
    const DataTypePtr & other_result_type) const
{
    if (haveSameTypesAndConstants(arguments, result_type, other_arguments, other_result_type))
        return true;

    if (arguments.size() != other_arguments.size())
        return false;

    const auto remove_wrappers = [](const DataTypePtr & type) { return removeNullable(removeLowCardinality(type)); };
    if (!isSameType(*remove_wrappers(result_type), *remove_wrappers(other_result_type)))
        return false;

    for (size_t i = 0; i < arguments.size(); ++i)
    {
        const auto & argument = arguments[i];
        const auto & other_argument = other_arguments[i];
        if (!isSameType(*remove_wrappers(argument.type), *remove_wrappers(other_argument.type))
            || isConstantArgument(argument) != isConstantArgument(other_argument))
            return false;

        if (isConstantArgument(argument) && !isSameConstant(argument, other_argument))
            return false;
    }

    return areWrappersTransparent(arguments, result_type, other_arguments, other_result_type);
}
}
