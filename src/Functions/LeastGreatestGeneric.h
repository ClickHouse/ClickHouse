#pragma once

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnVector.h>
#include <Common/NaNUtils.h>
#include <Common/VectorWithMemoryTracking.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/getLeastSupertype.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/NumberTraits.h>
#include <Interpreters/Context.h>
#include <Interpreters/castColumn.h>
#include <Core/Settings.h>
#include <Functions/castTypeToEither.h>
#include <Functions/IFunction.h>
#include <Functions/FunctionFactory.h>

#include <span>

namespace DB
{

namespace Setting
{
    extern const SettingsBool least_greatest_legacy_null_behavior;
}

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}


enum class LeastGreatest : uint8_t
{
    Least,
    Greatest
};

/// Whether `candidate` replaces `best` as the result: NaN loses against any number, and on ties `best` is kept.
template <LeastGreatest kind, typename T>
bool candidateReplacesBest(T best, T candidate)
{
    if constexpr (kind == LeastGreatest::Least)
        return candidate < best || isNaN(best);
    else
        return candidate > best || isNaN(best);
}


template <LeastGreatest kind>
class FunctionLeastGreatestGeneric final : public IFunction
{
public:
    static constexpr auto name = kind == LeastGreatest::Least ? "least" : "greatest";
    static FunctionPtr create(ContextPtr context) { return std::make_shared<FunctionLeastGreatestGeneric<kind>>(context); }

    /// TODO Remove support for legacy NULL behavior (can be done end of 2026)

    explicit FunctionLeastGreatestGeneric(ContextPtr context)
        : legacy_null_behavior(context->getSettingsRef()[Setting::least_greatest_legacy_null_behavior])
    {
    }

private:
    /// A constant argument is kept as its single data row instead of being materialized.
    struct ConvertedColumn
    {
        ColumnPtr column = nullptr;
        bool is_const = false;
    };

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return legacy_null_behavior; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & types) const override
    {
        if (types.empty())
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} cannot be called without arguments", getName());

        return getLeastSupertype(types);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        if (arguments.size() == 1)
            return arguments[0].column;

        VectorWithMemoryTracking<ConvertedColumn> converted_columns;
        converted_columns.reserve(arguments.size());
        bool has_const_column = false;
        for (const auto & argument : arguments)
        {
            if (!legacy_null_behavior && argument.type->onlyNull())
                continue; /// ignore NULL arguments

            auto converted_col = castColumn(argument, result_type);
            if (const auto * const_column = checkAndGetColumn<ColumnConst>(converted_col.get()))
            {
                converted_columns.push_back({const_column->getDataColumnPtr(), true});
                has_const_column = true;
            }
            else
            {
                converted_columns.push_back({converted_col->convertToFullColumnIfConst(), false});
            }
        }

        if (!legacy_null_behavior && converted_columns.empty())
            return arguments[0].column;
        else if (!legacy_null_behavior && converted_columns.size() == 1)
        {
            if (converted_columns[0].is_const)
                return ColumnConst::create(converted_columns[0].column, input_rows_count);
            return converted_columns[0].column;
        }

        if (ColumnPtr res = executeNumeric(converted_columns, result_type, input_rows_count))
            return res;

        if constexpr (kind == LeastGreatest::Greatest)
        {
            const auto * array = typeid_cast<const ColumnArray *>(converted_columns.front().column.get());
            if (array && checkAndGetColumn<ColumnNullable>(&array->getData()))
                return greatestNullableArrays(converted_columns, result_type, input_rows_count);
        }

        if (ColumnPtr res = executeWithOneNonConstColumn(converted_columns, result_type, input_rows_count))
            return res;

        auto result_column = result_type->createColumn();
        result_column->reserve(input_rows_count);

        if (!has_const_column)
        {
            for (size_t row_num = 0; row_num < input_rows_count; ++row_num)
            {
                size_t best_arg = 0;
                for (size_t arg = 1; arg < converted_columns.size(); ++arg)
                {
                    if constexpr (kind == LeastGreatest::Least)
                    {
                        auto cmp_result = converted_columns[arg].column->compareAt(
                            row_num, row_num, *converted_columns[best_arg].column, 1);
                        if (cmp_result < 0)
                            best_arg = arg;
                    }
                    else
                    {
                        auto cmp_result = converted_columns[arg].column->compareAt(
                            row_num, row_num, *converted_columns[best_arg].column, -1);
                        if (cmp_result > 0)
                            best_arg = arg;
                    }
                }

                result_column->insertFrom(*converted_columns[best_arg].column, row_num);
            }

            return result_column;
        }

        for (size_t row_num = 0; row_num < input_rows_count; ++row_num)
        {
            size_t best_arg = 0;
            size_t best_row = converted_columns[0].is_const ? 0 : row_num;
            for (size_t arg = 1; arg < converted_columns.size(); ++arg)
            {
                const auto & current = converted_columns[arg];
                const size_t current_row = current.is_const ? 0 : row_num;

                if constexpr (kind == LeastGreatest::Least)
                {
                    auto cmp_result = current.column->compareAt(current_row, best_row, *converted_columns[best_arg].column, 1);
                    if (cmp_result < 0)
                    {
                        best_arg = arg;
                        best_row = current_row;
                    }
                }
                else
                {
                    auto cmp_result = current.column->compareAt(current_row, best_row, *converted_columns[best_arg].column, -1);
                    if (cmp_result > 0)
                    {
                        best_arg = arg;
                        best_row = current_row;
                    }
                }
            }

            result_column->insertFrom(*converted_columns[best_arg].column, best_row);
        }

        return result_column;
    }

    /// A `NULL` element sorts after a value in array comparisons, whereas a top-level `NULL` argument is ignored.
    /// `compareAt` takes one hint for `NULL` and `NaN`. Check nulls separately so a number still wins over `NaN`.
    static ColumnPtr greatestNullableArrays(
        const VectorWithMemoryTracking<ConvertedColumn> & columns, const DataTypePtr & result_type, size_t input_rows_count)
    {
        auto greater = [](const ColumnArray & lhs, size_t l, const ColumnArray & rhs, size_t r)
        {
            const auto & left = lhs.getData();
            const auto & right = rhs.getData();
            const size_t left_size = lhs.getSize(l);
            const size_t right_size = rhs.getSize(r);
            const size_t common_size = std::min(left_size, right_size);
            for (size_t i = 0; i < common_size; ++i)
            {
                const size_t a = lhs.getOffset(l) + i;
                const size_t b = rhs.getOffset(r) + i;
                const int hint = left.isNullAt(a) || right.isNullAt(b) ? 1 : -1;
                if (int cmp = left.compareAt(a, b, right, hint))
                    return cmp > 0;
            }
            return left_size > right_size;
        };

        auto result = result_type->createColumn();
        result->reserve(input_rows_count);
        for (size_t row = 0; row < input_rows_count; ++row)
        {
            const auto * best = &assert_cast<const ColumnArray &>(*columns.front().column);
            size_t best_row = columns.front().is_const ? 0 : row;
            for (size_t arg = 1; arg < columns.size(); ++arg)
            {
                const auto & current = assert_cast<const ColumnArray &>(*columns[arg].column);
                const size_t current_row = columns[arg].is_const ? 0 : row;
                if (greater(current, current_row, *best, best_row))
                {
                    best = &current;
                    best_row = current_row;
                }
            }
            result->insertFrom(*best, best_row);
        }
        return result;
    }

    /// One non-constant argument and constant ones. Does the same comparisons as the per-row loop, without a virtual call
    /// per row: the column is compared with a constant only in the rows where it is still the best argument, and two
    /// constants are compared once instead of in each row.
    static ColumnPtr executeWithOneNonConstColumn(
        const VectorWithMemoryTracking<ConvertedColumn> & columns, const DataTypePtr & result_type, size_t input_rows_count)
    {
        static constexpr int direction = kind == LeastGreatest::Least ? 1 : -1;

        std::optional<size_t> non_const_arg;
        VectorWithMemoryTracking<size_t> const_args;
        for (size_t arg = 0; arg < columns.size(); ++arg)
        {
            if (columns[arg].is_const)
                const_args.push_back(arg);
            else if (non_const_arg)
                return nullptr;
            else
                non_const_arg = arg;
        }

        if (!non_const_arg)
            return nullptr;

        const ColumnPtr & column = columns[*non_const_arg].column;

        /// Returns the first of the best constants among `args`.
        auto best_const_of = [&](std::span<const size_t> args)
        {
            size_t best = args.front();
            for (size_t arg : args.subspan(1))
            {
                if (columns[arg].column->compareAt(0, 0, *columns[best].column, direction) * direction < 0)
                    best = arg;
            }
            return best;
        };

        /// The constants the column is compared with, in order: the best of those before it, then those after it.
        const size_t num_consts_before = std::ranges::count_if(const_args, [&](size_t arg) { return arg < *non_const_arg; });
        if (num_consts_before > 1)
        {
            const_args[num_consts_before - 1] = best_const_of(std::span(const_args).first(num_consts_before));
            const_args.erase(const_args.begin(), const_args.begin() + num_consts_before - 1);
        }

        /// The rows where the column is the best of the arguments compared so far.
        IColumn::Filter take_column(input_rows_count, 1);
        PaddedPODArray<Int8> compare_results(input_rows_count);
        PaddedPODArray<UInt64> rows_to_compare;

        /// The position in `const_args` of the first constant that is better than the column in some row.
        std::optional<size_t> first_better;

        /// The rows are compared with all constants chunk by chunk, so that they stay in the cache, as in the per-row loop.
        static constexpr size_t rows_per_chunk = 256;
        for (size_t chunk_begin = 0; chunk_begin < input_rows_count; chunk_begin += rows_per_chunk)
        {
            const size_t chunk_end = std::min(input_rows_count, chunk_begin + rows_per_chunk);
            for (size_t i = 0; i < const_args.size(); ++i)
            {
                /// One more element, because each row is written before it is known whether it is kept.
                rows_to_compare.resize(chunk_end - chunk_begin + 1);
                size_t num_rows_to_compare = 0;
                for (size_t row = chunk_begin; row < chunk_end; ++row)
                {
                    rows_to_compare[num_rows_to_compare] = row;
                    num_rows_to_compare += take_column[row];
                }
                if (num_rows_to_compare == 0)
                    break;
                rows_to_compare.resize(num_rows_to_compare);
                column->compareColumn(*columns[const_args[i]].column, 0, &rows_to_compare, compare_results, direction, direction);

                /// The column stays the best if it is better, or equal and before the constant.
                const Int8 max_result_to_keep = *non_const_arg < const_args[i] ? 0 : -1;
                UInt8 column_lost = 0;
                for (size_t row = chunk_begin; row < chunk_end; ++row)
                {
                    const UInt8 keep = take_column[row] & (compare_results[row] <= max_result_to_keep);
                    column_lost |= take_column[row] & !keep;
                    take_column[row] = keep;
                }
                if (column_lost && (!first_better || i < *first_better))
                    first_better = i;
            }
        }

        auto result_column = result_type->createColumn();

        /// `Dynamic` and `JSON` choose the types and paths to keep from all rows of a source, including the rows not taken,
        /// and `ColumnArray::insertFromEither` gathers the elements one by one. Such results are built row by row.
        const bool has_dynamic_structure = result_column->hasDynamicStructure();
        if (!first_better && !has_dynamic_structure)
            return column;

        /// Where the column is worse than a constant, the constants before that one are worse than the column.
        const IColumn * best_const = first_better ? columns[best_const_of(std::span(const_args).subspan(*first_better))].column.get() : nullptr;

        result_column->reserve(input_rows_count);
        if (!has_dynamic_structure && !typeid_cast<const ColumnArray *>(result_column.get()))
        {
            result_column->insertFromEither(*column, false, *best_const, true, take_column);
            return result_column;
        }

        for (size_t row = 0; row < input_rows_count; ++row)
        {
            if (take_column[row])
                result_column->insertFrom(*column, row);
            else
                result_column->insertFrom(*best_const, 0);
        }
        return result_column;
    }

    /// Vectorized min/max fold for numeric (possibly Nullable) arguments of any arity.
    /// NULL loses against any value, so the result is NULL only where all arguments are NULL -
    /// same as the per-row loop above with null_direction_hint = 1 for least / -1 for greatest.
    /// Returns nullptr if the result type is not a (possibly Nullable) number.
    static ColumnPtr executeNumeric(const VectorWithMemoryTracking<ConvertedColumn> & columns, const DataTypePtr & result_type, size_t input_rows_count)
    {
        ColumnPtr res;
        castTypeToEither<
            DataTypeUInt8, DataTypeUInt16, DataTypeUInt32, DataTypeUInt64, DataTypeUInt128, DataTypeUInt256,
            DataTypeInt8, DataTypeInt16, DataTypeInt32, DataTypeInt64, DataTypeInt128, DataTypeInt256,
            DataTypeBFloat16, DataTypeFloat32, DataTypeFloat64>(
            removeNullable(result_type).get(),
            [&](const auto & type)
            {
                using T = typename std::decay_t<decltype(type)>::FieldType;
                res = result_type->isNullable()
                    ? executeNumericImpl<T, true>(columns, input_rows_count)
                    : executeNumericImpl<T, false>(columns, input_rows_count);
                return res != nullptr;
            });
        return res;
    }

    template <typename T, bool is_nullable>
    static ColumnPtr executeNumericImpl(const VectorWithMemoryTracking<ConvertedColumn> & columns, size_t input_rows_count)
    {
        chassert(columns.size() >= 2);

        auto res_nested = ColumnVector<T>::create();
        ColumnUInt8::MutablePtr res_null_map;
        if constexpr (is_nullable)
            res_null_map = ColumnUInt8::create();

        /// The first column is not copied into the accumulator: the first fold reads it
        /// directly and writes the accumulator, saving a full pass over the data.
        const T * first_data = nullptr;
        const UInt8 * first_null = nullptr;
        bool first_is_const = false;

        for (size_t arg = 0; arg < columns.size(); ++arg)
        {
            const IColumn * column = columns[arg].column.get();
            const bool b_is_const = columns[arg].is_const;
            const UInt8 * b_null = nullptr;
            if constexpr (is_nullable)
            {
                const auto * column_nullable = checkAndGetColumn<ColumnNullable>(column);
                if (!column_nullable)
                    return nullptr;
                b_null = column_nullable->getNullMapRawDataOrZeros();
                column = &column_nullable->getNestedColumn();
            }
            const auto * column_vector = checkAndGetColumn<ColumnVector<T>>(column);
            if (!column_vector)
                return nullptr;
            const T * b = column_vector->getData().data();

            if (arg == 0)
            {
                first_data = b;
                first_null = b_null;
                first_is_const = b_is_const;
                continue;
            }
            if (arg == 1)
            {
                res_nested->getData().resize(input_rows_count);
                if constexpr (is_nullable)
                    res_null_map->getData().resize(input_rows_count);
            }

            T * a = res_nested->getData().data();
            UInt8 * a_null = nullptr;
            if constexpr (is_nullable)
                a_null = res_null_map->getData().data();
            const T * x = arg == 1 ? first_data : a;
            const UInt8 * x_null = arg == 1 ? first_null : a_null;
            const bool x_is_const = arg == 1 && first_is_const;

            /// A constant side has a single row, so it is read at index 0 on every iteration.
            auto fold = [&]<bool x_const, bool b_const>()
            {
                for (size_t i = 0; i < input_rows_count; ++i)
                {
                    const size_t xi = x_const ? 0 : i;
                    const size_t bi = b_const ? 0 : i;
                    if constexpr (is_nullable)
                    {
                        /// NULL loses against any value, so only two non-NULL sides are actually compared.
                        if (x_null[xi])
                            a[i] = b[bi];
                        else if (b_null[bi])
                            a[i] = x[xi];
                        else
                            a[i] = candidateReplacesBest<kind>(x[xi], b[bi]) ? b[bi] : x[xi];
                        a_null[i] = x_null[xi] && b_null[bi];
                    }
                    else
                    {
                        a[i] = candidateReplacesBest<kind>(x[xi], b[bi]) ? b[bi] : x[xi];
                    }
                }
            };

            if (x_is_const && b_is_const)
                fold.template operator()<true, true>();
            else if (x_is_const)
                fold.template operator()<true, false>();
            else if (b_is_const)
                fold.template operator()<false, true>();
            else
                fold.template operator()<false, false>();
        }

        if constexpr (is_nullable)
            return ColumnNullable::create(std::move(res_nested), std::move(res_null_map));
        else
            return res_nested;
    }

    bool legacy_null_behavior;
};

template <LeastGreatest kind, typename SpecializedFunction>
class LeastGreatestOverloadResolver final : public IFunctionOverloadResolver
{
public:
    static constexpr auto name = kind == LeastGreatest::Least ? "least" : "greatest";
    static FunctionOverloadResolverPtr create(ContextPtr context_) { return std::make_unique<LeastGreatestOverloadResolver<kind, SpecializedFunction>>(context_); }

    explicit LeastGreatestOverloadResolver(ContextPtr context_)
        : context(context_)
        , legacy_null_behavior(context_->getSettingsRef()[Setting::least_greatest_legacy_null_behavior])
    {
    }

    String getName() const override { return name; }
    size_t getNumberOfArguments() const override { return 0; }
    bool isVariadic() const override { return true; }
    bool useDefaultImplementationForNulls() const override { return legacy_null_behavior; }

    /// Declarative signature — the result is the least common supertype of
    /// the inputs (or a specialized numeric result for two numeric args).
    String getSignatureString() const override
    {
        return "(A1 : Any, ...) -> leastSupertype(A1, ...)";
    }

    FunctionBasePtr buildImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & return_type) const override
    {
        DataTypes argument_types;
        for (const auto & argument : arguments)
            argument_types.push_back(argument.type);

        /// More efficient specialization for two numeric arguments.
        /// `getReturnTypeImpl` is called on `LowCardinality`-stripped types, so strip them here too:
        /// otherwise a `LowCardinality` argument sends the build down the generic implementation while
        /// the declared result type is the specialized, sign-aware one. The generic implementation then
        /// casts every argument to that type, and a sign-mixed cast wraps around
        /// (`greatest(toUInt64(1), toInt64(-1))` returned `18446744073709551615`).
        if (arguments.size() == 2)
        {
            auto arg_0_type = recursiveRemoveLowCardinality(arguments[0].type);
            auto arg_1_type = recursiveRemoveLowCardinality(arguments[1].type);
            if (legacy_null_behavior)
            {
                arg_0_type = removeNullable(arg_0_type);
                arg_1_type = removeNullable(arg_1_type);
            }
            if (isNumber(arg_0_type) && isNumber(arg_1_type))
                return std::make_unique<FunctionToFunctionBaseAdaptor>(SpecializedFunction::create(context), argument_types, return_type);
        }

        return std::make_unique<FunctionToFunctionBaseAdaptor>(
            FunctionLeastGreatestGeneric<kind>::create(context), argument_types, return_type);
    }

    DataTypePtr getReturnTypeImpl(const DataTypes & types) const override
    {
        if (types.empty())
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} cannot be called without arguments", getName());

        if (types.size() == 2)
        {
            auto arg_0_type = legacy_null_behavior ? removeNullable(types[0]) : types[0];
            auto arg_1_type = legacy_null_behavior ? removeNullable(types[1]) : types[1];
            if (isNumber(arg_0_type) && isNumber(arg_1_type))
                return SpecializedFunction::create(context)->getReturnTypeImpl(types);
        }

        return getLeastSupertype(types);
    }

    /// Bypass the DSL — the `(A1 : Any, ...) -> leastSupertype(A1, ...)` signature
    /// is documentation-only and does not capture the cross-type numeric widening
    /// performed by the two-argument specialization (e.g. signed + unsigned mixes
    /// that `getLeastSupertype` rejects but `FunctionBinaryArithmetic` resolves).
    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        DataTypes types;
        types.reserve(arguments.size());
        for (const auto & arg : arguments)
            types.push_back(arg.type);
        return getReturnTypeImpl(types);
    }

private:
    ContextPtr context;
    bool legacy_null_behavior;
};

}
