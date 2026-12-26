#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/IColumn.h>
#include <Columns/MaskOperations.h>

#include <Core/callOnTypeIndex.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/getLeastSupertype.h>

#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>

#include <Interpreters/castColumn.h>
#include <Interpreters/Context_fwd.h>

#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

namespace
{

void markNonDefaultRows(const IColumn & column, PaddedPODArray<UInt8> & non_default)
{
    /// `ColumnAggregateFunction` lacks `getIndicesOfNonDefaultRows` and has no default rows.
    const auto defaults = column.getNumberOfDefaultRows();
    if (defaults == column.size())
        return;
    if (defaults == 0)
    {
        std::fill(non_default.begin(), non_default.end(), 1);
        return;
    }
    IColumn::Offsets rows;
    column.getIndicesOfNonDefaultRows(rows, 0, 0);
    for (auto row : rows)
        non_default[row] = 1;
}

template <typename EnumType>
void markNonDefaultEnumRows(const IColumn & column, const EnumType & type, PaddedPODArray<UInt8> & non_default)
{
    const auto & data = assert_cast<const typename EnumType::ColumnType &>(column).getData();
    const auto first_value = type.getDefaultValue();
    for (size_t row = 0; row < data.size(); ++row)
        non_default[row] |= data[row] != first_value;
}

/// The default of an `Enum` is its first value, not 0; elsewhere `isDefaultAt` decides, as for a whole column.
void markNonDefaultRows(const IColumn & column, const IDataType & type, PaddedPODArray<UInt8> & non_default)
{
    if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(&type))
    {
        const auto & tuple_column = assert_cast<const ColumnTuple &>(column);
        for (size_t i = 0; i < tuple_type->getElements().size(); ++i)
            markNonDefaultRows(tuple_column.getColumn(i), *tuple_type->getElement(i), non_default);
    }
    else if (type.isDefaultInsertTrivial())
        markNonDefaultRows(column, non_default);
    else if (const auto * object_type = typeid_cast<const DataTypeObject *>(&type))
    {
        const auto & object_column = assert_cast<const ColumnObject &>(column);
        for (const auto & [path, path_column] : object_column.getTypedPaths())
            markNonDefaultRows(*path_column, *object_type->getTypedPaths().at(path), non_default);
        for (const auto & [path, path_column] : object_column.getDynamicPaths())
            markNonDefaultRows(*path_column, non_default);
        markNonDefaultRows(*object_column.getSharedDataPtr(), non_default);
    }
    else if (const auto * enum8 = typeid_cast<const DataTypeEnum8 *>(&type))
        markNonDefaultEnumRows(column, *enum8, non_default);
    else if (const auto * enum16 = typeid_cast<const DataTypeEnum16 *>(&type))
        markNonDefaultEnumRows(column, *enum16, non_default);
    else
        markNonDefaultRows(column, non_default);
}

/// A column whose default rows are the rows of `argument` holding the default of its type.
ColumnPtr getDefaultRowsProbe(const ColumnWithTypeAndName & argument)
{
    if (argument.type->isDefaultInsertTrivial())
        return argument.column;

    auto column = argument.column->convertToFullIfWrapped();
    auto probe = ColumnUInt8::create(column->size(), static_cast<UInt8>(0));
    markNonDefaultRows(*column, *argument.type, probe->getData());
    return probe;
}

/// For numbers, fill the result while building the mask for the next argument.
/// The rows still unresolved at the end form the null map of a `Nullable` result.
template <typename T>
ColumnPtr executeLazyNumbers(ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t rows)
{
    /// Only a column with both default and non-default rows needs a mask.
    size_t first = 0;
    for (; first < arguments.size(); ++first)
    {
        auto & argument = arguments[first];
        executeColumnIfNeeded(argument);
        const auto defaults = argument.column->getNumberOfDefaultRows();
        if (defaults == 0)
            return castColumn(argument, result_type);
        if (defaults != rows)
            break;
    }
    if (first == arguments.size())
    {
        auto defaults = result_type->createColumn();
        defaults->insertManyDefaults(rows);
        return defaults;
    }

    const auto number_type = removeNullable(result_type);
    auto result = number_type->createColumn();
    result->insertManyDefaults(rows);
    auto unresolved = ColumnUInt8::create(rows, static_cast<UInt8>(1));
    auto & data = assert_cast<ColumnVectorOrDecimal<T> &>(*result).getData();
    auto & mask = unresolved->getData();
    for (size_t i = first; i < arguments.size(); ++i)
    {
        auto & argument = arguments[i];
        if (i != first)
            maskedExecute(argument, mask);

        /// Numeric widening preserves zero. The common decimal scale is the maximum input scale,
        /// so conversion never truncates a nonzero value. Keep the original nullability because
        /// zero is a value for `Nullable` arguments.
        const auto column = castColumn(argument, argument.type->isNullable() ? result_type : number_type)->convertToFullIfWrapped();
        const auto * nullable = typeid_cast<const ColumnNullable *>(column.get());
        const auto & values = assert_cast<const ColumnVectorOrDecimal<T> &>(nullable ? nullable->getNestedColumn() : *column);
        size_t remaining = 0;
        for (size_t row = 0; row < rows; ++row)
        {
            const bool is_default = nullable ? nullable->isNullAt(row) : values.isDefaultAt(row);
            if (mask[row] && !is_default)
                data[row] = values.getData()[row];
            mask[row] &= is_default;
            remaining += mask[row];
        }
        if (remaining == 0)
            break;
    }

    if (result_type->isNullable())
        return ColumnNullable::create(std::move(result), std::move(unresolved));
    return result;
}

void selectRows(IColumn & result, const IColumn & first, const IColumn & second, const IColumn::Filter & use_second)
{
    /// All tuple elements use the same mask, so each can use its column's bulk insertion.
    if (auto * tuple = typeid_cast<ColumnTuple *>(&result))
    {
        const auto & left = assert_cast<const ColumnTuple &>(first);
        const auto & right = assert_cast<const ColumnTuple &>(second);
        for (size_t i = 0; i < tuple->tupleSize(); ++i)
            selectRows(tuple->getColumn(i), left.getColumn(i), right.getColumn(i), use_second);
        tuple->addSize(use_second.size());
    }
    else
        result.insertFromEither(second, false, first, false, use_second);
}

struct LazyRows
{
    IColumn::Filter use_second;
    /// At most 1024 arguments. The argument count denotes the result type's default.
    PaddedPODArray<UInt16> source;
};

LazyRows executeLazyArguments(ColumnsWithTypeAndName & arguments, const IDataType & result_type, size_t rows)
{
    LazyRows selected;
    IColumn::Filter unresolved;
    IColumn::Filter non_default;
    const size_t count = arguments.size();
    /// If the last argument has the result type, even its default is the correct result.
    const bool take_last = arguments.back().type->equals(result_type);
    for (size_t i = 0; i < count; ++i)
    {
        auto & argument = arguments[i];
        if (unresolved.empty())
            executeColumnIfNeeded(argument);
        else
            maskedExecute(argument, unresolved);

        if (take_last && i + 1 == count)
        {
            if (unresolved.empty())
                arguments = {argument};
            else if (count == 2)
                selected.use_second = std::move(unresolved);
            break;
        }

        non_default.resize(rows);
        std::fill(non_default.begin(), non_default.end(), 0);
        const auto column = argument.type->isDefaultInsertTrivial() && !isTuple(*argument.type)
            ? argument.column : argument.column->convertToFullIfWrapped();
        markNonDefaultRows(*column, *argument.type, non_default);

        if (unresolved.empty())
        {
            const size_t num_non_default = countBytesInFilter(non_default);
            if (num_non_default == 0)
                continue;
            if (num_non_default == rows)
            {
                arguments = {argument};
                break;
            }
            if (count == 2 && take_last)
            {
                unresolved.swap(non_default);
                for (auto & value : unresolved)
                    value = !value;
                continue;
            }

            unresolved.resize_fill(rows, 1);
            selected.source.resize_fill(rows, static_cast<UInt16>(take_last ? count - 1 : count));
        }

        /// Record the winning argument while computing the mask for the next one.
        size_t remaining = 0;
        for (size_t row = 0; row < rows; ++row)
        {
            if (unresolved[row] && non_default[row])
                selected.source[row] = static_cast<UInt16>(i);
            unresolved[row] &= !non_default[row];
            remaining += unresolved[row];
        }
        if (remaining == 0)
        {
            arguments.resize(i + 1);
            break;
        }
    }
    return selected;
}

/// Implements the function which takes a set of arguments and
/// returns the value of the leftmost non-falsey argument.
/// If all arguments are falsey, returns the default value for the result type.
/// Result type is the supertype of all arguments.
class FunctionFirstNonDefault final : public IFunction
{
public:
    static constexpr auto name = "firstNonDefault";

    static FunctionPtr create(ContextPtr)
    {
        return std::make_shared<FunctionFirstNonDefault>();
    }

    FunctionFirstNonDefault() = default;

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }

    bool isShortCircuit(ShortCircuitSettings & settings, size_t number_of_arguments) const override
    {
        settings.arguments_with_disabled_lazy_execution.insert(0);
        /// The masks are nested, so a subexpression shared by several deferred arguments can also be evaluated lazily.
        settings.enable_lazy_execution_for_common_descendants_of_arguments = number_of_arguments > 2;
        return number_of_arguments > 1;
    }

    [[nodiscard]] ColumnNumbers getArgumentsThatDontImplyNullableReturnType(size_t number_of_arguments) const override
    {
        ColumnNumbers args;
        for (size_t i = 0; i + 1 < number_of_arguments; ++i)
            args.push_back(i);
        return args;
    }

    [[nodiscard]] String getSignatureString() const override
    {
        /// Variadic over T1..Tn; the type-function ellipsis needs the variable index to
        /// build the group-to-repeat, hence the explicit `T1` rather than bare `T`.
        return "(T1, ...) -> leastSupertype(T1, ...)";
    }

    /// Cap the arity at 1024 like the legacy `getReturnTypeImpl` did. The DSL
    /// signature has no upper-bound matcher, so enforce it here before
    /// delegating to the DSL for the actual return-type computation.
    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        constexpr size_t max_args = 1024;
        if (arguments.size() > max_args)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Function {} requires at most {} arguments, got {}", getName(), max_args, arguments.size());
        return IFunction::getReturnTypeImpl(arguments);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & input_arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        const auto last_lazy_argument = checkShortCircuitArguments(input_arguments);
        ColumnsWithTypeAndName evaluated;
        LazyRows selected;
        if (last_lazy_argument >= 0)
        {
            if (input_rows_count == 0)
                return result_type->createColumn();

            evaluated = input_arguments;
            const auto & nested_type = removeNullable(*result_type);
            const auto is_number_or_null = [](const ColumnWithTypeAndName & arg)
            {
                return isNumber(removeNullable(*arg.type)) || arg.type->onlyNull();
            };
            if (isNumber(nested_type) && std::ranges::all_of(evaluated, is_number_or_null))
            {
                ColumnPtr result;
                auto execute_numeric = [&]<typename T>(TypePair<void, T>)
                {
                    result = executeLazyNumbers<T>(evaluated, result_type, input_rows_count);
                    return true;
                };
                if (!callOnBasicType<void, true, true, true, false>(nested_type.getTypeId(), execute_numeric))
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected number type {}", nested_type.getName());
                return result;
            }

            selected = executeLazyArguments(evaluated, *result_type, input_rows_count);
        }

        const auto & arguments = last_lazy_argument >= 0 ? evaluated : input_arguments;
        if (arguments.size() == 1)
            return last_lazy_argument >= 0 ? castColumn(arguments[0], result_type) : arguments[0].column;

        size_t num_columns = arguments.size();

        auto result_col = result_type->createColumn();

        /// Cast all arguments to the result type
        /// Use this columns to insert values into the result column
        VectorWithMemoryTracking<ColumnPtr> casted_columns;
        casted_columns.reserve(num_columns);
        for (const auto & arg : arguments)
        {
            auto casted_column = castColumn(arg, result_type);
            casted_column = casted_column->convertToFullColumnIfConst();
            casted_column = casted_column->convertToFullColumnIfSparse();

            if (casted_column->getDataType() != result_col->getDataType())
            {
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "All arguments must cast to the same type, got {} and {} for result type {}",
                    casted_column->dumpStructure(), result_col->dumpStructure(), result_type->getName());
            }

            casted_columns.push_back(std::move(casted_column));
        }

        if (input_rows_count == 0)
            return result_col;

        if (!selected.use_second.empty())
        {
            selectRows(*result_col, *casted_columns[0], *casted_columns[1], selected.use_second);
            return result_col;
        }

        const bool trivial_result_default = result_type->isDefaultInsertTrivial();
        if (last_lazy_argument >= 0)
        {
            if (selected.source.empty())
            {
                result_type->insertManyDefaultsInto(*result_col, input_rows_count);
                return result_col;
            }
            result_col->reserve(input_rows_count);
            for (size_t row = 0; row < input_rows_count; ++row)
            {
                if (selected.source[row] < num_columns)
                    result_col->insertFrom(*casted_columns[selected.source[row]], row);
                else if (trivial_result_default)
                    result_col->insertDefault();
                else
                    result_type->insertDefaultInto(*result_col);
            }
            return result_col;
        }

        /// A value is "falsey" if it is the default of the ORIGINAL argument's type (NULL for Nullable).
        VectorWithMemoryTracking<ColumnPtr> default_probes(num_columns);
        auto get_default_probe = [&](size_t arg_idx) -> const IColumn &
        {
            if (!default_probes[arg_idx])
                default_probes[arg_idx] = getDefaultRowsProbe(arguments[arg_idx]);
            return *default_probes[arg_idx];
        };

        size_t first = 0;
        for (; first < num_columns; ++first)
        {
            size_t num_defaults = get_default_probe(first).getNumberOfDefaultRows();
            if (num_defaults == 0)
                return casted_columns[first];
            if (num_defaults != input_rows_count)
                break;
        }

        if (first == num_columns)
        {
            if (trivial_result_default)
                result_col->insertManyDefaults(input_rows_count);
            else
                result_type->insertManyDefaultsInto(*result_col, input_rows_count);
            return result_col;
        }

        /// Only `ColumnAggregateFunction` lacks `getIndicesOfNonDefaultRows`, and it has no default rows.
        IColumn::Offsets non_default_rows;
        get_default_probe(first).getIndicesOfNonDefaultRows(non_default_rows, 0, 0);

        result_col->reserve(input_rows_count);
        VectorWithMemoryTracking<const IColumn *> probe_columns(num_columns, nullptr);
        auto insert_from_next_arguments = [&](size_t row)
        {
            for (size_t arg_idx = first + 1; arg_idx < num_columns; ++arg_idx)
            {
                const IColumn *& probe = probe_columns[arg_idx];
                if (!probe)
                    probe = &get_default_probe(arg_idx);
                if (!probe->isDefaultAt(row))
                {
                    result_col->insertFrom(*casted_columns[arg_idx], row);
                    return;
                }
            }
            if (trivial_result_default)
                result_col->insertDefault();
            else
                result_type->insertDefaultInto(*result_col);
        };

        size_t row = 0;
        for (size_t i = 0; i < non_default_rows.size();)
        {
            size_t run_start = non_default_rows[i];
            size_t run_end = run_start + 1;
            for (++i; i < non_default_rows.size() && non_default_rows[i] == run_end; ++i)
                ++run_end;

            for (; row < run_start; ++row)
                insert_from_next_arguments(row);
            if (run_end - run_start == 1)
                result_col->insertFrom(*casted_columns[first], run_start);
            else
                result_col->insertRangeFrom(*casted_columns[first], run_start, run_end - run_start);
            row = run_end;
        }
        for (; row < input_rows_count; ++row)
            insert_from_next_arguments(row);

        return result_col;
    }
};

}

REGISTER_FUNCTION(FirstNonDefault)
{
    FunctionDocumentation doc{};
    doc.description = "Returns the first non-default value from a set of arguments";
    doc.syntax = "firstNonDefault(arg1[, arg2[ ...]])";
    doc.arguments = {
        {"arg1", "The first argument to check"},
        {"arg2", "The second argument to check"},
        {"...", "Additional arguments to check"},
    };

    doc.returned_value = FunctionDocumentation::ReturnedValue{"Result type is the supertype of all arguments", {}};
    doc.examples = {
        {"integers", "SELECT firstNonDefault(0, 1, 2)", "1"},
        {"strings", "SELECT firstNonDefault('', 'hello', 'world')", "hello"},
        {"nulls", "SELECT firstNonDefault(NULL, 0 :: UInt8, 1 :: UInt8)", "1"},
        {"nullable zero", "SELECT firstNonDefault(NULL, 0 :: Nullable(UInt8), 1 :: Nullable(UInt8))", "0"},
        {"enum", "SELECT firstNonDefault('a' :: Enum8('a' = 1, 'b' = 2), 'b' :: Enum8('a' = 1, 'b' = 2))", "b"},
    };
    doc.category = {FunctionDocumentation::Category::Null};

    doc.introduced_in = {25, 9};
    factory.registerFunction<FunctionFirstNonDefault>(doc, FunctionFactory::Case::Insensitive);
}

}
