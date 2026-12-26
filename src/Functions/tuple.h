#pragma once

#include <Functions/IFunction.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnTuple.h>
#include <DataTypes/DataTypeTuple.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/isUnquotedIdentifier.h>
#include <Common/assert_cast.h>

namespace DB
{

/** tuple(x, y, ...) is a function that allows you to group several columns.
  * tupleElement(tuple, n) is a function that allows you to retrieve a column from tuple.
  */
class FunctionTuple final : public IFunction
{
    bool enable_named_columns;

public:
    static constexpr auto name = "tuple";

    static FunctionPtr create(ContextPtr context);

    explicit FunctionTuple(bool enable_named_columns_ = false) : enable_named_columns(enable_named_columns_) { }

    [[nodiscard]] String getName() const override { return name; }

    /// `enable_named_columns_in_function_tuple` names the elements only after unique arguments that are identifiers, not e.g. after
    /// `x + 1`.
    [[nodiscard]] bool resultSettingsDependOnConstants() const override { return true; }

    [[nodiscard]] bool resultDependsOnSettingOfConstants(
        const FunctionResultSetting & /*setting*/, const ColumnsWithTypeAndName & arguments, const DataTypePtr & /*result_type*/) const override
    {
        NameSet name_set;
        for (const auto & argument : arguments)
        {
            if (!isUnquotedIdentifier(argument.name) || !name_set.emplace(argument.name).second)
                return false;
        }
        return !arguments.empty();
    }

    [[nodiscard]] bool isVariadic() const override { return true; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }

    [[nodiscard]] bool isInjective(const ColumnsWithTypeAndName &) const override { return true; }

    /// Even with `enable_named_columns_in_function_tuple`, only a named tuple uses the names of the arguments.
    [[nodiscard]] bool dependsOnArgumentNames(const DataTypePtr & result_type) const override
    {
        return assert_cast<const DataTypeTuple &>(*result_type).hasExplicitNames();
    }

    [[nodiscard]] std::optional<Names> getUsedArgumentNames(const DataTypePtr & result_type) const override
    {
        if (!dependsOnArgumentNames(result_type))
            return {};
        return assert_cast<const DataTypeTuple &>(*result_type).getElementNames();
    }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }

    /// tuple(..., Nothing, ...) -> Tuple(..., Nothing, ...)
    [[nodiscard]] bool useDefaultImplementationForNothing() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }

    /// Documentation-only — collects N argument types into a `Tuple` (or an
    /// empty `Tuple()` for zero args). With `enable_named_columns_in_function_tuple`
    /// and all-unique unquoted-identifier argument names, the result is a
    /// named tuple — that's not expressible in the DSL, so the legacy
    /// `getReturnTypeImpl` stays authoritative.
    [[nodiscard]] String getSignatureString() const override
    {
        return "(A1 : Any, ...) -> Tuple(A1, ...)";
    }

    /// The signature is documentation-only: in particular, it cannot express
    /// the zero-argument case or tuple element names. Keep both return-type
    /// entry points on the authoritative implementation below.
    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        ColumnsWithTypeAndName columns;
        columns.reserve(arguments.size());
        for (const auto & type : arguments)
            columns.emplace_back(nullptr, type, String{});
        return getReturnTypeImpl(columns);
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        if (arguments.empty())
            return make_intrusive<DataTypeTuple>(DataTypes{});

        DataTypes types;
        Names names;
        NameSet name_set;
        for (const auto & argument : arguments)
        {
            types.emplace_back(argument.type);
            names.emplace_back(argument.name);
            name_set.emplace(argument.name);
        }

        if (enable_named_columns && name_set.size() == names.size()
            && std::all_of(names.cbegin(), names.cend(), [](const auto & n) { return isUnquotedIdentifier(n); }))
            return make_intrusive<DataTypeTuple>(types, names);
        return make_intrusive<DataTypeTuple>(types);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        if (arguments.empty())
            return DataTypeTuple({}).createColumnConstWithDefaultValue(input_rows_count);

        size_t tuple_size = arguments.size();
        Columns tuple_columns(tuple_size);
        for (size_t i = 0; i < tuple_size; ++i)
        {
            /** If tuple is mixed of constant and not constant columns,
              *  convert all to non-constant columns,
              *  because many places in code expect all non-constant columns in non-constant tuple.
              */
            tuple_columns[i] = arguments[i].column->convertToFullColumnIfConst();
        }
        return ColumnTuple::create(tuple_columns);
    }
};

}
