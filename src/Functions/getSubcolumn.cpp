#include <Functions/IFunction.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeMap.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Interpreters/getColumnFromBlock.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
}

namespace
{

class FunctionGetSubcolumn final : public IFunction
{
public:
    static constexpr auto name = "getSubcolumn";
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionGetSubcolumn>(); }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForDynamic() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1}; }

    /// Declarative signature — looks up the named subcolumn's type on the
    /// first argument via the `subcolumnTypeOf` type function.
    [[nodiscard]] String getSignatureString() const override
    {
        return "(T : Any, const name String) -> subcolumnTypeOf(T, name)";
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t /*input_rows_count*/) const override
    {
        auto subcolumn_name = getSubcolumnName(arguments);
        return arguments[0].type->getSubcolumn(subcolumn_name, arguments[0].column);
    }

private:
    static std::string_view getSubcolumnName(const ColumnsWithTypeAndName & arguments)
    {
        const auto * column = arguments[1].column.get();
        if (!isString(arguments[1].type) || !column || !checkAndGetColumnConstStringOrFixedString(column))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                "The second argument of function {} should be a constant string with the name of a subcolumn", name);

        return column->getDataAt(0);
    }
};

/// Internal helper used when extracting a `Map` `key_<k>` / `exists_<k>` subcolumn across a
/// schema change (`source_type` -> `target_type`) without casting unrelated sibling entries.
class FunctionGetSubcolumnAsType final : public IFunction
{
public:
    static constexpr auto name = "__getSubcolumnAsType";
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionGetSubcolumnAsType>(); }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 3; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForDynamic() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1, 2}; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        auto subcolumn_name = getStringConstant(arguments[1], "second");
        auto target_type = DataTypeFactory::instance().get(String(getStringConstant(arguments[2], "third")));
        return target_type->getSubcolumnType(subcolumn_name);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t /*input_rows_count*/) const override
    {
        auto subcolumn_name = getStringConstant(arguments[1], "second");
        auto target_type = DataTypeFactory::instance().get(String(getStringConstant(arguments[2], "third")));
        if (arguments[0].type->equals(*target_type) && arguments[0].type->getName() == target_type->getName())
            return arguments[0].type->getSubcolumn(subcolumn_name, arguments[0].column);
        return extractCrossTypeMapSubcolumn(arguments[0].column, arguments[0].type, target_type, subcolumn_name);
    }

private:
    static std::string_view getStringConstant(const ColumnWithTypeAndName & arg, const char * ordinal)
    {
        const auto * column = arg.column.get();
        if (!isString(arg.type) || !column || !isColumnConst(*column))
            throw Exception(
                ErrorCodes::ILLEGAL_COLUMN,
                "The {} argument of function {} should be a constant String",
                ordinal, name);
        return column->getDataAt(0);
    }
};

/// Internal helper used when normalizing `Map` columns in `DEFAULT`/`MATERIALIZED` expression
/// chains (e.g. `addMissingDefaults` on `INSERT` into `map_normalize_keys = 1` tables).
class FunctionNormalizeMapKeysInternal final : public IFunction
{
public:
    static constexpr auto name = "__normalizeMapKeys";
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionNormalizeMapKeysInternal>(); }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForDynamic() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        return arguments.front();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t) const override
    {
        return normalizeMapColumnKeys(arguments.front().column, *result_type);
    }
};

}

REGISTER_FUNCTION(GetSubcolumn)
{
    factory.registerFunction<FunctionGetSubcolumnAsType>(FunctionDocumentation::INTERNAL_FUNCTION_DOCS);
    factory.registerFunction<FunctionNormalizeMapKeysInternal>(FunctionDocumentation::INTERNAL_FUNCTION_DOCS);

    factory.registerFunction<FunctionGetSubcolumn>(FunctionDocumentation{
        .description=R"(
Receives the expression or identifier and constant string with the name of subcolumn.

Returns requested subcolumn extracted from the expression.
)",
        .syntax = "getSubcolumn(nested_value, subcolumn_name)",
        .examples{{"getSubcolumn",
             R"(
SELECT getSubcolumn(array_col, 'size0'), getSubcolumn(tuple_col, 'elem_name')
FROM values('array_col Array(UInt32), tuple_col Tuple(elem_name String)', ([1, 2, 3], tuple('abc')));
             )",
             R"(
┌─getSubcolumn(array_col, 'size0')─┬─getSubcolumn(tuple_col, 'elem_name')─┐
│                                3 │ abc                                  │
└──────────────────────────────────┴──────────────────────────────────────┘
             )"}},
        .introduced_in = {23, 3},
        .category = FunctionDocumentation::Category::Other
    });
}

}
