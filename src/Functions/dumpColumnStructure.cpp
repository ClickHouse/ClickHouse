#include <Columns/ColumnConst.h>
#include <Columns/IColumn.h>
#include <Functions/IFunction.h>
#include <Functions/FunctionFactory.h>
#include <DataTypes/DataTypeString.h>
#include <Core/Field.h>


namespace DB
{
namespace
{

/// Dump the structure of type and column.
class FunctionDumpColumnStructure final : public IFunction
{
public:
    static constexpr auto name = "dumpColumnStructure";
    static FunctionPtr create(ContextPtr)
    {
        return std::make_shared<FunctionDumpColumnStructure>();
    }

    [[nodiscard]] String getName() const override
    {
        return name;
    }

    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForNothing() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForFixedArray() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForSparseColumns() const override { return false; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }
    [[nodiscard]] bool isDeterministic() const override { return false; }
    [[nodiscard]] bool isDeterministicInScopeOfQuery() const override { return false; }
    [[nodiscard]] bool isBlockDependent(const DataTypes & /*arguments*/) const override { return true; }

    [[nodiscard]] size_t getNumberOfArguments() const override
    {
        return 1;
    }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(Any) -> String";
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        const auto & elem = arguments[0];

        /// Note that the result is not a constant, because it contains columns size.

        return DataTypeString().createColumnConst(input_rows_count,
                elem.type->getName() + ", " + elem.column->dumpStructure())->convertToFullColumnIfConst();
    }
};

}

REGISTER_FUNCTION(DumpColumnStructure)
{
    FunctionDocumentation::Description description = R"(
Outputs a detailed description of the internal structure of a column and its data type.
)";
    FunctionDocumentation::Syntax syntax = "dumpColumnStructure(x)";
    FunctionDocumentation::Arguments arguments = {
        {"x", "Value for which to get the description of.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns a description of the column structure used for representing the value.", {"String"}};
    FunctionDocumentation::Examples examples = {
    {
        "Usage example",
        R"(
SELECT dumpColumnStructure(CAST('2018-01-01 01:02:03', 'DateTime'));
        )",
        R"(
┌─dumpColumnStructure(CAST('2018-01-01 01:02:03', 'DateTime'))─┐
│ DateTime, Const(size = 1, UInt32(size = 1))                  │
└──────────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionDumpColumnStructure>(documentation);
}

}
