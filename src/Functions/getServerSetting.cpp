#include <Access/Common/AccessFlags.h>
#include <Access/Common/AccessType.h>
#include <Access/EnabledRowPolicies.h>
#include <Functions/IFunction.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <DataTypes/FieldToDataType.h>
#include <Interpreters/convertFieldToType.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Core/Field.h>
#include <Common/quoteString.h>
#include <Core/ServerSettings.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int ILLEGAL_COLUMN;
}

namespace
{

class FunctionGetServerSetting : public IFunction
{
public:
    static constexpr auto name = "getServerSetting";

    /// The function is `SELECT value FROM system.server_settings WHERE name = ...`, so it requires the
    /// grant that query needs, down to the columns it reads. It reads the settings directly and cannot apply
    /// row policies on `system.server_settings`, so it is rejected if one applies.
    static FunctionPtr create(ContextPtr context)
    {
        context->checkAccess(AccessType::SELECT, DatabaseCatalog::SYSTEM_DATABASE, "server_settings", Strings{"name", "value"});
        auto row_policy_filter = context->getRowPolicyFilter(DatabaseCatalog::SYSTEM_DATABASE, "server_settings", RowPolicyFilterType::SELECT_FILTER);
        if (row_policy_filter && !row_policy_filter->isAlwaysTrue())
            throw Exception(ErrorCodes::ACCESS_DENIED, "Cannot call function '{}' because a row policy is applied on table {}.{}",
                name, backQuoteIfNeed(DatabaseCatalog::SYSTEM_DATABASE), backQuoteIfNeed("server_settings"));
        return std::make_shared<FunctionGetServerSetting>();
    }

    String getName() const override { return name; }

    bool isDeterministic() const override { return false; }

    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    size_t getNumberOfArguments() const override { return 1 ; }

    ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {0}; }

    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        auto value = getValue(arguments);
        return applyVisitor(FieldToDataType{}, value);
    }

    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        auto value = getValue(arguments);
        return result_type->createColumnConst(input_rows_count, convertFieldToType(value, *result_type));
    }

private:
    Field getValue(const ColumnsWithTypeAndName & arguments) const
    {
        if (arguments.size() != 1)
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Number of arguments for function {} can't be {}, should be 1",
                getName(),
                arguments.size());

        if (!isString(arguments[0].type))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                            "The argument of function {} should be a constant string with the name of a setting",
                            String{name});
        const auto * column = arguments[0].column.get();
        if (!column || !checkAndGetColumnConstStringOrFixedString(column))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                            "The argument of function {} should be a constant string with the name of a setting",
                            String{name});

        std::string_view setting_name{column->getDataAt(0)};

        return Context::getGlobalContextInstance()->getServerSettings().get(setting_name);
    }
};

}

REGISTER_FUNCTION(GetServerSetting)
{
    FunctionDocumentation::Description description = R"(
Returns the currently set value, given a server setting name.

Requires the `SELECT` privilege on `system.server_settings`, just like reading that table.
Requires either no row policy on `system.server_settings` or one whose condition is the constant `1` (`true`), otherwise an `ACCESS_DENIED` error is returned.
    )";
    FunctionDocumentation::Syntax syntax = "getServerSetting(setting_name')";
    FunctionDocumentation::Arguments arguments = {
        {"setting_name", "The server setting name.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the server setting's current value.",{"Any"}};
    FunctionDocumentation::Examples examples = {
    {
        "Usage example",
        R"(
SELECT getServerSetting('allow_use_jemalloc_memory');
        )",
        R"(
┌─getServerSetting('allow_use_jemalloc_memory')─┐
│ true                                          │
└───────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {25, 6};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionGetServerSetting>(documentation, FunctionFactory::Case::Sensitive);
}

}
