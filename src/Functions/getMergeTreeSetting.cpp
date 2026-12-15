#include <Access/Common/AccessFlags.h>
#include <Access/Common/AccessType.h>
#include <Functions/IFunction.h>
#include <Functions/FunctionAccessCheck.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <DataTypes/FieldToDataType.h>
#include <Interpreters/convertFieldToType.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Core/Field.h>
#include <Storages/MergeTree/MergeTreeSettings.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int ILLEGAL_COLUMN;
}

namespace
{

/// Keeps a copy of the settings instead of the context, so that the function can be executed after the context is destroyed.
class FunctionGetMergeTreeSetting final : public IFunction
{
public:
    static constexpr auto name = "getMergeTreeSetting";

    static FunctionPtr create(ContextPtr context_)
    {
        return std::make_shared<FunctionGetMergeTreeSetting>(context_);
    }
    explicit FunctionGetMergeTreeSetting(ContextPtr context_) : access_check(context_), merge_tree_settings(context_->getMergeTreeSettings()) {}

    [[nodiscard]] String getName() const override { return name; }

    /// The function is `SELECT value FROM system.merge_tree_settings WHERE name = ...`, so it requires the
    /// grant that query needs, down to the columns it reads. It reads the settings directly and cannot apply
    /// row policies on `system.merge_tree_settings`, so it is rejected if one applies.
    void checkAccessOnBuild() const override
    {
        access_check.check(AccessType::SELECT, DatabaseCatalog::SYSTEM_DATABASE, "merge_tree_settings", Strings{"name", "value"});
        access_check.checkNoRowPolicy(name, DatabaseCatalog::SYSTEM_DATABASE, "merge_tree_settings");
    }

    [[nodiscard]] bool isDeterministic() const override { return false; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 1 ; }

    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {0}; }

    /// Documentation-only — the result type is the dynamic type of the
    /// MergeTree setting value resolved at query time from its const-string name.
    [[nodiscard]] String getSignatureString() const override
    {
        return "(const String) -> Any";
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        auto value = getValue(arguments);
        return applyVisitor(FieldToDataType{}, value);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        auto value = getValue(arguments);
        return result_type->createColumnConst(input_rows_count, convertFieldToType(value, *result_type));
    }

private:
    FunctionAccessCheck access_check;
    const MergeTreeSettings merge_tree_settings;

    [[nodiscard]] Field getValue(const ColumnsWithTypeAndName & arguments) const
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

        return merge_tree_settings.get(setting_name);
    }
};

}

REGISTER_FUNCTION(GetMergeTreeSetting)
{
    FunctionDocumentation::Description description = R"(
Returns the current value of a MergeTree setting.

Requires the `SELECT` privilege on `system.merge_tree_settings`, just like reading that table.
Requires either no row policy on `system.merge_tree_settings` or one whose condition is the constant `1` (`true`), otherwise an `ACCESS_DENIED` error is returned.
)";
    FunctionDocumentation::Syntax syntax = "getMergeTreeSetting(setting_name)";
    FunctionDocumentation::Arguments arguments = {
        {"setting_name", "The setting name.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the merge tree setting's current value.", {}};
    FunctionDocumentation::Examples examples = {
    {
        "Usage example",
        R"(
SELECT getMergeTreeSetting('index_granularity');
        )",
        R"(
┌─getMergeTreeSetting('index_granularity')─┐
│                                     8192 │
└──────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {25, 6};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionGetMergeTreeSetting>(documentation);
}

}
