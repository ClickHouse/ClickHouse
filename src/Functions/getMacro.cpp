#include <Access/Common/AccessFlags.h>
#include <Access/Common/AccessType.h>
#include <Functions/IFunction.h>
#include <Functions/FunctionAccessCheck.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <DataTypes/DataTypeString.h>
#include <Columns/ColumnString.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Access/ContextAccess.h>
#include <Common/Macros.h>
#include <Core/Field.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int ILLEGAL_COLUMN;
}

namespace
{

/** Get the value of macro from configuration file.
  * For example, it may be used as a sophisticated replacement for the function 'hostName' if servers have complicated hostnames
  *  but you still need to distinguish them by some convenient names.
  */
class FunctionGetMacro final : public IFunction
{
private:
    MultiVersion<Macros>::Version macros;
    bool is_distributed;
    FunctionAccessCheck access_check;
    bool can_read_all_macros;

public:
    static constexpr auto name = "getMacro";
    static FunctionPtr create(ContextPtr context)
    {
        return std::make_shared<FunctionGetMacro>(context);
    }

    explicit FunctionGetMacro(const ContextPtr & context)
        : macros(context->getMacros())
        , is_distributed(context->isDistributed())
        , access_check(context)
        , can_read_all_macros(context->getAccess()->isSelectGrantedWithoutPublicSystemTables("macros", {"macro", "substitution"}))
    {
    }

    [[nodiscard]] String getName() const override
    {
        return name;
    }

    /// The function is `SELECT substitution FROM system.macros WHERE macro = ...`, so it requires the
    /// grant that query needs, down to the columns it reads. It reads the macros directly and cannot apply
    /// row policies on `system.macros`, so it is rejected if one applies.
    void checkAccessOnBuild() const override
    {
        access_check.check(AccessType::SELECT, DatabaseCatalog::SYSTEM_DATABASE, "macros", Strings{"macro", "substitution"});
        access_check.checkNoRowPolicy(name, DatabaseCatalog::SYSTEM_DATABASE, "macros");
    }

    /// A name that is not a constant when the query is analyzed is not known to be public.
    void checkArgumentsAccessOnBuild(const ColumnsWithTypeAndName & arguments) const override
    {
        const IColumn * column = arguments.empty() ? nullptr : arguments[0].column.get();
        if (!column || !isColumnConst(*column) || column->isNullAt(0))
            checkCanRead({});
        else
            checkCanRead(column->getDataAt(0));
    }

    [[nodiscard]] bool isDeterministic() const override { return false; }
    [[nodiscard]] FunctionStability getStability(const ColumnsWithTypeAndName &) const override { return FunctionStability::DependsOnConfiguration; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    /// getMacro may return different values on different shards/replicas, so it's not constant for distributed query
    [[nodiscard]] bool isSuitableForConstantFolding() const override { return !is_distributed; }

    [[nodiscard]] bool isServerConstant() const override { return true; }

    [[nodiscard]] size_t getNumberOfArguments() const override
    {
        return 1;
    }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(String) -> String";
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        const IColumn * arg_column = arguments[0].column.get();
        const ColumnString * arg_string = checkAndGetColumnConstData<ColumnString>(arg_column);

        if (!arg_string)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "The argument of function {} must be constant String", getName());

        const std::string_view macro_name = arg_string->getDataAt(0);
        checkCanRead(macro_name);
        return result_type->createColumnConst(input_rows_count, macros->getValue(macro_name));
    }

private:
    /// Everyone can read `system.macros`, but it shows a user without the grant on it only the public macros.
    void checkCanRead(std::optional<std::string_view> macro_name) const
    {
        if (!can_read_all_macros && !(macro_name && macros->isPublic(*macro_name)))
            throw Exception(ErrorCodes::ACCESS_DENIED,
                "Not enough privileges. To read a macro that is not in the server setting `public_macros`, "
                "it's necessary to have the grant SELECT(macro, substitution) ON system.macros");
    }
};

}

REGISTER_FUNCTION(GetMacro)
{
    FunctionDocumentation::Description description = R"(
Returns the value of a macro from the server configuration file.
Macros are defined in the [`<macros>`](/reference/settings/server-settings/settings/other#macros) section of the configuration file and can be used to distinguish servers by convenient names even if they have complicated hostnames.
If the function is executed in the context of a distributed table, it generates a normal column with values relevant to each shard.

Every user can read the macros listed in the server setting [`public_macros`](/reference/settings/server-settings/settings/other#public_macros) (by default `replica`, `shard` and `cluster`). The other macros require the `SELECT` privilege on `system.macros`, which shows them only to the users who have it.
Requires either no row policy on `system.macros` or one whose condition is the constant `1` (`true`), otherwise an `ACCESS_DENIED` error is returned.
)";
    FunctionDocumentation::Syntax syntax = "getMacro(name)";
    FunctionDocumentation::Arguments arguments = {
        {"name", "The name of the macro to retrieve.", {"const String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the value of the specified macro.", {"String"}};
    FunctionDocumentation::Examples examples = {
        {
            "Basic usage",
            R"(
SELECT getMacro('test');
            )",
            R"(
┌─getMacro('test')─┐
│ Value            │
└──────────────────┘
            )"
        }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {20, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionGetMacro>(documentation);
}

}
