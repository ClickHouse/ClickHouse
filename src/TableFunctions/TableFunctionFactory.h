#pragma once

#include <Core/Names.h>
#include <Interpreters/SecretArgumentsSpec.h>
#include <TableFunctions/ITableFunction.h>
#include <Common/IFactoryWithAliases.h>
#include <Common/NamePrompter.h>

#include <functional>
#include <memory>
#include <string>
#include <unordered_map>
#include <boost/noncopyable.hpp>


namespace DB
{

class Context;

using TableFunctionCreator = std::function<TableFunctionPtr()>;

struct TableFunctionFactoryData
{
    TableFunctionCreator creator;
    FunctionDocumentation documentation;
    SecretArgumentsSpec secret_arguments;
    TableFunctionProperties properties;

    TableFunctionFactoryData() = default;
    TableFunctionFactoryData(const TableFunctionFactoryData &) = default;
    TableFunctionFactoryData & operator = (const TableFunctionFactoryData &) = default;

    template <typename Creator>
        requires (!std::is_same_v<Creator, TableFunctionFactoryData>)
    TableFunctionFactoryData(Creator creator_, FunctionDocumentation documentation_, SecretArgumentsSpec secret_arguments_, TableFunctionProperties properties_ = {}) /// NOLINT
        : creator(std::forward<Creator>(creator_))
        , documentation(std::move(documentation_))
        , secret_arguments(std::move(secret_arguments_))
        , properties(std::move(properties_))
    {
    }
};


/** Lets you get a table function by its name.
  */
class TableFunctionFactory final: private boost::noncopyable, public IFactoryWithAliases<TableFunctionFactoryData>
{
public:
    static TableFunctionFactory & instance();

    /// Register a function by its name.
    /// No locking, you must register all functions before usage of get.
    void registerFunction(const std::string & name, Value value, Case case_sensitiveness = Case::Sensitive);

    template <typename Function>
    void registerFunction(
        FunctionDocumentation documentation,
        SecretArgumentsSpec secret_arguments,
        TableFunctionProperties properties = {},
        Case case_sensitiveness = Case::Sensitive)
    {
        auto creator = []() -> TableFunctionPtr { return std::make_shared<Function>(); };
        registerFunction(Function::name,
                         TableFunctionFactoryData(std::move(creator), std::move(documentation), std::move(secret_arguments), {std::move(properties)}),
                         case_sensitiveness);
    }

    /// Throws an exception if not found.
    /// `is_replayed_definition` is passed on to `ITableFunction::setReplayedDefinition`.
    /// `creates_table` is passed on to `ITableFunction::setCreatesTable`.
    /// `mode` is that of the `CREATE TABLE ... AS f(...)` definition, if any.
    /// `ast_function` stays as it is: the table function gets a copy with a list of arguments of its own.
    [[nodiscard]] TableFunctionPtr get(
        const ASTPtr & ast_function,
        ContextPtr context,
        bool is_replayed_definition = false,
        bool creates_table = false,
        LoadingStrictnessLevel mode = LoadingStrictnessLevel::CREATE) const;

    /// The same, and the table function may evaluate the arguments in `ast_function` itself, see
    /// `ITableFunction::parseArguments`. It is for the caller that stores the function afterwards,
    /// such as `CREATE TABLE ... AS f(...)`.
    [[nodiscard]] TableFunctionPtr get(
        IAST & ast_function,
        ContextPtr context,
        bool is_replayed_definition = false,
        bool creates_table = false,
        LoadingStrictnessLevel mode = LoadingStrictnessLevel::CREATE) const;

    /// Returns nullptr if not found.
    [[nodiscard]] TableFunctionPtr tryGet(const std::string & name, ContextPtr context) const;

    [[nodiscard]] std::optional<FunctionDocumentation> tryGetDocumentation(const String & name) const;
    [[nodiscard]] std::optional<TableFunctionProperties> tryGetProperties(const String & name) const;
    [[nodiscard]] const SecretArgumentsSpec * tryGetSecretArgumentsSpec(const String & name) const;
    [[nodiscard]] bool hasArgumentSecretsIgnoringCase(const String & name) const;

    [[nodiscard]] bool isTableFunctionName(const std::string & name) const;

    using TableFunctions = std::unordered_map<std::string, Value>; // STYLE_CHECK_ALLOW_STD_CONTAINERS
    [[nodiscard]] const TableFunctions & getAllTableFunctions() const { return table_functions; }

private:

    [[nodiscard]] const TableFunctions & getMap() const override { return table_functions; }

    [[nodiscard]] const TableFunctions & getCaseInsensitiveMap() const override { return case_insensitive_table_functions; }

    [[nodiscard]] String getFactoryName() const override { return "TableFunctionFactory"; }

    [[nodiscard]] std::optional<FunctionDocumentation> tryGetDocumentationImpl(const String & name) const;
    [[nodiscard]] std::optional<TableFunctionProperties> tryGetPropertiesImpl(const String & name) const;

    /// The table function for `ast_function`, with its arguments not parsed yet.
    [[nodiscard]] TableFunctionPtr getWithoutArguments(
        const IAST & ast_function, ContextPtr context, bool is_replayed_definition, bool creates_table, LoadingStrictnessLevel mode) const;

    TableFunctions table_functions;
    TableFunctions case_insensitive_table_functions;
    NameSet lowercase_names_with_argument_secrets;
};

}
