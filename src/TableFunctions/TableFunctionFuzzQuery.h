#pragma once

#include <optional>

#include <TableFunctions/ITableFunction.h>
#include <DataTypes/DataTypeString.h>
#include <Storages/StorageFuzzQuery.h>


namespace DB
{

class TableFunctionFuzzQuery : public ITableFunction
{
public:
    static constexpr auto name = "fuzzQuery";
    std::string getName() const override { return name; }
    bool isDeterministicInScopeOfQuery() const override { return false; }

    void parseArguments(const ASTPtr & ast_function, ContextPtr context) override;

    ColumnsDescription getActualTableStructure(ContextPtr /* context */, bool /* is_insert_query */) const override
    {
        return ColumnsDescription{{"query", make_intrusive<DataTypeString>()}};
    }

    ASTPtr getTableEngineDefinition(bool columns_inferred_from_this_call) const override;

private:
    StoragePtr executeImpl(
        const ASTPtr & ast_function,
        ContextPtr context,
        const std::string & table_name,
        ColumnsDescription cached_columns,
        bool is_insert_query) const override;

    const char * getStorageEngineName() const override { return "FuzzQuery"; }

    String source;
    std::optional<UInt64> random_seed;
    StorageFuzzQuery::Configuration configuration;
    ASTs definition_arguments; /// The arguments as written.
};

}
