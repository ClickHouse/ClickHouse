#pragma once

#include <Core/Types.h>
#include <Common/NamePrompter.h>
#include <Parsers/ASTCreateSQLFunctionQuery.h>
#include <Interpreters/Context_fwd.h>


namespace DB
{
class ASTFunction;
class BackupEntriesCollector;
class RestorerFromBackup;
class IUserDefinedSQLObjectsStorage;
class WasmModuleManager;

/// Factory for SQLUserDefinedFunctions
class UserDefinedSQLFunctionFactory : public IHints<>, private WithContext
{
public:
    static UserDefinedSQLFunctionFactory & instance();

    /// Register function for function_name in factory for specified create_function_query.
    bool registerFunction(const ContextMutablePtr & current_context, const String & function_name, ASTPtr create_function_query, bool throw_if_exists, bool replace_if_exists);

    /// `registerFunction` for a new definition from `CREATE FUNCTION`: also checks the rules that a restored definition may predate.
    bool createFunction(const ContextMutablePtr & current_context, const String & function_name, ASTPtr create_function_query, bool throw_if_exists, bool replace_if_exists);

    /// Unregister function for function_name.
    bool unregisterFunction(const ContextMutablePtr & current_context, const String & function_name, bool throw_if_not_exists);

    /// Get function create query for function_name. If no function registered with function_name throws exception.
    [[nodiscard]] ASTPtr get(const String & function_name) const;

    /// Get function create query for function_name. If no function registered with function_name return nullptr.
    [[nodiscard]] ASTPtr tryGet(const String & function_name) const;

    /// Check if function with function_name registered.
    [[nodiscard]] bool has(const String & function_name) const;

    /// Whether a SQL function has this name, or can be created with it.
    [[nodiscard]] bool canHaveName(const String & function_name, const ContextPtr & query_context) const;

    /// Get all user defined functions registered names.
    [[nodiscard]] VectorWithMemoryTracking<String> getAllRegisteredNames() const override;

    /// Check whether any UDFs have been registered
    [[nodiscard]] bool empty() const;

    /// Makes backup entries for all user-defined SQL functions.
    void backup(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup) const;

    /// Restores user-defined SQL functions from the backup.
    void restore(RestorerFromBackup & restorer, const String & data_path_in_backup);

    void loadFunctions(IUserDefinedSQLObjectsStorage & function_storage, WasmModuleManager & wasm_module_manager);

    /// On startup, for each persisted driver-based function, re-run the driver if its dynamic
    /// configuration file is missing. Should be called after the regular `loadFunctions` call.
    void reloadDriverBasedFunctions(const ContextMutablePtr & context, IUserDefinedSQLObjectsStorage & function_storage);

private:
    UserDefinedSQLFunctionFactory();
};

ASTPtr normalizeCreateFunctionQuery(const IAST & create_function_query, const ContextPtr & context);

/// Throws if the text of the definition cannot be parsed (see `Context::canQueryASTBeUnparsable`). A function stored with such a text
/// is not loaded after a restart.
void checkFunctionDefinitionIsParsable(const IAST & create_function_query, const ContextPtr & context);

/// A node written with operator syntax is never a call of a SQL user-defined function, even if one has its name.
bool canBeUserDefinedSQLFunctionCall(const ASTFunction & function);

}
