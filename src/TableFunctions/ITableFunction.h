#pragma once

#include <Parsers/IAST_fwd.h>
#include <Storages/IStorage_fwd.h>
#include <Storages/ColumnsDescription.h>
#include <Access/Common/AccessType.h>
#include <Common/FunctionDocumentation.h>
#include <Analyzer/IQueryTreeNode.h>

#include <memory>
#include <string>


namespace DB
{

class Context;

/** Interface for table functions.
  *
  * Table functions are not relevant to other functions.
  * The table function can be specified in the FROM section instead of the [db.]Table
  * The table function returns a temporary StoragePtr object that is used to execute the query.
  *
  * Example:
  * SELECT count() FROM remote('example01-01-1', merge, hits)
  * - go to `example01-01-1`, in `merge` database, `hits` table.
  *
  *
  * When creating table AS table_function(...) we probably don't know structure of the table
  * and have to request if from remote server, because structure is required to create a Storage.
  * To avoid failures on server startup, we write obtained structure to metadata file.
  * So, table function may have two different columns lists:
  *  - cached_columns written to metadata
  *  - the list returned from getActualTableStructure(...)
  * See StorageTableFunctionProxy.
  */

class ITableFunction : public std::enable_shared_from_this<ITableFunction>
{
public:
    static std::string getDatabaseName() { return "_table_function"; }

    /// Get the main function name.
    virtual std::string getName() const = 0;

    /// Returns true if we always know table structure when executing table function
    /// (e.g. structure is specified in table function arguments)
    virtual bool hasStaticStructure() const { return false; }
    /// Returns false if storage returned by table function supports type conversion (e.g. StorageDistributed)
    virtual bool needStructureConversion() const { return true; }

    /** Return array of table function arguments indexes for which query tree analysis must be skipped.
      * It is important for table functions that take subqueries, because otherwise analyzer will resolve them.
      */
    virtual std::vector<size_t> skipAnalysisForArguments(const QueryTreeNodePtr & /*query_node_table_function*/, ContextPtr /*context*/) const { return {}; }

    /// Evaluates the arguments, with the context of the query that names the function. `executeImpl` may get the
    /// global context instead, which has no user (`CREATE TABLE ... AS f(...)`, see `execute`).
    virtual void parseArguments(const ASTPtr & /*ast_function*/, ContextPtr /*context*/) {}

    /// Returns actual table structure probably requested from remote server, may fail
    virtual ColumnsDescription getActualTableStructure(ContextPtr /*context*/, bool is_insert_query) const = 0;

    /// Check if table function needs a structure hint from SELECT query in case of
    /// INSERT INTO FUNCTION ... SELECT ... and INSERT INTO ... SELECT ... FROM table_function(...)
    /// It's used for schema inference.
    virtual bool needStructureHint() const { return false; }

    /// Set a structure hint from SELECT query in case of
    /// INSERT INTO FUNCTION ... SELECT ... and INSERT INTO ... SELECT ... FROM table_function(...)
    /// This hint could be used not to repeat schema in function arguments.
    virtual void setStructureHint(const ColumnsDescription &) {}

    /// Used for table functions that can use structure hint during INSERT INTO ... SELECT ... FROM table_function(...)
    /// It returns possible virtual column names of corresponding storage. If select query contains
    /// one of these columns, the structure from insertion table won't be used as a structure hint,
    /// because we cannot determine which column from table correspond to this virtual column.
    virtual std::unordered_set<String> getVirtualsToCheckBeforeUsingStructureHint() const { return {}; }

    virtual bool supportsReadingSubsetOfColumns(const ContextPtr &) { return true; }

    virtual bool canBeUsedToCreateTable() const { return true; }

    /// Whether the function cannot appear anywhere in a persisted table definition, not even nested in an argument of
    /// another table function such as `remote`: the persisted definition is later resolved with no user or under the
    /// connection's credentials, and not with the access rights of the user who reads the table.
    virtual bool dependsOnCurrentUserGrants() const { return false; }

    // INSERT INTO TABLE FUNCTION ... PARTITION BY
    // Set partition by expression so `ITableFunctionObjectStorage` can construct a proper representation
    virtual void setPartitionBy(const ASTPtr &) {}

    /// Create storage according to the query.
    StoragePtr
    execute(const ASTPtr & ast_function, ContextPtr context, const std::string & table_name, ColumnsDescription cached_columns_ = {}, bool use_global_context = false, bool is_insert_query = false) const;

    /// Returns actual table structure after enforcing the same access checks as `execute`: source, engine,
    /// and `CREATE TEMPORARY TABLE` (for table functions not allowed in readonly mode).
    /// Use this instead of `getActualTableStructure` from outside `execute`.
    ColumnsDescription getActualTableStructureWithAccess(ContextPtr context, bool is_insert_query) const;

    /// Check that the user has the required source access (e.g. READ ON MYSQL, WRITE ON S3).
    void checkSourceAccess(ContextPtr context, bool is_insert_query) const;

    /// Whether `checkSourceAccess` passes, without throwing.
    bool isSourceAccessGranted(ContextPtr context, bool is_insert_query) const;

    /// Check the `TABLE ENGINE` grant, for engines that opt in via `requiresTableEngineGrant`.
    void checkEngineAccess(ContextPtr context) const;

    /// Check the `CREATE TEMPORARY TABLE` grant, required to use a table function unless it is allowed
    /// in readonly mode and the query is not an insert.
    void checkCreateTemporaryTableAccess(ContextPtr context, bool is_insert_query) const;

    /// Whether this is a `*Cluster` table function (e.g. `s3Cluster`, `urlCluster`). Overridden by `ITableFunctionCluster`.
    virtual bool isClusterFunction() const { return false; }

    virtual ~ITableFunction() = default;

protected:
    virtual std::optional<AccessTypeObjects::Source> getSourceAccessObject() const;

    /// Appends to `result` the indexes of the named arguments, whose keys name parameters of the table function
    /// (e.g. the overrides of a named collection) and so must not resolve to a column or alias: the trailing run of
    /// `key = value` arguments, and the `wrapper_names` arguments, such as `headers(...)`, at any position. A
    /// wrapper is removed by the storage parser, so it does not end the run. An `identifier = value` followed by
    /// a positional argument is an ordinary comparison and is still analyzed.
    static void appendNamedArgumentIndexes(
        const QueryTreeNodePtr & query_node_table_function, std::vector<size_t> & result, const Strings & wrapper_names = {});

private:
    virtual StoragePtr executeImpl(
        const ASTPtr & ast_function, ContextPtr context, const std::string & table_name, ColumnsDescription cached_columns, bool is_insert_query) const = 0;

    /// The name which is used in ENGINE section of the CREATE query.
    /// This name is registered in the storage factory and used
    /// to check privileges.
    virtual const char * getStorageEngineName() const = 0;
    /// Opt in only for engines exposing a server-side capability with no other access gate
    /// (`Executable` runs a user-provided script). Wrapper engines such as `Merge` or `Loop` are
    /// gated by their delegated data access, source engines by `checkSourceAccess`.
    virtual bool requiresTableEngineGrant() const { return false; }

    /// The database storage name is used to check privileges.
    /// For example for s3Cluster the database storage name is S3Cluster, and we need to check
    /// privileges as if it was S3.
    virtual const char * getNonClusteredStorageEngineName() const;

protected:
    /// The URI of function for permission checking. Can be empty string if not applicable.
    /// For example for url('https://foo.bar') URI would be 'https://foo.bar'.
    virtual const String & getFunctionURI() const
    {
        static const String empty;
        return empty;
    }

    String getFunctionURINormalized() const;
};

/// Properties of table function that are independent of argument types and parameters.
struct TableFunctionProperties
{
    /** It is determined by the possibility of modifying any data or making requests to arbitrary hostnames.
      *
      * If users can make a request to an arbitrary hostname, they can get the info from the internal network
      * or manipulate internal APIs (say - put some data into Memcached, which is available only in the corporate network).
      * This is named "SSRF attack".
      * Or a user can use an open ClickHouse server to amplify DoS attacks.
      *
      * In those cases, the table function should not be allowed in readonly mode.
      */
    bool allow_readonly = false;
};


using TableFunctionPtr = std::shared_ptr<ITableFunction>;


}
