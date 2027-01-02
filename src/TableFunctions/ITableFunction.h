#pragma once

#include <Parsers/IAST_fwd.h>
#include <Storages/IStorage_fwd.h>
#include <Storages/ColumnsDescription.h>
#include <Access/Common/AccessType.h>
#include <Common/FunctionDocumentation.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Names.h>
#include <Analyzer/IQueryTreeNode.h>
#include <Databases/LoadingStrictnessLevel.h>

#include <memory>
#include <string>


namespace DB
{

class AccessFlags;
class ASTFunction;
class ASTStorage;
class Context;
struct StorageID;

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
    /// Returns true if the storage created by this table function can store its own unreplicated data on disk.
    /// Used to classify `CREATE TABLE ... AS table_function(...)` without executing the table function,
    /// see `IStorage::hasUnreplicatedTableDataOnDisk`.
    virtual bool hasUnreplicatedTableDataOnDisk() const { return false; }

    /** Return array of table function arguments indexes for which query tree analysis must be skipped.
      * It is important for table functions that take subqueries, because otherwise analyzer will resolve them.
      */
    virtual VectorWithMemoryTracking<size_t> skipAnalysisForArguments(const QueryTreeNodePtr & /*query_node_table_function*/, ContextPtr /*context*/) const { return {}; }

    /** Return true if `function_name` is a special wrapper argument of this table function (for example, `body` of `url`).
      * Its index must be returned by `skipAnalysisForArguments`, because the wrapper itself is not a regular function,
      * but its first argument is still resolved in the enclosing scope, so that it can use `WITH` aliases and CTEs
      * of the enclosing query. The first argument must resolve to a constant or to a non-correlated subquery.
      */
    virtual bool isWrapperWithResolvedFirstArgument(const String & /*function_name*/) const { return false; }

    /** Called by the analyzer before `parseArguments` when the resolved first argument of a wrapper reported by
      * `isWrapperWithResolvedFirstArgument` is a subquery. The AST passed to `parseArguments` is printed from the
      * resolved query tree, and it does not keep everything the resolution did: positional arguments are already
      * replaced by the expressions they refer to, and inlined `SQL SECURITY DEFINER` views lose the definer's context.
      * So a table function that executes the subquery later has to keep and plan this resolved query tree instead.
      */
    virtual void setResolvedSubqueryOfWrapper(const String & /*function_name*/, const QueryTreeNodePtr & /*subquery*/) {}

    /// Evaluates the arguments, with the context of the query that names the function. `executeImpl` may get the
    /// global context instead, which has no user (`CREATE TABLE ... AS f(...)`, see `execute`).
    virtual void parseArguments(const ASTPtr & /*ast_function*/, ContextPtr /*context*/) {}

    /// Set before `parseArguments` when the arguments come from a table definition the server stored
    /// itself (`CREATE TABLE ... AS f(...)` loaded back from metadata), see `isReplayedTableDefinition`.
    /// Such a definition has to load even if a newer version validates the arguments more strictly.
    void setReplayedDefinition(bool value) { arguments_from_stored_definition = value; }

    /// Set before `execute`, see `isReplayedNewTableDefinition`.
    void setReplaysNewDefinition(bool value) { replays_new_definition = value; }

    /// Set when the call builds a table (`CREATE TABLE ... AS f(...)`, also loaded back): its query argument is a stored definition.
    void setCreatesTable(bool value) { creates_table = value; }

    /// Replaces the constant expressions among the arguments in `ast_function` with their values. Called once for a new
    /// `CREATE TABLE ... AS f(...)`, with the context of the user, before the grants are checked and before the definition
    /// is stored or sent to other hosts.
    ///
    /// The table of such a definition is built with full access and with nobody's grants to check: by `execute` with the
    /// global context, on the hosts of `ON CLUSTER`, on the replicas of a `Replicated` database, and each time a server
    /// loads the table. An expression that is still in the definition is evaluated there, and it can give another value
    /// than the one the access was checked for, e.g. a URL of another scheme, which is another table engine. So a function
    /// whose access check depends on the value of an argument has to override this method. To replace the arguments with
    /// their values in `parseArguments` is not enough: the access is checked on a copy of the definition, and the hosts
    /// of `ON CLUSTER` get the definition as it was written.
    virtual void evaluateArgumentsOfTableDefinition(ASTFunction & /* ast_function */, const ContextPtr & /* context */) const {}

    /** The identity of the source this call reads, if a parallel-replicas read can be coordinated over it.
      * Each replica resolves the call itself, so the call must denote the same logical source on every
      * replica, and evaluating it must have no effect beyond looking that source up. The identity names the
      * read to the coordinator, so every replica must compute the same one: it must not depend on anything
      * local to a server, such as the UUID of a hidden inner table, nor on the alias the call was written
      * with, and calls that read different sources must get different ones. `timeSeriesSamples(db, ts)`
      * reads the samples table of `db.ts`, and is identified as `timeSeriesSamples(db.ts)`.
      *
      * No value, the default, means the call cannot be the coordinated read: one that produces a storage of
      * its own (`s3`, `numbers`, `view`, `merge`) is not the same table on any two replicas, even when that
      * storage is a `MergeTree`. A value does not make the read eligible by itself - the storage it resolves
      * to is checked as for a table. The identity is used only when the replicas are sent the query: a plan
      * fragment names the storage the call resolved to on the initiator, and the read is coordinated under
      * that storage's name.
      */
    virtual std::optional<String> getParallelReplicasReadID() const { return std::nullopt; }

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
    virtual NameSet getVirtualsToCheckBeforeUsingStructureHint() const { return {}; }

    virtual bool supportsReadingSubsetOfColumns(const ContextPtr &) { return true; }

    virtual bool canBeUsedToCreateTable() const { return true; }

    /// Like `canBeUsedToCreateTable`, for a table function that may be used to create a table only under some settings of
    /// the query. Throws if it may not. Called with the arguments parsed, see `setReplayedDefinition`.
    virtual void checkCanBeUsedToCreateTable(const ContextPtr & /* context */) const {}

    /// Whether the storage this table function returns is chosen by the current user's grants
    /// (e.g. `viewIfPermitted`). Such a function cannot appear anywhere in a persisted table
    /// definition, not even nested in an argument of another table function such as `remote`:
    /// the persisted definition is later resolved with no user or under the connection's
    /// credentials, so the branch that must depend on the reader's grants cannot be decided.
    virtual bool dependsOnCurrentUserGrants() const { return false; }

    /// Whether two reads of the returned storage within one query may produce different rows
    /// (e.g. `generateRandom`). Counterpart of `IFunction::isDeterministicInScopeOfQuery`.
    virtual bool isDeterministicInScopeOfQuery() const { return true; }

    /// Whether this is a `*Cluster` table function (e.g. `s3Cluster`, `urlCluster`). Overridden by `ITableFunctionCluster`.
    [[nodiscard]] virtual bool isClusterFunction() const { return false; }

    /// The name of the named collection the table function arguments were resolved from, or an empty
    /// string. When a permanent table is created from the table function (`CREATE TABLE ... AS f(...)`),
    /// the table is registered as a dependency of the collection so that `DROP NAMED COLLECTION` is
    /// blocked while the table exists, matching the behavior of table engines that resolve named
    /// collections (see `tryGetNamedCollectionWithOverrides`). Transient uses of the table function in a
    /// query do not register anything.
    virtual String getUsedNamedCollectionName() const { return {}; }

    /// The `ASTStorage` (`ENGINE = E(...)`) that creates the same table as `CREATE TABLE ... AS` this call, built from
    /// the values `parseArguments` resolved; nullptr if there is none.
    /// `columns_inferred_from_this_call`: the query has no column list, so the table's columns are the structure of this call.
    virtual ASTPtr getTableEngineDefinition(bool /*columns_inferred_from_this_call*/) const { return nullptr; }

    /// Whether the engine of `getTableEngineDefinition` has to read the columns itself: with a column list it may create
    /// the table in the storage (`Iceberg`, `DeltaLake`).
    virtual bool tableEngineReadsColumnsFromSource() const { return false; }

    /// The function sets the expression of `INSERT INTO FUNCTION ... PARTITION BY`.
    /// Only the interpreter of `INSERT INTO FUNCTION` calls it.
    void setPartitionBy(const ASTPtr & partition_by_) { partition_by = partition_by_; }

    /// For `CREATE TABLE ... AS f(...)`: how the table definition is loaded. Set before `parseArguments`.
    virtual void setLoadingStrictnessLevel(LoadingStrictnessLevel) {}

    /// Create storage according to the query.
    /// `check_create_temporary_table` is passed as false by database engines that resolve their
    /// tables through a table function (e.g. the `URL` database): the table is referenced in the
    /// query by an identifier and governed by the grants on the database, so the
    /// `CREATE TEMPORARY TABLE` privilege required for a table function call written in a query
    /// does not apply.
    /// `check_source_access` is passed as false by callers that cannot know the direction of the
    /// access yet (the `URL` database resolves a table before knowing whether it is the source or
    /// the target of the query) and therefore run their own source access checks around the call.
    StoragePtr
    execute(const ASTPtr & ast_function, ContextPtr context, const std::string & table_name, ColumnsDescription cached_columns_ = {}, bool use_global_context = false, bool is_insert_query = false, bool check_create_temporary_table = true, bool check_source_access = true) const;

    /// Returns actual table structure after enforcing the same access checks as `execute`: source, engine,
    /// source object, and `CREATE TEMPORARY TABLE` (for table functions not allowed in readonly mode).
    /// Use this instead of `getActualTableStructure` from outside `execute`.
    ColumnsDescription getActualTableStructureWithAccess(ContextPtr context, bool is_insert_query) const;

    /// The source whose READ/WRITE grants the function needs (e.g. S3, FILE), if any.
    virtual std::optional<AccessTypeObjects::Source> getSourceAccessObject() const;

    /// Check that the user has the required source access (e.g. READ ON MYSQL, WRITE ON S3).
    void checkSourceAccess(ContextPtr context, bool is_insert_query) const;

    /// Whether `checkSourceAccess` passes, without throwing.
    bool isSourceAccessGranted(ContextPtr context, bool is_insert_query) const;

    /// Check the access needed to read the metadata of the objects this function derives from, as
    /// opposed to its source kind, which `checkSourceAccess` covers. Called from both base-class
    /// seams: resolving a structure is a `DESCRIBE` and needs `SHOW COLUMNS`, naming needs `SHOW TABLES`.
    virtual void checkSourceObjectAccess(const ContextPtr & /*context*/, bool /*for_structure*/) const {}

    /// Check the `CREATE TEMPORARY TABLE` grant, required to use a table function unless it is allowed
    /// in readonly mode and the query is not an insert.
    void checkCreateTemporaryTableAccess(ContextPtr context, bool is_insert_query) const;

    /// The URI of the function for permission checking. Can be an empty string if not applicable.
    /// For example, for url('https://foo.bar') the URI would be 'https://foo.bar'.
    virtual String getFunctionURI() const { return {}; }

    /// Check the `TABLE ENGINE` grant, for engines that opt in via `requiresTableEngineGrant`.
    void checkEngineAccess(ContextPtr context) const;

    /// The function returns the name of the table engine that this function uses, as the `TABLE ENGINE` grant names it:
    /// a cluster function is checked as its non-clustered engine. It is empty when the function has no engine.
    [[nodiscard]] String getEngineNameForAccessCheck() const;

    /// `uri` normalized by Poco; an unparsable URI becomes empty.
    static String normalizeURIForAccessCheck(const String & uri);

    /// The subject of an `AZURE` filter: `container_url`, from which the caller removed the query, and the blob path.
    /// Empty when it may not be the accessed location, e.g. when `container_url` still has a query.
    static String getAzureURIForAccessCheck(const String & container_url, const String & blob_path);

    /// Checks the source grant for `uri`; a location that no filter would see as accessed needs the whole-source grant.
    static void checkSourceAccessForURI(
        const ContextPtr & context, const AccessFlags & flags, AccessTypeObjects::Source source, const String & uri);

    virtual ~ITableFunction() = default;

protected:
    /// `cached_columns` come from the metadata of a table created `AS` this function, so `executeImpl` receives
    /// them only for such a table definition, including its replay, and never for a call in a query.
    static bool isTableDefinition(const ColumnsDescription & cached_columns) { return !cached_columns.empty(); }

    /// Whether a stored definition is built now, when it is loaded, and nothing retries a failure.
    /// Else `StorageTableFunctionProxy` builds it on first use, or the DDL queue retries it. Must match the branches of `execute`.
    bool mayKeepFormatUnresolved(const ColumnsDescription & cached_columns, const ColumnsDescription & columns) const;

    /// The context for the arguments in `parseArguments`: for a call that builds a table, a copy of `context` (same user) with the
    /// server settings, marked as a stored definition, so that creating, attaching and loading the table compute the same values.
    ContextPtr getContextToEvaluateArguments(const ContextPtr & context) const;

    /// Appends to `result` the indexes of the named arguments, whose keys name parameters of the table function
    /// (e.g. the overrides of a named collection) and so must not resolve to a column or alias: the trailing run of
    /// `key = value` arguments, and the `wrapper_names` arguments, such as `headers(...)`, at any position. A
    /// wrapper is removed by the storage parser, so it does not end the run. An `identifier = value` followed by
    /// a positional argument is an ordinary comparison and is still analyzed.
    static void appendNamedArgumentIndexes(
        const QueryTreeNodePtr & query_node_table_function, VectorWithMemoryTracking<size_t> & result, const Strings & wrapper_names = {});

    /// `ENGINE = engine_name(arguments)` for `getTableEngineDefinition`.
    static boost::intrusive_ptr<ASTStorage> makeTableEngineDefinition(const String & engine_name, ASTs arguments);

    /// The same, with copies of `arguments` and with `settings_query`, the `SETTINGS` argument of a call (may be null), as the `SETTINGS` of the table.
    static boost::intrusive_ptr<ASTStorage> makeTableEngineDefinition(const String & engine_name, const ASTs & arguments, const ASTPtr & settings_query);

    /// Removes the `name = value` argument, e.g. the `structure` that a table engine does not take.
    static void removeNamedArgument(ASTs & arguments, std::string_view name);

    /// Whether `arguments` name a collection and override one of its keys with an expression. A table engine stores the value
    /// of such an override (see `tryGetNamedCollectionWithOverrides`), `CREATE TABLE ... AS f(...)` the expression.
    static bool overridesNamedCollectionWithExpression(const ASTs & arguments);

    /// Whether every argument is written as a value: a literal, a name (an identifier), or `key = value` of these. The argument
    /// `query_argument` may also be `query('...')`. A table engine may store the value of any other expression, such as
    /// `getMacro('x')`, in its definition; `CREATE TABLE ... AS f(...)` stores the expression.
    static bool areWrittenAsValues(const ASTs & arguments, std::optional<size_t> query_argument = {});

    /// Set only for `INSERT INTO FUNCTION ... PARTITION BY`. Each partition's destination then comes from the data,
    /// so it needs its own write access check.
    ASTPtr partition_by;

    /// Check `access_type` on the name the function was given, before that name is resolved.
    void checkSourceTableAccess(const ContextPtr & context, const StorageID & table_id, AccessType access_type) const;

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
    /// Replaces each of `arguments` that is a constant expression with its value. A literal and an identifier stay as
    /// written. The function may take `key = value` arguments, either among the others or in a list such as
    /// `headers(...)`, the names of the lists being in `list_names`: a key and a value are evaluated on their own.
    /// `SETTINGS` and whatever else is in a list stay as written.
    static void evaluateConstantArgumentsWithNames(ASTs & arguments, const ContextPtr & context, const Strings & list_names);

    bool arguments_from_stored_definition = false;
    bool replays_new_definition = false;
    bool creates_table = false;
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
    /// The position among the arguments of the name of a named collection, if the function takes one as an identifier.
    /// The hosts of a replay may use the collection named this way, see `getNamedCollectionsOfQuery`.
    std::optional<size_t> named_collection_argument = std::nullopt;
    /// Whether the argument at `position` is a query run on every read, like the input queries of `executable`.
    bool (*is_expression_argument_fn)(const ASTs & arguments, size_t position) = nullptr;
};


using TableFunctionPtr = std::shared_ptr<ITableFunction>;


}
