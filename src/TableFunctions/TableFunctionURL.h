#pragma once

#include <TableFunctions/ITableFunctionFileLike.h>
#include <Storages/StorageURL.h>
#include <IO/ReadWriteBufferFromHTTP.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>


namespace DB
{

class Context;

/* url(source, [format, structure, compression]) - creates a temporary storage from url.
 */
class TableFunctionURL : public ITableFunctionFileLike
{
public:
    static constexpr auto name = "url";
    static constexpr auto signature = " - uri\n"
                                      " - uri, format\n"
                                      " - uri, format, structure\n"
                                      " - uri, format, structure, compression_method\n"
                                      "All signatures supports optional headers (specified as `headers('name'='value', 'name2'='value2')`)";

    String getName() const override
    {
        return name;
    }

    String getSignature() const override
    {
        return signature;
    }

    ColumnsDescription getActualTableStructure(ContextPtr context, bool is_insert_query) const override;

    /// When the URL scheme dispatches to another engine (file://, s3://, ...), these are forwarded
    /// to the delegate table function so that schema hints and capabilities are reported correctly.
    bool needStructureHint() const override;
    void setStructureHint(const ColumnsDescription & structure_hint_) override;
    bool supportsReadingSubsetOfColumns(const ContextPtr & context) override;
    NameSet getVirtualsToCheckBeforeUsingStructureHint() const override;
    bool hasStaticStructure() const override;
    bool hasUnreplicatedTableDataOnDisk() const override;
    ASTPtr getTableEngineDefinition(bool columns_inferred_from_this_call) const override;

    static void updateStructureAndFormatArgumentsIfNeeded(
        ASTs & args,
        const String & structure_,
        const String & format_,
        const ContextPtr & context,
        bool with_structure,
        bool is_replayed_definition = false,
        bool replace_not_overridable = false)
    {
        if (auto collection = tryGetNamedCollectionWithOverrides(args, context, urlSecretArguments(0), true, nullptr, nullptr, nullptr, is_replayed_definition))
        {
            /// In case of named collection, just add key-value pairs "format='...', structure='...'"
            /// at the end of arguments to override existed format and structure with "auto" values.
            /// A `NOT OVERRIDABLE` "auto" is replaced only if `replace_not_overridable`: only a replayed definition accepts it.
            auto can_replace = [&](const String & key)
            {
                return collection->getOrDefault<String>(key, "auto") == "auto"
                    && (replace_not_overridable || collection->isOverridable(key, /* default_value= */ true));
            };
            if (can_replace("format"))
            {
                ASTs format_equal_func_args = {make_intrusive<ASTIdentifier>("format"), make_intrusive<ASTLiteral>(format_)};
                auto format_equal_func = makeASTOperator("equals", std::move(format_equal_func_args));
                args.push_back(format_equal_func);
            }
            if (with_structure && can_replace("structure"))
            {
                ASTs structure_equal_func_args = {make_intrusive<ASTIdentifier>("structure"), make_intrusive<ASTLiteral>(structure_)};
                auto structure_equal_func = makeASTOperator("equals", std::move(structure_equal_func_args));
                args.push_back(structure_equal_func);
            }
        }
        else
        {
            /// If arguments contain `headers(...)` or `body(...)`, set them aside and reattach after structure/format injection.
            HTTPHeaderEntries tmp_headers;
            StorageURL::Body tmp_body;
            size_t count = StorageURL::evalArgsAndCollectHeadersAndBody(args, tmp_headers, tmp_body, context);
            const size_t extra = args.size() - count;
            chassert(extra <= 2);
            ASTs extras;
            extras.reserve(extra);
            for (size_t i = 0; i < extra; ++i)
            {
                extras.push_back(std::move(args.back()));
                args.pop_back();
            }

            ITableFunctionFileLike::updateStructureAndFormatArgumentsIfNeeded(args, structure_, format_, context, with_structure);

            for (auto it = extras.rbegin(); it != extras.rend(); ++it)
                args.push_back(std::move(*it));
        }
    }

protected:
    /// Whether the caller's `READ ON URL` bounds what the workers of `cluster_name` fetch after a redirect: they run as
    /// the cluster user unless an interserver secret carries the caller's identity, so a filter bounds nothing there.
    static bool callerGrantAppliesOnWorkers(const ContextPtr & context, const String & cluster_name);
    /// Throws `ACCESS_DENIED` when `callerGrantAppliesOnWorkers` is false.
    static void checkCallerGrantAppliesOnWorkers(const ContextPtr & context, const String & cluster_name);

    void parseArguments(const ASTPtr & ast, ContextPtr context) override;
    void evaluateArgumentsOfTableDefinition(ASTFunction & ast_function, const ContextPtr & context) const override;
    void parseArgumentsImpl(ASTs & args, const ContextPtr & context) override;

    StoragePtr executeImpl(const ASTPtr & ast_function, ContextPtr context, const std::string & table_name, ColumnsDescription cached_columns, bool is_insert_query) const override;

    StorageURL::Configuration configuration;

    /// The arguments of the call as written; `parseArguments` evaluates a clone, also the name of a named collection.
    ASTs definition_arguments;

    /// When the URL scheme maps to another backend (file://, s3://, az://, hdfs://, ...), the `url`
    /// table function acts as a thin wrapper that delegates to the corresponding table function.
    /// It is null when the scheme is handled by StorageURL itself (http, https, ...).
    TableFunctionPtr delegate;
    const char * delegate_engine_name = "URL";
    /// Source URI used for the access check of the delegated function (e.g. the file path or the
    /// resolved object-storage URL). Empty for `file://`, matching `TableFunctionFile` behavior.
    String delegate_function_uri;
    /// Whether the URL argument was a relative reference resolved against the `url_base` setting.
    bool is_relative_url = false;
    /// Whether the structure is a `NOT OVERRIDABLE` "auto" of a named collection, so it cannot be sent to the nodes of a cluster.
    bool is_structure_not_overridable = false;

    /// How the surface the user invoked is named when a glob in the URL generates more addresses
    /// than allowed. `urlCluster` overrides it so that the shared code paths (schema inference,
    /// the `StorageURL` constructed for a secondary query on a worker) report `urlCluster`.
    virtual RemoteDescriptionCaller globCaller() const { return tableFunctionURLCaller(); }

private:
    /// Build `delegate` for a non-URL scheme target by constructing and parsing the delegate
    /// table function (`file`, `s3`, `azureBlobStorage`, `hdfs`) from the already-parsed arguments.
    void buildDelegate(URLSchemeTarget target, const ContextPtr & context);

    VectorWithMemoryTracking<size_t> skipAnalysisForArguments(const QueryTreeNodePtr & query_node_table_function, ContextPtr context) const override;

    bool isWrapperWithResolvedFirstArgument(const String & function_name) const override { return function_name == "body"; }

    void setResolvedSubqueryOfWrapper(const String & function_name, const QueryTreeNodePtr & subquery) override;

    /// The subquery of `body(...)` resolved by the analyzer, see `setResolvedSubqueryOfWrapper`.
    QueryTreeNodePtr resolved_body_query_tree;

    StoragePtr getStorage(
        const String & source, const String & format_, const ColumnsDescription & columns, ContextPtr global_context,
        const std::string & table_name, const String & compression_method_, bool is_insert_query, const ColumnsDescription & cached_columns) const override;

    const char * getStorageEngineName() const override { return delegate_engine_name; }
    String getFunctionURI() const override { return delegate ? delegate_function_uri : filename; }

    std::optional<String> tryGetFormatFromFirstArgument() override;
};

}
