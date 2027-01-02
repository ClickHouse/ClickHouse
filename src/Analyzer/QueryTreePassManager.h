#pragma once

#include <Analyzer/IQueryTreePass.h>

#include <Interpreters/Context_fwd.h>
#include <Storages/IStorage_fwd.h>

namespace DB
{

/** Query tree pass manager provide functionality to register and run passes
  * on query tree.
  */
class QueryTreePassManager : public WithContext
{
public:
    explicit QueryTreePassManager(ContextPtr context_);

    /// Get registered passes
    [[nodiscard]] const std::vector<QueryTreePassPtr> & getPasses() const
    {
        return passes;
    }

    /// Add query tree pass
    void addPass(QueryTreePassPtr pass);

    /// Run query tree passes on query tree
    void run(QueryTreeNodePtr & query_tree_node);

    /// The number of the first passes that are responsible for name resolution and don't affect the output header.
    static constexpr size_t resolve_passes_count = 4;

    /// Run only query tree passes responsible to name resolution.
    void runOnlyResolve(QueryTreeNodePtr & query_tree_node);

    /// Run query tree passes on query tree starting from from_pass_index.
    void runFrom(QueryTreeNodePtr & query_tree_node, size_t from_pass_index);

    /** Run query tree passes on query tree up to up_to_pass_index.
      * Throws exception if up_to_pass_index is greater than passes size.
      */
    void run(QueryTreeNodePtr & query_tree_node, size_t up_to_pass_index);

    /// Dump query tree passes
    void dump(WriteBuffer & buffer);

    /** Dump query tree passes to up_to_pass_index.
      * Throws exception if up_to_pass_index is greater than passes size.
      */
    void dump(WriteBuffer & buffer, size_t up_to_pass_index);

private:
    std::vector<QueryTreePassPtr> passes;
};

/// The `SELECT` interpreter collects result column origins between these two groups of passes.
void addQueryTreeResolvePasses(
    QueryTreePassManager & manager,
    bool only_analyze,
    bool positional_arguments_already_resolved,
    StoragePtr replaced_storage,
    bool view_source_in_subqueries,
    bool allow_compound_table_identifier_qualification,
    bool header_must_not_change);

void addQueryTreeOptimizationPasses(QueryTreePassManager & manager, const QueryTreeNodePtr & resolved_query, bool only_analyze);

/// Register the full list, including for `EXPLAIN QUERY TREE` with a specified pass number.
void addQueryTreePasses(
    QueryTreePassManager & manager,
    bool only_analyze = false,
    bool positional_arguments_already_resolved = false,
    StoragePtr replaced_storage = nullptr,
    bool view_source_in_subqueries = false,
    bool allow_compound_table_identifier_qualification = true,
    bool header_must_not_change = false);

}
