#pragma once

#include <Interpreters/Context_fwd.h>
#include <Parsers/StorageID.h>

namespace DB
{

/// Select query for different view in storages
struct SelectQueryDescription
{
    /// Table id for select query. Only for non-refreshable materialized views.
    StorageID select_table_id = StorageID::createEmpty();
    /// Select query itself (ASTSelectWithUnionQuery)
    ASTPtr select_query;
    /// First query from select_query list
    ASTPtr inner_query;

    /// Parse description from select query for materialized view. Also
    /// validates query.
    static SelectQueryDescription getSelectQueryFromASTForMatView(const ASTPtr & select, bool refreshable, ContextPtr context);

    /// Refuses PREWHERE, SAMPLE and FINAL in every SELECT of the unions. `getSelectQueryFromASTForMatView` stops at
    /// a SELECT without FROM, and so accepts stored views that this check refuses: they have to load.
    void checkNewDefinition() const;

    SelectQueryDescription() = default;
    SelectQueryDescription(const SelectQueryDescription & other);
    SelectQueryDescription & operator=(const SelectQueryDescription & other);
    SelectQueryDescription(SelectQueryDescription && other) noexcept = default;
    SelectQueryDescription & operator=(SelectQueryDescription && other) noexcept = default;
};

}
