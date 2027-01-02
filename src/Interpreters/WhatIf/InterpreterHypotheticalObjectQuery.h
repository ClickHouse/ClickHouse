#pragma once

#include <Interpreters/IInterpreter.h>

namespace DB
{

class Context;
class MergeTreeData;
struct IndexDescription;
struct ProjectionDescription;
struct StorageID;
struct StorageInMemoryMetadata;
using StorageMetadataPtr = std::shared_ptr<const StorageInMemoryMetadata>;

class InterpreterHypotheticalObjectQuery : public IInterpreter, WithContext
{
public:
    InterpreterHypotheticalObjectQuery(const ASTPtr & query_ptr_, ContextPtr context_)
        : WithContext(context_)
        , query_ptr(query_ptr_)
    {
    }

    BlockIO execute() override;

private:
    ASTPtr query_ptr;
};

/// Table-level privileges of `CREATE HYPOTHETICAL INDEX` or `PROJECTION`, checked before the table lookup so later checks leak nothing
void checkHypotheticalObjectTableAccess(bool is_projection, const String & database, const String & table, const ContextPtr & context);

/// the steps of creating a hypothetical index, in their order
IndexDescription describeHypotheticalIndex(const ASTPtr & declaration, const StorageMetadataPtr & metadata, const ContextPtr & context);
void checkHypotheticalIndexColumnsAccess(
    const IndexDescription & index_desc,
    const ASTPtr & declaration,
    const StorageID & table_id,
    const StorageMetadataPtr & metadata,
    const ContextPtr & context);
void validateHypotheticalIndex(
    const IndexDescription & index_desc,
    const ASTPtr & declaration,
    const MergeTreeData & merge_tree,
    const StorageMetadataPtr & metadata,
    const ContextPtr & context);

/// the description of a hypothetical projection, validated as ADD PROJECTION validates it
ProjectionDescription buildHypotheticalProjection(
    const ASTPtr & declaration,
    const MergeTreeData & merge_tree,
    const StorageMetadataPtr & metadata,
    bool if_not_exists,
    const ContextPtr & context);

}
