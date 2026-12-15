#pragma once

#include <Interpreters/IInterpreter.h>

namespace DB
{

class Context;
class MergeTreeData;
struct IndexDescription;
struct ProjectionDescription;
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

/// The description of a hypothetical index or projection, built and validated as `ALTER TABLE ... ADD INDEX` or `ADD PROJECTION` does
IndexDescription buildHypotheticalIndex(
    const ASTPtr & declaration, const MergeTreeData & merge_tree, const StorageMetadataPtr & metadata, const ContextPtr & context);
ProjectionDescription buildHypotheticalProjection(
    const ASTPtr & declaration, const MergeTreeData & merge_tree, const StorageMetadataPtr & metadata, const ContextPtr & context);

}
