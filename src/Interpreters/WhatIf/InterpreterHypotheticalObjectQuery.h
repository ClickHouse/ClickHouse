#pragma once

#include <Interpreters/IInterpreter.h>

namespace DB
{

class Context;
class MergeTreeData;
struct IndexDescription;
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

/// The metadata that `ALTER TABLE ... ADD INDEX` or `ADD PROJECTION` of `declaration` makes of `metadata`, with the
/// validation of that `ALTER`. `checkAlterEligibility` validates against the table itself, not against `metadata`.
StorageMetadataPtr applyHypotheticalObject(
    const MergeTreeData & merge_tree,
    const StorageMetadataPtr & metadata,
    const ASTPtr & declaration,
    bool if_not_exists,
    const ContextPtr & context);

/// The steps of creating a hypothetical index, in their order. The first finds the columns for the access check, which
/// comes before the `ALTER` validation can name them in an error. The last returns the index that the `ALTER` adds.
IndexDescription describeHypotheticalIndex(const ASTPtr & declaration, const StorageMetadataPtr & metadata, const ContextPtr & context);
void checkHypotheticalIndexColumnsAccess(
    const IndexDescription & index_desc,
    const ASTPtr & declaration,
    const StorageID & table_id,
    const StorageMetadataPtr & metadata,
    const ContextPtr & context);
IndexDescription validateHypotheticalIndex(
    const IndexDescription & index_desc,
    const ASTPtr & declaration,
    const MergeTreeData & merge_tree,
    const StorageMetadataPtr & metadata,
    const ContextPtr & context);

}
