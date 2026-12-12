#pragma once

#include <Storages/MergeTree/ProjectionIndex/IProjectionIndex.h>

namespace DB
{

class ProjectionIndexBasic : public IProjectionIndex
{
public:
    static constexpr auto name = "basic";

    static ProjectionIndexPtr create(const ASTProjectionDeclaration & /* proj */)
    {
        return std::make_shared<ProjectionIndexBasic>();
    }

    [[nodiscard]] String getName() const override { return name; }

    void fillProjectionDescription(
        ProjectionDescription & result,
        const IAST * index_expr,
        const ColumnsDescription & columns,
        const KeyDescription * partition_key,
        const ContextPtr & query_context,
        const MergeTreeSettings & projection_settings,
        bool check_row_policies) const override;

    Block calculate(
        const ProjectionDescription & projection_desc,
        const Block & block,
        UInt64 starting_offset,
        const StorageInMemoryMetadata & table_metadata,
        ContextPtr context,
        const IColumnPermutation * perm_ptr) const override;
};

}
