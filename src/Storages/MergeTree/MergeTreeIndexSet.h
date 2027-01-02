#pragma once

#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/MergeTree/MergeTreeData.h>

#include <Interpreters/SetVariants.h>


namespace DB
{

class MergeTreeIndexSet;

struct MergeTreeIndexGranuleSet final : public IMergeTreeIndexGranule
{
    explicit MergeTreeIndexGranuleSet(
        const String & index_name_,
        const Block & index_sample_block_,
        size_t max_rows_);

    MergeTreeIndexGranuleSet(
        const String & index_name_,
        const Block & index_sample_block_,
        size_t max_rows_,
        MutableColumns && columns_,
        Ranges && set_hyperrectangle_);

    void serializeBinary(WriteBuffer & ostr) const override;
    void deserializeBinary(ReadBuffer & istr, MergeTreeIndexVersion version) override;

    [[nodiscard]] size_t size() const { return block.rows(); }
    [[nodiscard]] bool empty() const override { return !size(); }
    [[nodiscard]] size_t memoryUsageBytes() const override { return block.bytes() + (set_hyperrectangle.capacity() * sizeof(Range)); }

    ~MergeTreeIndexGranuleSet() override = default;

    const String & index_name;
    const size_t max_rows;

    Block block;
    Serializations serializations;
    Ranges set_hyperrectangle;
};


struct MergeTreeIndexBulkGranulesSet final : public IMergeTreeIndexBulkGranules
{
    explicit MergeTreeIndexBulkGranulesSet(const Block & index_sample_block_);
    void deserializeBinary(size_t granule_num, ReadBuffer & istr, MergeTreeIndexVersion version) override;
    [[nodiscard]] size_t numValues() const override { return block.rows(); }

    size_t min_granule = 0;
    size_t max_granule = 0;
    Block block;
    Block block_for_reading;
    Serializations serializations;
    bool empty = true;
};


struct MergeTreeIndexAggregatorSet final : IMergeTreeIndexAggregator
{
    explicit MergeTreeIndexAggregatorSet(
        const String & index_name_,
        const Block & index_sample_block_,
        size_t max_rows_);

    ~MergeTreeIndexAggregatorSet() override = default;

    [[nodiscard]] size_t size() const { return data.getTotalRowCount(); }
    [[nodiscard]] bool empty() const override { return !size(); }

    MergeTreeIndexGranulePtr getGranuleAndReset() override;

    void update(const Block & block, size_t * pos, size_t limit) override;

private:
    /// return true if has new data
    template <typename Method>
    bool buildFilter(
            Method & method,
            const ColumnRawPtrs & column_ptrs,
            IColumn::Filter & filter,
            size_t pos,
            size_t limit,
            ClearableSetVariants & variants) const;

    String index_name;
    size_t max_rows;
    Block index_sample_block;

    ClearableSetVariants data;
    Sizes key_sizes;
    MutableColumns columns;
    Ranges set_hyperrectangle;
};


class MergeTreeIndexConditionSet final : public IMergeTreeIndexCondition
{
public:
    MergeTreeIndexConditionSet(
        size_t max_rows_,
        const ActionsDAGWithInversionPushDown & filter_dag,
        ContextPtr context,
        const IndexDescription & index_description);

    [[nodiscard]] bool alwaysUnknownOrTrue() const override;

    [[nodiscard]] bool mayBeTrueOnGranule(const MergeTreeIndexGranulePtr & idx_granule, const UpdatePartialDisjunctionResultFn & update_partial_disjunction_result_fn) const override;

    [[nodiscard]] FilteredGranules getPossibleGranules(const MergeTreeIndexBulkGranulesPtr & idx_granules) const override;

    [[nodiscard]] std::string getDescription() const override;

    ~MergeTreeIndexConditionSet() override = default;

private:
    const ActionsDAG::Node & traverseDAG(const ActionsDAG::Node & node,
        ActionsDAG & result_dag,
        const ContextPtr & context,
        std::unordered_map<const ActionsDAG::Node *, const ActionsDAG::Node *> & node_to_result_node,
        std::unordered_map<String, const ActionsDAG::Node *> & key_column_inputs) const;

    const ActionsDAG::Node * atomFromDAG(const ActionsDAG::Node & node,
        ActionsDAG & result_dag,
        const ContextPtr & context,
        std::unordered_map<String, const ActionsDAG::Node *> & key_column_inputs) const;

    const ActionsDAG::Node * operatorFromDAG(const ActionsDAG::Node & node,
        ActionsDAG & result_dag,
        const ContextPtr & context,
        std::unordered_map<const ActionsDAG::Node *, const ActionsDAG::Node *> & node_to_result_node,
        std::unordered_map<String, const ActionsDAG::Node *> & key_column_inputs) const;

    bool checkDAGUseless(const ActionsDAG::Node & node, const ContextPtr & context, std::vector<FutureSetPtr> & sets_to_prepare, bool atomic = false) const;

    /// A column named like a subexpression of the index expression, e.g. a column `lower(x)` next to an index
    /// on `upper(lower(x))`, makes a filter subexpression look like that node by name. Such a subexpression
    /// must not be bound to an index column.
    [[nodiscard]] bool readsColumnNamedLikeIndexExpression(const ActionsDAG::Node & node) const;

    String index_name;
    size_t max_rows;

    [[nodiscard]] bool isUseless() const
    {
        return actions == nullptr;
    }

    /// Index key columns with the types they have in the index granule block. The type is needed
    /// because `atomFromDAG` matches a query subexpression to a key column by name only, while
    /// `ExpressionActions::execute` later binds the granule column by name too. A name that
    /// matches under a different type would silently substitute a differently-typed column.
    std::unordered_map<String, DataTypePtr> key_columns;
    /// See `readsColumnNamedLikeIndexExpression`.
    IndexColumnNameCollisions index_column_name_collisions;
    ExpressionActionsPtr actions;
    String actions_output_column_name;

    DataTypes index_data_types;
    KeyCondition condition;
    /// `condition` matches the filter to the index columns by name too, so it is not used when the filter reads
    /// a column named like a subexpression of the index expression.
    bool use_condition = true;
};


class MergeTreeIndexSet final : public IMergeTreeIndex
{
public:
    MergeTreeIndexSet(
        StorageMetadataPtr metadata_snapshot_,
        const IndexDescription & index_,
        size_t max_rows_)
        : IMergeTreeIndex(std::move(metadata_snapshot_), index_)
        , max_rows(max_rows_)
        , sample_block(materializeBlock(index_.sample_block))
    {}

    ~MergeTreeIndexSet() override = default;

    [[nodiscard]] bool supportsBulkFiltering() const override
    {
        return true;
    }

    [[nodiscard]] MergeTreeIndexGranulePtr createIndexGranule() const override;
    [[nodiscard]] MergeTreeIndexBulkGranulesPtr createIndexBulkGranules() const override;
    [[nodiscard]] MergeTreeIndexAggregatorPtr createIndexAggregator() const override;

    MergeTreeIndexConditionPtr createIndexCondition(
        const ActionsDAG::Node * predicate, ContextPtr context) const override;

    size_t max_rows = 0;

    /// `index.sample_block` with full columns: a stored definition can have constants,
    /// and a constant column cannot hold the values of a granule.
    const Block sample_block;
};

}
