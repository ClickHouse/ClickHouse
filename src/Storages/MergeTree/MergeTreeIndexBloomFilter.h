#pragma once

#include <Columns/IColumn_fwd.h>
#include <Common/HashTable/HashSet.h>
#include <Interpreters/BloomFilter.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Storages/MergeTree/MergeTreeIndexJSONSubcolumnHelper.h>
#include <Storages/MergeTree/MergeTreeIndices.h>

namespace DB
{

class RPNBuilderTreeNode;

class Set;
using ConstSetPtr = std::shared_ptr<const Set>;

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

class MergeTreeIndexGranuleBloomFilter final : public IMergeTreeIndexGranule
{
public:
    MergeTreeIndexGranuleBloomFilter(size_t bits_per_row_, size_t hash_functions_, size_t index_columns_);

    MergeTreeIndexGranuleBloomFilter(size_t bits_per_row_, size_t hash_functions_, const std::vector<HashSet<UInt64>> & column_hashes);

    [[nodiscard]] bool empty() const override;

    [[nodiscard]] size_t memoryUsageBytes() const override;

    void serializeBinary(WriteBuffer & ostr) const override;
    void deserializeBinary(ReadBuffer & istr, MergeTreeIndexVersion version) override;

    [[nodiscard]] const std::vector<BloomFilterPtr> & getFilters() const { return bloom_filters; }

private:
    const size_t bits_per_row;
    const size_t hash_functions;

    size_t total_rows = 0;
    std::vector<BloomFilterPtr> bloom_filters;

    void fillingBloomFilter(BloomFilterPtr & bf, const HashSet<UInt64> & hashes) const;
};

/// The position in `header` of the index column computed by the same expression as `node`. A name
/// alone does not identify it: a table column can be named like an expression, e.g. `lower(s)`.
/// `index_nodes` are the outputs of the index expression, by position in `header`.
std::optional<size_t> findIndexPosition(
    const Block & header, const ActionsDAG::NodeRawConstPtrs & index_nodes, const RPNBuilderTreeNode & node);

/// Names of `header`, with all but `JSONAllPaths` of a table column left empty.
Names collectJSONIndexColumns(const Block & header, const ActionsDAG::NodeRawConstPtrs & index_nodes);

/// The position in `header` of `function_name(map)` (`mapKeys` or `mapValues`) over the same map.
/// `map_node` is nullptr for the table column `map_column_name` itself.
std::optional<size_t> findMapIndexPosition(
    const Block & header,
    const ActionsDAG::NodeRawConstPtrs & index_nodes,
    const String & function_name,
    const String & map_column_name,
    const ActionsDAG::Node * map_node);

class MergeTreeIndexConditionBloomFilter final : public IMergeTreeIndexCondition, WithContext
{
public:
    struct RPNElement
    {
        enum Function
        {
            /// Atoms of a Boolean expression.
            FUNCTION_EQUALS,
            FUNCTION_HAS,
            FUNCTION_HAS_ANY,
            FUNCTION_HAS_ALL,
            FUNCTION_IN,
            FUNCTION_UNKNOWN, /// Can take any value.
            /// Operators of the logical expression.
            FUNCTION_NOT,
            FUNCTION_AND,
            FUNCTION_OR,
            /// Constants
            ALWAYS_FALSE,
            ALWAYS_TRUE,
        };

        RPNElement(Function function_ = FUNCTION_UNKNOWN) : function(function_) {} /// NOLINT

        Function function = FUNCTION_UNKNOWN;
        std::vector<std::pair<size_t, ColumnPtr>> predicate;
    };

    MergeTreeIndexConditionBloomFilter(
        const ActionsDAG::Node * predicate,
        ContextPtr context_,
        const Block & header_,
        size_t hash_functions_,
        IsShadowingColumn is_column_shadowing_map_subcolumn_,
        JSONIndexArgumentTypes json_argument_types_,
        IsShadowingJSONSubcolumn is_shadowing_json_subcolumn_,
        ActionsDAG::NodeRawConstPtrs index_nodes_);

    [[nodiscard]] bool alwaysUnknownOrTrue() const override;

    [[nodiscard]] bool mayBeTrueOnGranule(const MergeTreeIndexGranulePtr & granule, const UpdatePartialDisjunctionResultFn & update_partial_result_disjuntion_fn) const override
    {
        if (const auto & bf_granule = typeid_cast<const MergeTreeIndexGranuleBloomFilter *>(granule.get()))
            return mayBeTrueOnGranule(bf_granule, update_partial_result_disjuntion_fn);

        throw Exception(ErrorCodes::LOGICAL_ERROR, "Requires bloom filter index granule.");
    }

    [[nodiscard]] std::string getDescription() const override { return ""; }

private:
    const Block & header;
    const size_t hash_functions;
    const IsShadowingColumn is_column_shadowing_map_subcolumn;
    /// Argument types of the JSON index functions of this index, by position in `header`.
    const JSONIndexArgumentTypes json_argument_types;
    const IsShadowingJSONSubcolumn is_shadowing_json_subcolumn;
    /// By position in `header`.
    const ActionsDAG::NodeRawConstPtrs index_nodes;
    /// Names of `header`, with all but `JSONAllPaths` of a table column left empty.
    const Names json_index_columns;
    const bool validate_enum_literals_in_operators;
    std::vector<RPNElement> rpn;

    bool mayBeTrueOnGranule(const MergeTreeIndexGranuleBloomFilter * granule, const UpdatePartialDisjunctionResultFn & update_partial_result_disjuntion_fn) const;

    bool extractAtomFromTree(const RPNBuilderTreeNode & node, RPNElement & out);

    bool traverseFunction(const RPNBuilderTreeNode & node, RPNElement & out, const RPNBuilderTreeNode * parent);

    bool traverseTreeIn(
        const String & function_name,
        const RPNBuilderTreeNode & wrapped_key_node,
        const ConstSetPtr & prepared_set,
        const DataTypePtr & type,
        const ColumnPtr & column,
        RPNElement & out);

    bool traverseTreeEquals(
        const String & function_name,
        const RPNBuilderTreeNode & wrapped_key_node,
        const DataTypePtr & value_type,
        const Field & value_field,
        RPNElement & out,
        const RPNBuilderTreeNode * parent);
};

class MergeTreeIndexAggregatorBloomFilter final : public IMergeTreeIndexAggregator
{
public:
    MergeTreeIndexAggregatorBloomFilter(size_t bits_per_row_, size_t hash_functions_, const Names & columns_name_);

    [[nodiscard]] bool empty() const override;

    MergeTreeIndexGranulePtr getGranuleAndReset() override;

    void update(const Block & block, size_t * pos, size_t limit) override;

private:
    size_t bits_per_row;
    size_t hash_functions;
    const Names index_columns_name;

    std::vector<HashSet<UInt64>> column_hashes;
    size_t total_rows = 0;
};


class MergeTreeIndexBloomFilter final : public IMergeTreeIndex
{
public:
    MergeTreeIndexBloomFilter(
        StorageMetadataPtr metadata_snapshot_,
        const IndexDescription & index_,
        size_t bits_per_row_,
        size_t hash_functions_);

    [[nodiscard]] MergeTreeIndexGranulePtr createIndexGranule() const override;

    [[nodiscard]] MergeTreeIndexAggregatorPtr createIndexAggregator() const override;

    MergeTreeIndexConditionPtr createIndexCondition(const ActionsDAG::Node * predicate, ContextPtr context) const override;

    /// The filter is sized by the number of distinct values, so about half of its bits are set.
    /// It still compresses when adjacent granules have the same values, or, with several columns,
    /// when the filters of columns with fewer distinct values are mostly zeros, so the codec is chosen per block.
    [[nodiscard]] bool isCompressible() const override { return false; }

private:
    size_t bits_per_row;
    size_t hash_functions;
};

}
