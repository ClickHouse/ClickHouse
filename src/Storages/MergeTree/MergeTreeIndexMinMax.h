#pragma once

#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Formats/FormatSettings.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/KeyCondition.h>


namespace DB
{

struct MergeTreeIndexGranuleMinMax final : public IMergeTreeIndexGranule
{
    MergeTreeIndexGranuleMinMax(const String & index_name_, const Block & index_sample_block_);
    MergeTreeIndexGranuleMinMax(
        const String & index_name_,
        const Block & index_sample_block_,
        Ranges && hyperrectangle_,
        std::optional<bool> has_null_);

    ~MergeTreeIndexGranuleMinMax() override = default;

    void serializeBinary(WriteBuffer & ostr) const override;
    void deserializeBinary(ReadBuffer & istr, MergeTreeIndexVersion version) override;

    [[nodiscard]] bool empty() const override { return hyperrectangle.empty(); }

    [[nodiscard]] size_t memoryUsageBytes() const override { return hyperrectangle.capacity() * sizeof(Range); }

    const String & index_name;
    const Block & index_sample_block;

    /// Format v3 (a single Nullable column only) sets `has_null`, and `hyperrectangle` then holds the
    /// bounds of the non-NULL values, `[+inf, +inf]` when there are none.
    Ranges hyperrectangle;
    std::optional<bool> has_null;
    Serializations serializations;
    DataTypes datatypes;
    FormatSettings format_settings;
};


struct MergeTreeIndexAggregatorMinMax final : IMergeTreeIndexAggregator
{
    MergeTreeIndexAggregatorMinMax(const String & index_name_, const Block & index_sample_block, bool store_null_flag_);
    ~MergeTreeIndexAggregatorMinMax() override = default;

    [[nodiscard]] bool empty() const override { return hyperrectangle.empty(); }
    MergeTreeIndexGranulePtr getGranuleAndReset() override;
    void update(const Block & block, size_t * pos, size_t limit) override;

    String index_name;
    Block index_sample_block;
    bool store_null_flag;
    bool has_null = false;
    Ranges hyperrectangle;
};


class MergeTreeIndexConditionMinMax final : public IMergeTreeIndexCondition
{
public:
    MergeTreeIndexConditionMinMax(
        const IndexDescription & index,
        const ActionsDAGWithInversionPushDown & filter_dag,
        ContextPtr context);

    [[nodiscard]] bool alwaysUnknownOrTrue() const override;

    [[nodiscard]] bool mayBeTrueOnGranule(MergeTreeIndexGranulePtr idx_granule, const UpdatePartialDisjunctionResultFn & update_partial_disjunction_result_fn) const override;

    [[nodiscard]] std::string getDescription() const override;

    ~MergeTreeIndexConditionMinMax() override = default;
private:
    DataTypes index_data_types;
    KeyCondition condition;
    const Hyperrectangle null_hyperrectangle;
};


class MergeTreeIndexMinMax : public IMergeTreeIndex
{
public:
    MergeTreeIndexMinMax(StorageMetadataPtr metadata_snapshot_, const IndexDescription & index_, bool store_null_flag_)
        : IMergeTreeIndex(std::move(metadata_snapshot_), index_)
        , store_null_flag(store_null_flag_)
    {}

    ~MergeTreeIndexMinMax() override = default;

    [[nodiscard]] MergeTreeIndexGranulePtr createIndexGranule() const override;
    [[nodiscard]] MergeTreeIndexAggregatorPtr createIndexAggregator() const override;

    MergeTreeIndexConditionPtr createIndexCondition(
        const ActionsDAG::Node * predicate, ContextPtr context) const override;

    [[nodiscard]] MergeTreeIndexSubstreams getSubstreams() const override
    {
        return {{MergeTreeIndexSubstream::Type::Regular, "", store_null_flag ? ".idx3" : ".idx2"}};
    }
    /// Format changed `.idx` (v1) -> `.idx2` (v2), and `.idx3` (v3) is written under a setting; a part may hold any.
    [[nodiscard]] MergeTreeIndexSubstreams getPotentialSubstreams() const override
    {
        return {
            {MergeTreeIndexSubstream::Type::Regular, "", ".idx3"},
            {MergeTreeIndexSubstream::Type::Regular, "", ".idx2"},
            {MergeTreeIndexSubstream::Type::Regular, "", ".idx"}};
    }
    using IMergeTreeIndex::getPhysicalFormat;
    [[nodiscard]] MergeTreeIndexFormat getPhysicalFormat(
        const MergeTreeDataPartChecksums & checksums,
        const IDataPartStorage & storage,
        const std::string & relative_path_prefix) const override;

private:
    bool store_null_flag;
};

struct MergeTreeIndexBulkGranulesMinMax final : public IMergeTreeIndexBulkGranules
{
    struct MinMaxGranule
    {
        size_t granule_num;
        Field min_or_max_value;
    };

    struct MinMaxGranuleItem
    {
        int direction;
        size_t part_index;
        size_t granule_num;
        Field min_or_max_value;
        /// If sort by ASC, then max-heap of min values, if sort by DESC, min-heap of max values
        bool operator < (const MinMaxGranuleItem & b) const
        {
            return (direction == 1 ? (min_or_max_value < b.min_or_max_value) : (min_or_max_value > b.min_or_max_value));
        }
    };

    explicit MergeTreeIndexBulkGranulesMinMax(const String & index_name_, const Block & index_sample_block_,
                                              size_t index_granularity_, int direction_, size_t size_hint_, size_t last_part_granule_, bool store_map_ = false);
    void deserializeBinary(size_t granule_num, ReadBuffer & istr, MergeTreeIndexVersion version) override;
    [[nodiscard]] size_t numValues() const override { return granules.size(); }

    void getTopKMarks(size_t n, bool handle_ties, std::vector<MinMaxGranule> & result);
    static void getTopKMarks(int direction, size_t n, size_t index_granularity, bool handle_ties,
                                const std::vector<std::vector<MinMaxGranule>> & parts, std::vector<MarkRanges> & result);

    std::vector<MinMaxGranule> granules;
    std::unordered_map<size_t, size_t> granules_map;

private:
    template<bool handle_ties>
    void getTopKMarks(size_t n, std::vector<MinMaxGranule> & result);

    template<bool handle_ties>
    static void getTopKMarks(int direction, size_t n, size_t index_granularity, const std::vector<std::vector<MinMaxGranule>> & parts, std::vector<MarkRanges> & result);

    SerializationPtr serialization;
    [[maybe_unused]] const String & index_name;
    const Block & index_sample_block;
    FormatSettings format_settings;
    size_t index_granularity;
    int direction;
    size_t last_part_granule;
    bool empty = true;
    bool store_map = false;
};

using MergeTreeIndexBulkGranulesMinMaxPtr = std::shared_ptr<MergeTreeIndexBulkGranulesMinMax>;

}
