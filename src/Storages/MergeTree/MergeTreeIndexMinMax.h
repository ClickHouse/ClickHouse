#pragma once

#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Formats/FormatSettings.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Common/VectorWithMemoryTracking.h>
#include <mutex>

namespace DB
{

struct MergeTreeIndexGranuleMinMax final : public IMergeTreeIndexGranule
{
    MergeTreeIndexGranuleMinMax(const String & index_name_, const Block & index_sample_block_);
    MergeTreeIndexGranuleMinMax(
        const String & index_name_,
        const Block & index_sample_block_,
        Ranges && hyperrectangle_);

    ~MergeTreeIndexGranuleMinMax() override = default;

    void serializeBinary(WriteBuffer & ostr) const override;
    void deserializeBinary(ReadBuffer & istr, MergeTreeIndexVersion version) override;

    [[nodiscard]] bool empty() const override { return hyperrectangle.empty(); }

    [[nodiscard]] size_t memoryUsageBytes() const override { return hyperrectangle.capacity() * sizeof(Range); }

    const String & index_name;
    const Block & index_sample_block;

    Ranges hyperrectangle;
    Serializations serializations;
    DataTypes datatypes;
    /// Whether the index column is or contains a `Bool`, whose stored bytes need not be 0 or 1
    /// (see `widenBoolBounds`). The values are of `BoolBoundsKind`.
    std::vector<UInt8> bool_columns;
    VectorWithMemoryTracking<UInt8> has_runtime_typed_type;
    FormatSettings format_settings;
    /// For the `Bool` columns: the bounds are read as the stored bytes.
    FormatSettings bool_format_settings;

    /// Widens the bounds built by an aggregator in the way `deserializeBinary` widens the ones read from a part.
    void adjustLikeDeserialized() override;

private:
    void initSerializations();
    /// Reads a bound of the index column `i`, keeping the stored bytes of its `Bool` values.
    void deserializeBound(size_t i, Field & bound, ReadBuffer & istr) const;
    /// Makes the bounds of the index column `i` cover both the stored bytes of a `Bool` and their converted values.
    void widenBoolBounds(size_t i, Field & min, Field & max) const;
};


struct MergeTreeIndexAggregatorMinMax final : IMergeTreeIndexAggregator
{
    MergeTreeIndexAggregatorMinMax(const String & index_name_, const Block & index_sample_block);
    ~MergeTreeIndexAggregatorMinMax() override = default;

    [[nodiscard]] bool empty() const override { return hyperrectangle.empty(); }
    MergeTreeIndexGranulePtr getGranuleAndReset() override;
    void update(const Block & block, size_t * pos, size_t limit) override;

    String index_name;
    Block index_sample_block;
    Ranges hyperrectangle;
};


struct MergeTreeIndexConditionMinMaxTestAccess;

class MergeTreeIndexConditionMinMax final : public IMergeTreeIndexCondition, WithContext
{
public:
    MergeTreeIndexConditionMinMax(
        const IndexDescription & index,
        const ActionsDAGWithInversionPushDown & filter_dag,
        ContextPtr context_);

    [[nodiscard]] bool alwaysUnknownOrTrue() const override;

    [[nodiscard]] bool mayBeTrueOnGranule(const MergeTreeIndexGranulePtr & idx_granule, const UpdatePartialDisjunctionResultFn & update_partial_disjunction_result_fn) const override;

    [[nodiscard]] std::string getDescription() const override;

    /// Evaluate a columnar batch and return its surviving granule numbers.
    [[nodiscard]] FilteredGranules getPossibleGranules(const MergeTreeIndexBulkGranulesPtr & idx_granules) const override;

    [[nodiscard]] bool supportsBulkFiltering() const override;

    /// Building the expression of the bulk evaluation costs more than evaluating a few granules one by one.
    [[nodiscard]] bool useBulkFilteringForPart(size_t num_index_granules) const override
    {
        return num_index_granules >= min_granules_for_bulk_filtering && supportsBulkFiltering();
    }

    /// Bulk omits per-leaf partial-disjunction bits. A rejected granule is reported with all owned leaves `false`,
    /// which excludes it in the final merge only when this index owns no leaf below an `OR` or a `NOT`.
    [[nodiscard]] bool bulkFilteringPreservesPartialDisjunctions() const override { return condition.everyOwnedLeafIsUnderConjunctionsOnly(); }

    void reportBulkRejectedGranule(const UpdatePartialDisjunctionResultFn & update_partial_disjunction_result_fn) const override
    {
        condition.reportOwnedLeavesAsFalse(update_partial_disjunction_result_fn);
    }

    ~MergeTreeIndexConditionMinMax() override = default;
private:
    friend struct MergeTreeIndexConditionMinMaxTestAccess;

    /// Parts share the condition. Build the expression only when a reader requests bulk filtering.
    mutable std::once_flag init_minmax_actions;
    mutable ExpressionActionsPtr minmax_actions;
    size_t min_granules_for_bulk_filtering = 0;
    DataTypes index_data_types;
    KeyCondition condition;
};


class MergeTreeIndexMinMax : public IMergeTreeIndex
{
public:
    MergeTreeIndexMinMax(StorageMetadataPtr metadata_snapshot_, const IndexDescription & index_)
        : IMergeTreeIndex(std::move(metadata_snapshot_), index_)
    {}

    ~MergeTreeIndexMinMax() override = default;

    [[nodiscard]] MergeTreeIndexGranulePtr createIndexGranule() const override;
    [[nodiscard]] MergeTreeIndexAggregatorPtr createIndexAggregator() const override;

    /// Bulk filtering: see `MergeTreeIndexBulkGranulesMinMaxColumnar`. Whether a query uses it is decided by
    /// `MergeTreeIndexConditionMinMax::supportsBulkFiltering`.
    [[nodiscard]] bool supportsBulkFiltering() const override { return true; }
    [[nodiscard]] MergeTreeIndexBulkGranulesPtr createIndexBulkGranules() const override;

    MergeTreeIndexConditionPtr createIndexCondition(
        const ActionsDAG::Node * predicate, ContextPtr context) const override;

    [[nodiscard]] bool mayBeUsefulForFilter(const NameSet & filter_leaf_names) const override;

    [[nodiscard]] MergeTreeIndexSubstreams getSubstreams() const override { return {{MergeTreeIndexSubstream::Type::Regular, "", ".idx2"}}; }
    using IMergeTreeIndex::getPhysicalFormat;
    [[nodiscard]] MergeTreeIndexFormat getPhysicalFormat(
        const MergeTreeDataPartChecksums & checksums,
        const IDataPartStorage & storage,
        const std::string & relative_path_prefix) const override;
};

/// Columnar min/max values consumed by the bulk expression.
struct MergeTreeIndexBulkGranulesMinMaxColumnar final : public IMergeTreeIndexBulkGranules
{
    explicit MergeTreeIndexBulkGranulesMinMaxColumnar(const Block & index_sample_block);
    void deserializeBinary(size_t granule_num, ReadBuffer & istr, MergeTreeIndexVersion version) override;
    [[nodiscard]] size_t deserializeBinaryBulk(size_t first_granule_num, size_t count, ReadBuffer & istr, MergeTreeIndexVersion version) override;
    [[nodiscard]] size_t numValues() const override { return size(); }
    [[nodiscard]] size_t batchCapacity(size_t max_granules) const override;

    using ReadPairs = void (*)(IColumn &, IColumn &, ReadBuffer &, size_t);

    struct PerColumn
    {
        MutableColumnPtr min_col;
        MutableColumnPtr max_col;
        ReadPairs read_pairs = nullptr;
        SerializationPtr serialization;
    };

    VectorWithMemoryTracking<PerColumn> cols;
    /// Granule numbers are consecutive: row `i` of the columns holds granule `first_granule + i`.
    size_t first_granule = 0;
    [[nodiscard]] size_t size() const { return cols.empty() ? 0 : cols.front().min_col->size(); }

private:
    void startGranules(size_t granule_num);

    FormatSettings format_settings;
    /// Zero if any column needs its ordinary serialization.
    size_t native_bytes_per_granule = 0;
    size_t batch_bytes = 0;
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
    /// Set when the column has a `Bool` next to a `Dynamic`, `Variant` or `JSON` value, whose bounds are read in two passes.
    DataTypePtr bound_type;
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
