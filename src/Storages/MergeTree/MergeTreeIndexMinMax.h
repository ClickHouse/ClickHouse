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
    FormatSettings format_settings;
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

    /// Evaluate a columnar batch and return its surviving granule numbers.
    [[nodiscard]] FilteredGranules getPossibleGranules(const MergeTreeIndexBulkGranulesPtr & idx_granules) const override;

    /// Only when the RPN is lowered to `minmax_actions`, which requires `use_minmax_index_bulk_filtering`.
    [[nodiscard]] bool supportsBulkFiltering() const override { return minmax_actions != nullptr; }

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

    /// Bulk expression over paired min/max columns; null when the RPN cannot be lowered.
    ExpressionActionsPtr minmax_actions;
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

    [[nodiscard]] MergeTreeIndexSubstreams getSubstreams() const override { return {{MergeTreeIndexSubstream::Type::Regular, "", ".idx2"}}; }
    /// Format changed `.idx` (v1) -> `.idx2` (v2); a part may hold either.
    [[nodiscard]] MergeTreeIndexSubstreams getPotentialSubstreams() const override
    {
        return {{MergeTreeIndexSubstream::Type::Regular, "", ".idx2"}, {MergeTreeIndexSubstream::Type::Regular, "", ".idx"}};
    }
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
    /// Optimized bulk read for fast-kind columns: one virtual call per chunk (instead of per
    /// granule) and a tight inner `readBinaryLittleEndian` loop. For columns whose `fast_kind` is
    /// `None` (Decimal, DateTime64, UUID, String, ...) this falls back to
    /// looping over the per-granule `deserializeBinary`. Always reads all `count` granules: a granule
    /// holds exactly one min and one max value per column.
    [[nodiscard]] size_t deserializeBinaryBulk(size_t first_granule_num, size_t count, ReadBuffer & istr, MergeTreeIndexVersion version) override;
    [[nodiscard]] size_t numValues() const override { return size(); }
    [[nodiscard]] size_t batchCapacity(size_t max_granules) const override { return max_granules - std::min(max_granules, size()); }

    /// Native type used by the raw-byte read path; `None` uses normal deserialization.
    enum class FastKind : UInt8
    {
        None = 0,
        U8, U16, U32, U64,
        I8, I16, I32, I64,
        F32, F64,
    };

    struct PerColumn
    {
        MutableColumnPtr min_col;
        MutableColumnPtr max_col;
        /// Non-`None` enables the raw-bytes read path in `deserializeBinary`.
        FastKind fast_kind = FastKind::None;
    };

    DataTypes datatypes;
    Serializations serializations;
    FormatSettings format_settings;
    std::vector<PerColumn> cols;
    /// Granule numbers are consecutive: row `i` of the columns holds granule `first_granule + i`.
    size_t first_granule = 0;
    [[nodiscard]] size_t size() const { return cols.empty() ? 0 : cols.front().min_col->size(); }

private:
    void startGranules(size_t granule_num);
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
