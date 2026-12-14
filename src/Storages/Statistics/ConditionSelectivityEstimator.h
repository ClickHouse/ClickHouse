#pragma once

#include <Storages/Statistics/RelationProfile.h>
#include <Storages/Statistics/Statistics.h>

#include <Common/VectorWithMemoryTracking.h>
#include <Core/Field.h>
#include <Core/PlainRanges.h>
#include <Interpreters/ActionsDAG.h>

namespace DB
{

class RPNBuilderTreeNode;

struct StorageInMemoryMetadata;
using StorageMetadataPtr = std::shared_ptr<const StorageInMemoryMetadata>;

/// Estimates the selectivity of a condition and cardinality of columns.
class ConditionSelectivityEstimator : public WithContext
{
    struct ColumnEstimator;
    using ColumnEstimators = std::unordered_map<String, ColumnEstimator>;

    /// Selectivity of a SQL boolean predicate under three-valued logic (TRUE / NULL / FALSE).
    /// `true_sel` is the fraction of rows where the predicate is TRUE (the usual "selectivity").
    /// `null_sel` is the fraction of rows where the predicate is NULL (input column is NULL).
    /// The FALSE fraction is implicitly `1 - true_sel - null_sel`.
    struct Selectivity
    {
        Float64 true_sel;
        Float64 null_sel;

        Selectivity() : true_sel(0), null_sel(0) {}
        explicit Selectivity(Float64 true_sel_) : true_sel(true_sel_), null_sel(0) {}
        Selectivity(Float64 true_sel_, Float64 null_sel_) : true_sel(true_sel_), null_sel(null_sel_) {}
        [[nodiscard]] Selectivity applyNot() const;
        [[nodiscard]] Selectivity applyOr(const Selectivity & other) const;
        [[nodiscard]] Selectivity applyAnd(const Selectivity & other) const;
    };

    friend class ConditionSelectivityEstimatorBuilder;
public:
    explicit ConditionSelectivityEstimator(ContextPtr context_) : WithContext(context_) {}

    /// The rows and column statistics of the relation after the given predicates. A statistic whose type differs from
    /// the type of its column in `metadata` is outdated (an `ALTER MODIFY COLUMN` is not materialized yet) and skipped;
    /// without `metadata`, every statistic is used.
    RelationProfile estimateRelationProfile(const StorageMetadataPtr & metadata, const ActionsDAG::Node * filter, const ActionsDAG::Node * prewhere) const;
    RelationProfile estimateRelationProfile(const StorageMetadataPtr & metadata, const ActionsDAG::Node * node) const;
    [[nodiscard]] RelationProfile estimateRelationProfile(const StorageMetadataPtr & metadata, const RPNBuilderTreeNode & node) const;
    [[nodiscard]] RelationProfile estimateRelationProfile(const StorageMetadataPtr & metadata, const std::vector<RPNBuilderTreeNode> & nodes) const;
    [[nodiscard]] RelationProfile estimateRelationProfile(const StorageMetadataPtr & metadata) const;

    struct RPNElement
    {
        enum Function
        {
            /// Atoms of a Boolean expression.
            FUNCTION_IN_RANGE,
            FUNCTION_IS_NULL,
            FUNCTION_IS_NOT_NULL,
            FUNCTION_UNKNOWN,
            /// Operators of the logical expression.
            FUNCTION_NOT,
            FUNCTION_AND,
            FUNCTION_OR,
            /// Constants
            ALWAYS_FALSE,
            ALWAYS_TRUE,
        };

        Function function = FUNCTION_UNKNOWN;
        using ColumnRanges = std::unordered_map<String, PlainRanges>;
        /// column in range (a, b) ...
        ColumnRanges column_ranges;
        /// column not in range (a, b) ...
        /// we use 'not ranges' to estimate condition a != 1 and a != 2 better.
        ColumnRanges column_not_ranges;
        /// columns checked with IS NULL predicate
        std::unordered_set<String> null_check_columns;
        /// columns checked with IS NOT NULL predicate
        std::unordered_set<String> not_null_check_columns;
        bool finalized = false;
        Selectivity selectivity;
        /// Selectivity of the atoms that were absorbed by a conjunctive merge without contributing
        /// any range - currently only `FUNCTION_UNKNOWN`. Merging carries ranges across, so such an
        /// atom has nothing to add to the merged clause, but it still has to be accounted for.
        /// Keeping it here instead of finalizing the clause lets the ranges of a later conjunct on
        /// the same column still merge with the earlier ones. `finalize` applies it at the end.
        /// Only meaningful under `FUNCTION_AND`: `P(a OR unknown)` is not `P(a) * f`.
        Selectivity absorbed_and_selectivity{1.0, 0.0};

        [[nodiscard]] bool hasAbsorbed() const { return absorbed_and_selectivity.true_sel != 1.0 || absorbed_and_selectivity.null_sel != 0.0; }

        /// Carries no ranges and no null checks, so it contributes a bare number and nothing a merge
        /// could represent: an unknown atom, a `LIKE` estimated by a default, or a clause already
        /// reduced to a selectivity. Under `AND` such a factor is absorbed rather than forcing both
        /// sides to be finalized, which is what keeps the ranges around it mergeable.
        ///
        /// `ALWAYS_TRUE` and `ALWAYS_FALSE` are deliberately excluded although they carry no ranges
        /// either. They are read back as a `function` - the `AND`/`OR` folding drops or propagates a
        /// constant operand by its tag, and `NOT` flips the tag - while `finalize` only ever sets
        /// `selectivity`. Treating them as a factor would leave the tag saying the opposite of the
        /// number and the folding would act on the tag.
        [[nodiscard]] bool isConstantFactor() const
        {
            if (function == ALWAYS_TRUE || function == ALWAYS_FALSE)
                return false;

            return column_ranges.empty() && column_not_ranges.empty()
                && null_check_columns.empty() && not_null_check_columns.empty();
        }

        bool tryToMergeClauses(RPNElement & lhs, RPNElement & rhs);
        void finalize(const ColumnEstimators & column_estimators_, const StorageMetadataPtr & metadata);
    };
    using AtomMap = std::unordered_map<std::string, void(*)(RPNElement & out, const String & column, const Field & value)>;
    static const AtomMap atom_map;

    [[nodiscard]] UInt64 getTotalRows() const { return total_rows; }

private:
    friend class ColumnStatistics;

    /// The statistics of a column, merged from the parts into one accumulator per structure (see
    /// `ColumnStatistics::structureEquals`). Statistics of different structures cannot be merged into one object: it has
    /// one row count, and its estimates take each of its statistics to describe all of its rows. So every accumulator
    /// estimates the rows it describes, and as the accumulators describe disjoint rows, their estimates add up.
    struct ColumnEstimator
    {
        VectorWithMemoryTracking<ColumnStatisticsPtr> accumulators;
        /// See `ConditionSelectivityEstimatorBuilder::setCardinality`.
        std::optional<UInt64> external_cardinality;

        /// The accumulators whose data type is the type of the column `column_name` in `metadata`, or all of them without
        /// `metadata`; nullopt if there are none. The others are outdated (an `ALTER MODIFY COLUMN` is not materialized in
        /// their parts yet), and their rows count as rows without statistics.
        [[nodiscard]] std::optional<ColumnEstimator> selectCompatible(const StorageMetadataPtr & metadata, const String & column_name) const;

        /// The share of the rows of all accumulators, from `estimate` of the share of the rows of each one.
        template <typename EstimateOfAccumulator>
        [[nodiscard]] Selectivity addUp(EstimateOfAccumulator && estimate) const;

        [[nodiscard]] Selectivity estimateRanges(const PlainRanges & ranges) const;
        [[nodiscard]] static Selectivity estimateRanges(const ColumnStatisticsPtr & stats, const PlainRanges & ranges);
        [[nodiscard]] Float64 estimateIsNull() const;
        [[nodiscard]] Float64 estimateIsNotNull() const;

        [[nodiscard]] bool hasCardinality() const;
        /// Whether the distinct count adds up the distinct counts of several accumulators, see `estimateCardinality`.
        [[nodiscard]] bool addsUpCardinalities() const;
        [[nodiscard]] UInt64 estimateCardinality() const;

        /// NDV is clamped by the caller to the estimated row count; the value range and NULL fraction describe the selected
        /// parts regardless of the filter. `described_rows_` are the rows the statistics have to count to cover the
        /// relation, deleted rows included.
        [[nodiscard]] ColumnStats makeColumnStats(UInt64 num_distinct_values, UInt64 described_rows_) const;
    };

    RelationProfile estimateRelationProfileImpl(std::vector<RPNElement> & rpn, const StorageMetadataPtr & metadata) const;
    bool extractAtomFromTree(const StorageMetadataPtr & metadata, const RPNBuilderTreeNode & node, RPNElement & out) const;

    /// Selectivity of `column IN (set)` derived from the size of the set rather than from its contents:
    /// the share of rows inside the set's bounding range, capped by the share of distinct values the set
    /// can possibly cover. Costs one pass for the bounds and a single statistics probe, where turning the
    /// set into ranges costs a `Field` per element, a sort and one probe per element.
    [[nodiscard]] Selectivity estimateSelectivityFromSetSize(
        const StorageMetadataPtr & metadata, const String & column_name, const IColumn & set_elements,
        const DataTypePtr & set_type, bool negative) const;

    /// Decides an atom over an expression of one column other than `compared_name` from the column's bounds:
    /// sets `out` to the whole or an empty range of the column when every row or no row matches.
    bool decideByColumnBounds(const StorageMetadataPtr & metadata, const RPNBuilderTreeNode & node, const String & compared_name, RPNElement & out) const;

    [[nodiscard]] UInt64 estimateSelectivity(const RPNBuilderTreeNode & node) const;

    /// Selectivity of an equality with any of `num_values` values of `type` when no statistics can estimate it.
    /// Only a `Bool` counts the values: the default for other types is flat.
    static Float64 getEqualFactor(const DataTypePtr & type, size_t num_values = 1);

    /// Magic constants for estimating the selectivity of a condition no statistics exists.
    static constexpr Float64 default_cond_range_factor = 0.33;
    static constexpr Float64 default_cond_equal_factor = 0.01;
    static constexpr Float64 default_bool_equal_factor = 0.5;
    static constexpr Float64 default_unknown_cond_factor = 0.33;
    static constexpr Float64 default_like_factor = 0.1;
    static constexpr Float64 default_cardinality_ratio = 0.1;

    /// The rows of the relation, which selectivities are shares of: those of the parts or files, less the deleted rows
    /// that are known.
    UInt64 total_rows = 0;
    /// The rows that the column statistics have to count to cover the relation: those of the parts or files, deleted
    /// rows included, as the statistics count them. Statistics over fewer rows miss some parts or files, however many
    /// rows were deleted.
    UInt64 described_rows = 0;
    ColumnEstimators column_estimators;
};

using ConditionSelectivityEstimatorPtr = std::shared_ptr<ConditionSelectivityEstimator>;

/// `equals(x, x)` of one node whose type makes `x = x` true on every row (no NULL, NaN or composite values).
bool isAlwaysTrueEquality(const ActionsDAG::Node & node);

/// Builds an estimator for a set of data parts by merging their statistics column by column, those of the same
/// structure into one accumulator each.
/// The statistics passed in are not modified, so they may come from the statistics cache.
class ConditionSelectivityEstimatorBuilder
{
public:
    explicit ConditionSelectivityEstimatorBuilder(ContextPtr context_);
    void addStatistics(const String & column_name, const ColumnStatisticsPtr & column_stats);
    /// Adds the rows of a part or file, which its statistics count.
    void incrementRowCount(UInt64 rows);
    /// Removes deleted rows from the rows of the relation. The statistics still count them, so they are not subtracted
    /// from the rows the statistics have to cover.
    void subtractDeletedRows(UInt64 rows);
    /// See `ColumnStatistics::setCardinality`; the column must have statistics.
    void setCardinality(const String & column_name, UInt64 cardinality);
    [[nodiscard]] ConditionSelectivityEstimatorPtr getEstimator() const;

private:
    bool has_data = false;
    ConditionSelectivityEstimatorPtr estimator;
};

}
