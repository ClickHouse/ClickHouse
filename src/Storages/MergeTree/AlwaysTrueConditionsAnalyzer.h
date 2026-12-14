#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Interpreters/ActionsDAG.h>
#include <Storages/MergeTree/KeyCondition.h>

#include <memory>

namespace DB
{

class AlterConversions;
class IMergeTreeDataPart;
struct MergeTreeSettings;
using MergeTreeSettingsPtr = std::shared_ptr<const MergeTreeSettings>;
struct StorageInMemoryMetadata;
using StorageMetadataPtr = std::shared_ptr<const StorageInMemoryMetadata>;

/// Proves per part that top-level conjuncts of a filter are true for all its rows, from the ranges of the
/// partition min-max index and of the column statistics (`optimize_skip_always_true_conditions`).
/// A conjunct is a candidate when its `KeyCondition` over these columns is not relaxed, so that
/// `can_be_false = false` over the ranges of a part is a proof.
class AlwaysTrueConditionsAnalyzer
{
public:
    /// Bit `i` stands for the conjunct `i`; the conjuncts after the first 64 are never candidates.
    using Mask = UInt64;
    static constexpr size_t max_conjuncts = 64;

    /// The statistics are a source of ranges only if `use_statistics`.
    AlwaysTrueConditionsAnalyzer(
        const ActionsDAG::Node & predicate,
        const StorageMetadataPtr & metadata,
        const MergeTreeSettingsPtr & data_settings,
        const ContextPtr & context,
        bool use_statistics);

    /// The conjuncts of the `and` at the root (through aliases, nested `and`s flattened), or the root itself.
    /// The nodes are valid as long as the DAG of `predicate` is.
    const ActionsDAG::NodeRawConstPtrs & getConjuncts() const { return conjuncts; }
    Mask getCandidates() const { return candidates; }
    bool hasCandidates() const { return candidates != 0; }

    /// The conjuncts that read any of `columns` (or their subcolumns), or nullopt if one of them is not a
    /// candidate or none reads them: then the conjuncts on these columns can never be all proven.
    std::optional<Mask> getConjunctsReadingColumns(const Names & columns) const;

    /// The conjuncts proven true for all rows of `part`. Statistics are used only if `statistics_describe_read_values`,
    /// i.e. nothing changes the values of the part on read (see `statisticsDescribeReadValues`).
    Mask prove(const IMergeTreeDataPart & part, bool statistics_describe_read_values) const;

    /// Whether the statistics of a part describe the values a read returns: no on-the-fly mutation or patch applies.
    static bool statisticsDescribeReadValues(const AlterConversions & alter_conversions);

    /// The names of the conjuncts of `mask`, for logs.
    String describe(Mask mask) const;

private:
    struct KeyColumn
    {
        String name;
        DataTypePtr type;
        /// The slot in the part's min-max index of the partition key columns.
        std::optional<size_t> minmax_slot;
        bool has_statistics = false;
    };

    ActionsDAG::NodeRawConstPtrs conjuncts;
    Names conjunct_names;
    /// The input columns of each conjunct.
    VectorWithMemoryTracking<NameSet> conjunct_inputs;
    Mask candidates = 0;

    VectorWithMemoryTracking<KeyColumn> key_columns;
    DataTypes key_types;
    size_t num_minmax_columns = 0;
    bool uses_minmax = false;
    NameSet statistics_columns;

    /// The conditions of the candidates, by conjunct index.
    VectorWithMemoryTracking<std::pair<size_t, std::unique_ptr<KeyCondition>>> conditions;
};

using AlwaysTrueConditionsAnalyzerPtr = std::shared_ptr<const AlwaysTrueConditionsAnalyzer>;

}
