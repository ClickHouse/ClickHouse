#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <DataTypes/IDataType_fwd.h>
#include <base/types.h>
#include <Core/Names.h>

#include <base/defines.h>

#include <memory>
#include <mutex>
#include <optional>
#include <string_view>


namespace DB
{

class Field;
class IAST;
struct StorageID;
struct PlanIndexStat;
using PlanIndexStats = VectorWithMemoryTracking<PlanIndexStat>;
struct PlanReadTimeIndexStats;
using PlanReadTimeIndexStatsPtr = std::shared_ptr<PlanReadTimeIndexStats>;

/// One stage of the index analysis of one read from a `MergeTree` table: the primary key, the partition key,
/// the statistics, one skip index, or one of these applied while the data is read. An element of the `index_analysis`
/// column of `system.query_log`.
struct QueryLogIndexAnalysisStage
{
    enum class Type : uint8_t
    {
        MinMax = 1,
        Partition = 2,
        Statistics = 3,
        PrimaryKey = 4,
        PrimaryKeyExpand = 5,
        Skip = 6,
        CombinedSkip = 7,
        TopK = 8,
        NonIntersectingSplit = 9,
        ReadTimeSkip = 10,
        ReadTimeCombinedSkip = 11,
        RuntimeFilter = 12,
    };

    /// The same numbering as `system.processors_profile_log.plan_step`.
    UInt64 plan_step{};
    String database;
    String table;
    /// From 1, in the order the stages ran, within the read.
    UInt32 position{};
    Type type = Type::PrimaryKey;
    String index_name;
    String index_kind;
    String condition;
    VectorWithMemoryTracking<String> used_keys;
    String search_algorithm;

    UInt64 parts_before{};
    UInt64 parts_after{};
    UInt64 granules_before{};
    UInt64 granules_after{};
    std::optional<UInt64> elapsed_us;
    UInt32 threads{};

    /// The type of the `index_analysis` column: an array of named tuples with the fields above.
    static DataTypePtr getDataType();
    /// The description of the column, with the description of every field of the tuple.
    static String getDescription();
    /// The tuple of the element, in the order of `getDataType`.
    [[nodiscard]] Field toTupleField() const;
};

using QueryLogIndexAnalysis = VectorWithMemoryTracking<QueryLogIndexAnalysisStage>;

/// The elements of the `index_analysis` column of the `system.query_log` row of one query, owned by the query context
/// while the query runs.
///
/// Every read from a `MergeTree` table of the query, of its main pipeline or of a pipeline the query runs apart from it
/// (a scalar subquery, the set of an `IN` subquery), registers its analysis here when it builds its pipeline, and the
/// counters of the indexes it applies while it reads the data. The counters are read when the stages are taken, after
/// the query has finished.
///
/// A condition shows the constants of the query, possibly transformed by the analysis. It is logged only when the
/// `query` column of the row would show them too: not for a query with secret arguments or one in which
/// `query_masking_rules` matched or that has credentials in its text, as in a URL (`with_conditions`), and not for a read under a row policy, whose filter is a part of
/// the conditions of the read and is not the query's (`hide_conditions`). The numbers are logged in all cases.
/// The reads of the body of a `SQL SECURITY DEFINER` view run under a query context of their own, with no collector,
/// so they are not logged in the row of the query that reads the view.
class QueryLogIndexAnalysisCollector
{
public:
    explicit QueryLogIndexAnalysisCollector(bool with_conditions_) : with_conditions(with_conditions_) {}

    /// Whether the conditions of a query may be logged, see above.
    static bool canLogConditions(const IAST & ast, std::string_view query, const NameToNameMap & query_parameters);

    /// The stages of the index analysis of a read, as `ReadFromMergeTree::AnalysisResult::index_stats` has them.
    /// The stages that had no condition and dropped nothing are left out, and a read without any other stage has none.
    /// With `hide_conditions` the stages have no `condition` and no `used_keys`.
    void addAnalysis(UInt64 plan_step, const StorageID & storage_id, const PlanIndexStats & index_stats, bool hide_conditions);

    /// The counters of the indexes a read applies while it reads the data, which are being updated until it finishes.
    void addReadTimeStats(UInt64 plan_step, const StorageID & storage_id, PlanReadTimeIndexStatsPtr stats, bool hide_conditions);

    /// The stages of all the reads so far, ordered by the plan step.
    QueryLogIndexAnalysis take();

private:
    /// A query that runs many reads, as one with many scalar subqueries, keeps the stages of the first ones only.
    static constexpr size_t max_reads = 1024;

    struct Read
    {
        UInt64 plan_step{};
        String database;
        String table;
        QueryLogIndexAnalysis analysis;
        PlanReadTimeIndexStatsPtr read_time_stats;
        bool with_conditions = false;
    };

    const bool with_conditions;
    std::mutex mutex;
    VectorWithMemoryTracking<Read> reads TSA_GUARDED_BY(mutex);
};

}
