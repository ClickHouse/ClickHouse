#pragma once

#include <Core/NamesAndAliases.h>
#include <Core/UUID.h>
#include <Interpreters/SystemLog.h>
#include <Storages/ColumnsDescription.h>
#include <Common/ProfileEvents.h>
#include <Storages/MergeTree/DataSkippingIndexStats.h>
#include <Storages/MergeTree/MergeAlgorithm.h>
#include <Storages/MergeTree/MergeTreeDataPartType.h>
#include <Storages/MergeTree/MergeType.h>


namespace DB
{

class IMergeTreeDataPart;

struct PartLogElement
{
    enum Type
    {
        NEW_PART = 1,
        MERGE_PARTS = 2,
        DOWNLOAD_PART = 3,
        REMOVE_PART = 4,
        MUTATE_PART = 5,
        MOVE_PART = 6,
        MERGE_PARTS_START = 7,
        MUTATE_PART_START = 8,
    };

    /// Copy of MergeAlgorithm since values are written to disk.
    enum PartMergeAlgorithm
    {
        UNDECIDED = 0,
        VERTICAL = 1,
        HORIZONTAL = 2,
    };

    enum MergeReasonType
    {
        /// merge_reason is relevant only for event_type = 'MERGE_PARTS', in other cases it is NOT_A_MERGE
        NOT_A_MERGE = 1,
        /// Just regular merge
        REGULAR_MERGE = 2,
        /// Merge assigned to delete rows from parts
        TTL_DELETE_MERGE = 3,
        /// Merge with recompression
        TTL_RECOMPRESS_MERGE = 4,
        /// Merge assigned to delete parts completely
        TTL_DROP_MERGE = 5,
        /// 6 is reserved for a feature implemented in the private repository (Iceberg compaction).
        /// Merge assigned to aggregate rows by a `GROUP BY` TTL
        TTL_GROUP_BY_MERGE = 7,
        /// Merge assigned to clear skip index files from parts
        TTL_CLEAR_INDEX_MERGE = 8,
    };

    String query_id;

    Type event_type = NEW_PART;
    MergeReasonType merge_reason = NOT_A_MERGE;
    PartMergeAlgorithm merge_algorithm = UNDECIDED;

    time_t event_time = 0;
    Decimal64 event_time_microseconds = 0;
    UInt64 duration_ms = 0;

    String database_name;
    String table_name;
    UUID table_uuid{UUIDHelpers::Nil};
    String part_name;
    String partition_id;
    String partition;
    String disk_name;
    String path_on_disk;
    Strings deduplication_block_ids;

    MergeTreeDataPartFormat part_format;

    /// Size of the part
    UInt64 rows = 0;

    /// Size of files in filesystem
    UInt64 bytes_compressed_on_disk = 0;

    /// Makes sense for merges and mutations.
    Strings source_part_names;
    UInt64 bytes_uncompressed = 0;
    UInt64 rows_read = 0;
    UInt64 bytes_read_uncompressed = 0;
    UInt64 peak_memory_usage = 0;

    /// Was the operation successful?
    UInt16 error = 0;
    String exception;

    /// Mutation IDs for MUTATE_PART events (array of all mutation IDs applied)
    Strings mutation_ids;

    std::optional<ProfileEvents::Counters::Snapshot> profile_counters;

    std::map<String, UInt64> projections_duration_ms;

    DataSkippingIndexWriteStatsByName data_skipping_indices_stats;

    /// Copies `stats_of_part`, the stats of the data skipping indexes that the operation wrote into `part`, and adds the sizes of the indexes.
    /// The caller takes `stats_of_part` with `IMergeTreeDataPart::extractSkipIndexWriteStats` before `SystemLog::add`
    /// and destroys them itself, so that the query or the merge that allocated them gets their memory back.
    void fillDataSkippingIndicesStats(const IMergeTreeDataPart & part, const DataSkippingIndexWriteStatsByName & stats_of_part);

    static std::string name() { return "PartLog"; }

    static MergeReasonType getMergeReasonType(MergeType merge_type);
    static PartMergeAlgorithm getMergeAlgorithm(MergeAlgorithm merge_algorithm_);

    static ColumnsDescription getColumnsDescription();
    static NamesAndAliases getNamesAndAliases();
    void appendToBlock(MutableColumns & columns) const;
};


/// Instead of typedef - to allow forward declaration.
class PartLog : public SystemLog<PartLogElement>
{
    using SystemLog<PartLogElement>::SystemLog;

    using MutableDataPartPtr = std::shared_ptr<IMergeTreeDataPart>;
    using MutableDataPartsVector = std::vector<MutableDataPartPtr>;

    using ProfileCountersSnapshotPtr = std::shared_ptr<ProfileEvents::Counters::Snapshot>;

public:
    struct PartLogEntry
    {
        std::shared_ptr<IMergeTreeDataPart> part;
        ProfileCountersSnapshotPtr profile_counters;
        UInt64 elapsed_ns;

        PartLogEntry(std::shared_ptr<IMergeTreeDataPart> part_, UInt64 elapsed_ns_)
            : part(std::move(part_)), elapsed_ns(elapsed_ns_)
        {
        }

        PartLogEntry(std::shared_ptr<IMergeTreeDataPart> part_, UInt64 elapsed_ns_, ProfileCountersSnapshotPtr profile_counters_)
            : part(std::move(part_))
            , profile_counters(std::move(profile_counters_))
            , elapsed_ns(elapsed_ns_)
        {
        }
    };

    using PartLogEntries = std::vector<PartLogEntry>;

    static PartLogEntries createPartLogEntries(const MutableDataPartsVector & parts, UInt64 elapsed_ns, ProfileCountersSnapshotPtr profile_counters = {});

    /// Add a record about creation of a new part.
    static bool addNewPart(ContextPtr context, const PartLogEntry & part,
                            Strings deduplication_block_ids,
                            const ExecutionStatus & execution_status = {});

    static bool addNewParts(ContextPtr context, const PartLogEntries & parts,
                            const ExecutionStatus & execution_status = {});

private:
    static bool addNewPartsImpl(ContextPtr context, const PartLogEntries & parts,
                                std::vector<Strings> deduplication_block_ids,
                                const ExecutionStatus & execution_status);
};

}
