#pragma once

#include <base/types.h>
#include <Core/Names.h>
#include <optional>
#include <map>
#include <ctime>


namespace DB
{

/// Postpone reasons for parts that cannot be merged or mutated
namespace PostponeReasons
{
    inline constexpr auto QUORUM_NOT_REACHED = "Quorum not reached yet";
    inline constexpr auto REACH_MEMORY_LIMIT = "Reach memory limit";
    inline constexpr auto EXCEED_MAX_QUEUED_MERGES = "Exceed max queued merges";
    inline constexpr auto NO_FREE_THREADS = "No free threads in pool";
    inline constexpr auto EXCEED_MAX_PART_SIZE = "Exceed max source part size";
    inline constexpr auto HIT_MUTATION_BACKOFF = "Hit mutation backoff policy";
    inline constexpr auto PART_IS_BEING_MERGED = "Part is being merged";
    inline constexpr auto PART_IS_BEING_MUTATED = "Part is being mutated by an earlier mutation";
    inline constexpr auto VERSION_NOT_VISIBLE = "Not visible by transaction version";
    inline constexpr auto PENDING_LIGHTWEIGHT_UPDATE = "Lightweight update with a lower block number is not committed yet";
    inline constexpr auto UNREGISTERED_MUTATION = "Mutation with a lower block number is not registered yet";
    inline constexpr auto PART_NOT_CREATED_YET = "Part is not created yet, waiting for queue entry";
    inline constexpr auto PART_NOT_COMMITTED_YET = "Part is created but is not committed yet";

    /// Special key in parts_postpone_reasons map indicating the reason applies to all parts
    inline constexpr auto ALL_PARTS_KEY = "all_parts";
}

struct MergeTreeMutationStatus
{
/// NOLINTBEGIN(readability-redundant-string-init)
    String id = "";
    String command = "";
    time_t create_time = 0;
    /// Time when the mutation was completed. Zero if the mutation is not done yet or if its
    /// completion time is unknown (see the `finish_time` column description in
    /// `StorageSystemMutations`). For replicated tables the value is per-replica.
    time_t finish_time = 0;
    std::map<String, Int64> block_numbers{};

    /// Parts that are currently being mutated.
    Names parts_in_progress_names = {};

    /// Parts that should be mutated/merged or otherwise moved to Obsolete state for this mutation to complete.
    Names parts_to_do_names = {};

    /// Map of part names to reasons why they are postponed
    std::map<String, String> parts_postpone_reasons = {};

    /// If the mutation is done. Note that in case of ReplicatedMergeTree parts_to_do == 0 doesn't imply is_done == true.
    bool is_done = false;

    String latest_failed_part = "";
    time_t latest_fail_time = 0;
    String latest_fail_reason = "";
    String latest_fail_error_code_name = "";

    /// FIXME: currently unused, but would be much better to report killed mutations with this flag.
    bool is_killed = false;

    /// The number of rows affected by the command.
    UInt64 affected_rows = 0;
/// NOLINTEND(readability-redundant-string-init)
};

/// Check mutation status and throw exception in case of error during mutation
/// (latest_fail_reason not empty) or if mutation was killed (status empty
/// optional). mutation_ids passed separately, because status may be empty and
/// we can execute multiple mutations at once
void checkMutationStatus(std::optional<MergeTreeMutationStatus> & status, const std::set<String> & mutation_ids);

}
