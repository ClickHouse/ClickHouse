#include <Storages/MergeTree/ParallelReplicasReadingCoordinator.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <algorithm>
#include <iterator>
#include <set>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include <consistent_hashing.h>

#include <Core/ParallelReplicasProtocolDefines.h>
#include <IO/Progress.h>
#include <Storages/MergeTree/MarkRange.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Storages/MergeTree/RangesInDataPart.h>
#include <Storages/MergeTree/RequestResponse.h>
#include <base/scope_guard.h>
#include <boost/algorithm/string/split.hpp>
#include <fmt/core.h>
#include <fmt/format.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/Exception.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Common/ProfileEvents.h>
#include <Common/SipHash.h>
#include <Common/iota.h>
#include <Common/logger_useful.h>

#include <fmt/ranges.h>

using namespace DB;

namespace
{
size_t roundDownToMultiple(size_t num, size_t multiple)
{
    return (num / multiple) * multiple;
}

/// A replica returns a part with its own patch parts and on-the-fly mutations applied, so it may read a snapshot part
/// only if its overlay is known to equal the snapshot replica's
/// (replicas older than `DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_READ_OVERLAY` do not send it).
bool canReadWithSnapshotOverlay(bool snapshot_known, UInt64 snapshot_hash, bool announced_known, UInt64 announced_hash)
{
    return snapshot_known && announced_known && snapshot_hash == announced_hash;
}

size_t
takeFromRange(const MarkRange & range, size_t min_marks_per_request, size_t & current_marks_amount, RangesInDataPartDescription & result)
{
    const auto marks_needed = min_marks_per_request - current_marks_amount;
    chassert(marks_needed);
    auto range_we_take = MarkRange{range.begin, range.begin + std::min(marks_needed, range.getNumberOfMarks())};
    if (!result.ranges.empty() && result.ranges.back().end == range_we_take.begin)
        /// Can extend the previous range
        result.ranges.back().end = range_we_take.end;
    else
        result.ranges.emplace_back(range_we_take);
    current_marks_amount += range_we_take.getNumberOfMarks();
    return range_we_take.getNumberOfMarks();
}

void sortResponseRanges(RangesInDataPartsDescription & result)
{
    /// A part and a projection of it are different objects for the follower, so group by both.
    std::ranges::sort(
        result,
        [](const auto & lhs, const auto & rhs)
        { return std::tie(lhs.info, lhs.projection_name) < std::tie(rhs.info, rhs.projection_name); });

    RangesInDataPartsDescription new_result;

    /// Aggregate ranges for each part within a single entry
    for (auto & ranges_in_part : result)
    {
        if (new_result.empty() || new_result.back().info != ranges_in_part.info
            || new_result.back().projection_name != ranges_in_part.projection_name)
            new_result.push_back(
                RangesInDataPartDescription{.info = ranges_in_part.info, .projection_name = ranges_in_part.projection_name,
                                             .min_marks_per_task = ranges_in_part.min_marks_per_task});

        new_result.back().ranges.insert(
            new_result.back().ranges.end(),
            std::make_move_iterator(ranges_in_part.ranges.begin()),
            std::make_move_iterator(ranges_in_part.ranges.end()));
        ranges_in_part.ranges.clear();
    }

    /// Sort ranges for each part
    for (auto & ranges_in_part : new_result)
        std::sort(ranges_in_part.ranges.begin(), ranges_in_part.ranges.end());

    result = std::move(new_result);
}
}

namespace ProfileEvents
{
extern const Event ParallelReplicasHandleRequestMicroseconds;
extern const Event ParallelReplicasHandleAnnouncementMicroseconds;

extern const Event ParallelReplicasStealingByHashMicroseconds;
extern const Event ParallelReplicasProcessingPartsMicroseconds;
extern const Event ParallelReplicasStealingLeftoversMicroseconds;
extern const Event ParallelReplicasCollectingOwnedSegmentsMicroseconds;

extern const Event ParallelReplicasReadAssignedMarks;
extern const Event ParallelReplicasReadUnassignedMarks;
extern const Event ParallelReplicasReadAssignedForStealingMarks;

extern const Event ParallelReplicasUsedCount;
extern const Event ParallelReplicasUnavailableCount;

extern const Event ParallelReplicasQueryCount;
extern const Event ParallelReplicasNumRequests;
}

namespace DB
{
struct Part
{
    mutable RangesInDataPartDescription description;
    // FIXME: This is needed to put this struct in set
    // and modify through iterator
    mutable SetWithMemoryTracking<size_t> replicas;

    /// Total mark count of the underlying part on the first announcing replica's local disk
    /// (snapshotted from `description.total_marks_in_part` at first insertion). This describes
    /// the part itself, NOT the analyzed `description.ranges`, so it is invariant across
    /// replicas that share the same underlying data and unaffected by per-replica PK or
    /// skip-index analysis. `description.ranges` cannot be used for cross-replica divergence
    /// checks because it (a) reflects only the analyzed subset, which legitimately differs
    /// between replicas, and (b) is consumed in place by `handleRequest` as ranges are
    /// dispatched. A value of `0` means the first replica spoke an older protocol that did not
    /// carry the field; the coordinator skips divergence validation in that case to preserve
    /// mixed-version compatibility.
    size_t initial_total_marks_in_part = 0;

    /// Content fingerprint of the underlying part on the first announcing replica's local disk
    /// (snapshotted from `description.part_checksum_*` at first insertion). The two halves
    /// together hold a hash of the uncompressed contents of the part's data files
    /// (`computeTotalChecksumDataOnly`), which is therefore identical across replicas that share
    /// the same data. Two replicas that hold genuinely different parts which happen to share
    /// a name produce different fingerprints, so the coordinator can reject that case even when
    /// `total_marks_in_part` happens to coincide. A value of `(0, 0)` means the field was unset
    /// (older protocol replica or part with no loaded checksums); the coordinator skips
    /// fingerprint validation and falls back to `initial_total_marks_in_part` in that case.
    UInt64 initial_part_checksum_low64 = 0;
    UInt64 initial_part_checksum_high64 = 0;

    /// Whether the first announcing replica's table guarantees that a part name identifies the
    /// same content on every cluster member (snapshotted from `description.part_name_identity` at
    /// first insertion). For `NodeLocal` data a missing fingerprint makes same-named parts
    /// unverifiable, so the coordinator fails closed; for `ClusterWide` data the engine's contract
    /// makes same-named parts safe to merge even without a
    /// fingerprint. `Unknown` means the first replica spoke an older protocol that did not carry
    /// the field.
    RangesInDataPartDescription::PartNameIdentity initial_part_name_identity
        = RangesInDataPartDescription::PartNameIdentity::Unknown;

    /// A part and a projection of it are different objects (the coordinator, the followers and
    /// `getPartOrProjectionName` all tell them apart), so order by both.
    bool operator<(const Part & rhs) const
    {
        return std::tie(description.info, description.projection_name)
            < std::tie(rhs.description.info, rhs.description.projection_name);
    }
};
}

template <>
struct fmt::formatter<DB::Part>
{
    static constexpr auto parse(format_parse_context & ctx) { return ctx.begin(); }

    template <typename FormatContext>
    auto format(const DB::Part & part, FormatContext & ctx) const
    {
        return fmt::format_to(ctx.out(), "{} in replicas [{}]", part.description.describe(), fmt::join(part.replicas, ", "));
    }
};

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int LOGICAL_ERROR;
extern const int ALL_CONNECTION_TRIES_FAILED;
}

namespace
{

/// Returns true when an announcement describes the same underlying part as the first replica's
/// initial snapshot.
///
/// Identity check, in priority order:
///
///   1. **Content fingerprint** — `(part_checksum_low64, part_checksum_high64)`, a hash of the
///      uncompressed contents of the part's data files (`computeTotalChecksumDataOnly`) and of the
///      number of rows in every mark. The fingerprint is computed over
///      the part's data and is therefore the strongest available cross-replica identity, while
///      tolerating codec or server-version differences in how the same data was written (except
///      in a compact part of a non-replicated table, see `getContentFingerprint`). Two
///      replicas that hold the same part agree on the fingerprint; two
///      replicas that hold genuinely different parts produce different fingerprints even when
///      `total_marks_in_part` happens to coincide (for example, two non-replicated `MergeTree`
///      instances that each created a part named `all_1_1_0` from independent local inserts).
///      When both sides carry a non-zero fingerprint, mismatch means divergent underlying data.
///
///   2. **Fail closed on node-local data** — when either side's fingerprint is unset
///      (older protocol replica that predates
///      `DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_PART_FINGERPRINT`, or part whose checksums were
///      not loaded) and either side reports `NodeLocal` part names, the announcement is rejected:
///      without a fingerprint there is no way to verify that two same-named node-local parts
///      hold the same data, and merging them blindly could return incorrect results.
///
///   3. **Total mark count** — fallback used when the fingerprint is unset and no side reports
///      `NodeLocal` part names (a replicated engine guarantees
///      part-name/content identity, so the weaker check is safe there and mixed-version clusters
///      keep working). Catches the common AST-fuzzer shape where mark counts diverge.
///
/// We deliberately do NOT compare `description.rows`, `description.ranges`, `getLastMark`, or
/// any other analyzed-view field because:
///
///   * Per-replica PK and skip-index analysis can legitimately select different mark subsets
///     from the same underlying part (for example, when local statistics differ); two such
///     announcements describe the same data even though their analyzed views diverge.
///
///   * `description.ranges` is consumed in place by `handleRequest` as ranges are dispatched
///     (`pop_front`, `pop_back`, `range.begin += taken`), so it shrinks below its original
///     layout between announcements.
///
/// A mismatch in fingerprint (or in mark count, when fingerprint is unset) signals that the
/// replicas hold genuinely different underlying parts. Merging them would later let the
/// coordinator dispatch a range from the first replica's snapshot to a replica whose underlying
/// data does not contain it, hitting `MergeTreeIndexGranularityConstant::getMarkRows` or
/// returning incorrect results.
bool sameLocalLayout(const Part & known, const RangesInDataPartDescription & announced)
{
    const bool known_has_fingerprint
        = known.initial_part_checksum_low64 != 0 || known.initial_part_checksum_high64 != 0;
    const bool announced_has_fingerprint
        = announced.part_checksum_low64 != 0 || announced.part_checksum_high64 != 0;

    if (known_has_fingerprint && announced_has_fingerprint)
        return known.initial_part_checksum_low64 == announced.part_checksum_low64
            && known.initial_part_checksum_high64 == announced.part_checksum_high64;

    /// Fingerprint is unset on at least one side. If either side reports `NodeLocal` part names,
    /// same-named parts are not guaranteed to hold the same data (block numbers come from a
    /// node-local counter) and there is no content identity to verify, so fail closed instead of
    /// weakening the check: a fail-open fallback would let two divergent same-named parts merge
    /// whenever their mark counts happen to coincide, and ranges from the first replica's
    /// snapshot could then be dispatched against the second replica's different data, returning
    /// incorrect results. For `ClusterWide` part names a part name implies identical content (by
    /// the engine's contract), so the fallback below stays safe there (this keeps mixed-version clusters working during
    /// rolling upgrades).
    using PartNameIdentity = RangesInDataPartDescription::PartNameIdentity;
    if (known.initial_part_name_identity == PartNameIdentity::NodeLocal
        || announced.part_name_identity == PartNameIdentity::NodeLocal)
        return false;

    /// Both sides guarantee cluster-wide part names or predate the fingerprint protocol version. Fall back
    /// to the cheaper mark-count check, which still catches divergent underlying parts whose mark
    /// counts disagree. Skip the check when either side's mark count is unset (older protocol or
    /// coordinator-internal queue entry).
    if (known.initial_total_marks_in_part == 0 || announced.total_marks_in_part == 0)
        return true;
    return known.initial_total_marks_in_part == announced.total_marks_in_part;
}

[[noreturn]] void throwDivergentLocalPart(
    size_t replica_num,
    const RangesInDataPartDescription & announced,
    const Part & known)
{
    const bool known_has_fingerprint
        = known.initial_part_checksum_low64 != 0 || known.initial_part_checksum_high64 != 0;
    const bool announced_has_fingerprint
        = announced.part_checksum_low64 != 0 || announced.part_checksum_high64 != 0;

    const bool fingerprints_differ = known.initial_part_checksum_low64 != announced.part_checksum_low64
        || known.initial_part_checksum_high64 != announced.part_checksum_high64;

    if (known_has_fingerprint && announced_has_fingerprint && fingerprints_differ)
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Replica {} announced part {} with content fingerprint {:016x}{:016x}, but an earlier "
            "replica announced a same-named part with fingerprint {:016x}{:016x}. Parallel replicas "
            "requires consistent data across cluster members. Use ReplicatedMergeTree or disable "
            "parallel_replicas_for_non_replicated_merge_tree.",
            replica_num,
            announced.info.getPartNameV1(),
            announced.part_checksum_high64,
            announced.part_checksum_low64,
            known.initial_part_checksum_high64,
            known.initial_part_checksum_low64);
    }

    using PartNameIdentity = RangesInDataPartDescription::PartNameIdentity;
    if ((!known_has_fingerprint || !announced_has_fingerprint)
        && (known.initial_part_name_identity == PartNameIdentity::NodeLocal
            || announced.part_name_identity == PartNameIdentity::NodeLocal))
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Replica {} announced part {} of a non-replicated MergeTree table on node-local "
            "storage, but the content fingerprint needed to verify that it matches the same-named "
            "part announced by an earlier replica is unavailable (a replica runs an older server "
            "version or the part's checksums are not loaded). Same-named parts of such tables may "
            "hold different data, so the query is rejected instead of risking incorrect results. "
            "Upgrade all replicas, use ReplicatedMergeTree, or disable "
            "parallel_replicas_for_non_replicated_merge_tree.",
            replica_num,
            announced.info.getPartNameV1());
    }

    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "Replica {} announced part {} with {} marks in the underlying part, but an earlier "
        "replica announced a same-named part with {} marks. Parallel replicas requires "
        "consistent data across cluster members. Use ReplicatedMergeTree or disable "
        "parallel_replicas_for_non_replicated_merge_tree.",
        replica_num,
        announced.info.getPartNameV1(),
        announced.total_marks_in_part,
        known.initial_total_marks_in_part);
}

/// Snapshots the immutable underlying-part fields from an announced part. Call this exactly once
/// per part, at the time of first insertion into `all_parts_to_read`, so the snapshot reflects
/// the announcing replica's view of the on-disk part (before any range dispatch consumes
/// `description.ranges`).
void captureInitialLayout(Part & p)
{
    p.initial_total_marks_in_part = p.description.total_marks_in_part;
    p.initial_part_checksum_low64 = p.description.part_checksum_low64;
    p.initial_part_checksum_high64 = p.description.part_checksum_high64;
    p.initial_part_name_identity = p.description.part_name_identity;
}

}

class ParallelReplicasReadingCoordinator::ImplInterface
{
public:
    struct Stat
    {
        size_t number_of_requests{0};
        size_t sum_marks{0};

        /// Marks assigned to the given replica by consistent hash
        size_t assigned_to_me = 0;
        /// Marks stolen from other replicas
        size_t stolen_unassigned = 0;

        /// Stolen marks that were assigned for stealing to the given replica by hash. Makes sense only for DefaultCoordinator
        size_t stolen_by_hash = 0;

        bool is_unavailable{false};
    };
    using Stats = std::vector<Stat>;
    static String toString(Stats stats)
    {
        String result = "Statistics: ";
        std::vector<String> stats_by_replica;
        stats_by_replica.reserve(stats.size());
        for (size_t i = 0; i < stats.size(); ++i)
            stats_by_replica.push_back(fmt::format(
                "replica {}{} - {{requests: {} marks: {} assigned_to_me: {} stolen_by_hash: {} stolen_unassigned: {}}}",
                i,
                stats[i].is_unavailable ? " is unavailable" : "",
                stats[i].number_of_requests,
                stats[i].sum_marks,
                stats[i].assigned_to_me,
                stats[i].stolen_by_hash,
                stats[i].stolen_unassigned));
        result += fmt::format("{}", fmt::join(stats_by_replica, "; "));
        return result;
    }

    Stats stats;
    const size_t replicas_count{0};
    const CoordinationMode mode;
    const String stream_id;
    size_t unavailable_replicas_count{0};
    size_t received_initial_requests{0};

    /// Total number of marks a replica wants per coordinator request, announced once by the first replica.
    size_t announced_min_marks_per_request{0};

    ProgressCallback progress_callback;

    struct ReplicaStatus
    {
        bool is_finished{false};
        bool is_announcement_received{false};
    };
    std::vector<ReplicaStatus> replica_status;

    ImplInterface(size_t replicas_count_, CoordinationMode mode_, const String & stream_id_ = {})
        : stats{replicas_count_}
        , replicas_count(replicas_count_)
        , mode(mode_)
        , stream_id(stream_id_)
        , replica_status(replicas_count_)
    {
    }

    virtual ~ImplInterface() = default;
    ImplInterface(const ImplInterface &) = delete;

    [[nodiscard]] CoordinationMode getCoordinationMode() const { return mode; }

    virtual ParallelReadResponse handleRequest(ParallelReadRequest request) = 0;
    virtual void doHandleInitialAllRangesAnnouncement(InitialAllRangesAnnouncement announcement) = 0;
    virtual void markReplicaAsUnavailable(size_t replica_number) = 0;
    [[nodiscard]] virtual bool isReadingCompleted() const = 0;

    /// Cheap hint used to avoid calling `isReadingCompleted`, which is O(parts x ranges), on every
    /// response. `isReadingCompleted` stays the authority, so neither answer can be unsafe: a
    /// spurious `false` only costs one exact scan, and a spurious `true` only misses an early
    /// release and falls back to the previous behaviour. The default is deliberately the latter.
    [[nodiscard]] virtual bool mayHaveUnassignedRanges() const { return true; }
    [[nodiscard]] virtual bool initializedWithEmptyRanges() const = 0;
    /// The working set of parts for this stream — what the coordinator will actually serve in
    /// handleRequest. Captured from the first announcement (in the snapshot-pinned topology that
    /// is the initiator's own pre-split parts list, so this is exactly the per-split assignment)
    /// and echoed back to followers as the authoritative set they should construct sources for.
    [[nodiscard]] virtual RangesInDataPartsDescription getRegisteredParts() const = 0;

    void handleInitialAllRangesAnnouncement(InitialAllRangesAnnouncement announcement)
    {
        ++received_initial_requests;
        if (received_initial_requests > replicas_count)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "Initiator received more initial requests than there are replicas: replica_num={}", announcement.replica_num);

        if (replica_status[announcement.replica_num].is_announcement_received)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Duplicate announcement received for replica number {}", announcement.replica_num);

        replica_status[announcement.replica_num].is_announcement_received = true;

        /// Use `min_marks_per_request` from the first announcement (the local replica that did PK analysis).
        /// Old replicas (protocol < DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_MIN_MARKS_PER_TASK) don't send
        /// this field — the coordinator will fall back to per-request values.
        if (announced_min_marks_per_request == 0 && announcement.min_marks_per_request > 0)
            announced_min_marks_per_request = announcement.min_marks_per_request;

        doHandleInitialAllRangesAnnouncement(std::move(announcement));
    }

    void setProgressCallback(ProgressCallback callback) { progress_callback = std::move(callback); }
};

using Parts = std::set<Part>;
using PartRefs = std::deque<Parts::iterator>;


/// This coordinator relies heavily on the fact that we work with a single shard,
/// i.e. the difference in parts contained in each replica's snapshot is rather negligible (it is only recently inserted or merged parts).
/// So the guarantees we provide here are basically the same as with single-node reading: we will read from parts as their were seen by some node at the moment when query started.
///
/// Knowing that almost each part could be read by each node, we suppose ranges of each part to be available to all the replicas and thus distribute them evenly between them
/// (of course we still check if replica has access to the given part before scheduling a reading from it).
///
/// Of course we want to distribute marks evenly. Looks like it is better to split parts into reasonably small segments of equal size
/// (something between 16 and 128 granules i.e. ~100K and ~1M rows should work).
/// This approach seems to work ok for all three main cases: full scan, reading random sub-ranges and reading only {pre,suf}-fix of parts.
/// Also we could expect that more granular division will make distribution more even up to a certain point.
class DefaultCoordinator : public ParallelReplicasReadingCoordinator::ImplInterface
{
public:
    DefaultCoordinator(size_t replicas_count_, CoordinationMode mode_, const String & stream_id_ = {})
        : ParallelReplicasReadingCoordinator::ImplInterface(replicas_count_, mode_, stream_id_)
        , log(getLogger(stream_id_.empty() ? "DefaultCoordinator" : fmt::format("DefaultCoordinator({})", stream_id_)))
        , distribution_by_hash_queue(replicas_count_)
    {
    }

    ~DefaultCoordinator() override;

    ParallelReadResponse handleRequest(ParallelReadRequest request) override;

    void doHandleInitialAllRangesAnnouncement(InitialAllRangesAnnouncement announcement) override;

    void markReplicaAsUnavailable(size_t replica_number) override;

    [[nodiscard]] bool isReadingCompleted() const override;

    [[nodiscard]] bool mayHaveUnassignedRanges() const override { return !state_initialized || assigned_marks < total_marks; }

    [[nodiscard]] bool initializedWithEmptyRanges() const override { return state_initialized && all_parts_to_read.empty(); }

    [[nodiscard]] RangesInDataPartsDescription getRegisteredParts() const override
    {
        RangesInDataPartsDescription result;
        for (const auto & part : all_parts_to_read)
            result.push_back(part.description);
        return result;
    }

private:
    /// This many granules will represent a single segment of marks that will be assigned to a replica
    size_t mark_segment_size{0};

    bool state_initialized{false};
    size_t finished_replicas{0};

    /// Marks in the working set, and how many of them have been handed out. Only used by
    /// `mayHaveUnassignedRanges` to avoid the exact scan; under-counting `assigned_marks` merely
    /// delays the exact check, it cannot make it be skipped while ranges remain.
    size_t total_marks{0};
    size_t assigned_marks{0};

    LoggerPtr log;

    /// Workflow of a segment:
    /// 0. `all_parts_to_read` contains all the parts and thus all the segments initially present there (virtually)
    /// 1. when we traverse `all_parts_to_read` in selectPartsAndRanges() we either:
    ///     * take this segment into output
    ///     * put this segment into `distribution_by_hash_queue` for its owner if it's available and can read from it
    ///     * otherwise put this segment into `distribution_by_hash_queue` for its stealer_by_hash if it's available and can read from it
    ///     * otherwise put this segment into `ranges_for_stealing_queue`
    /// 2. when we traverse `distribution_by_hash_queue` in `selectPartsAndRanges` we either:
    ///     * take this segment into output
    ///     * otherwise put this segment into `distribution_by_hash_queue` for its stealer_by_hash if it's available and can read from it
    ///     * otherwise put this segment into `ranges_for_stealing_queue`
    /// 3. when we figuring out that some replica is unavailable we move all segments from its `distribution_by_hash_queue` to their stealers by hash or to `ranges_for_stealing_queue`
    /// 4. when we get the announcement from a replica we move all segments it cannot read to their stealers by hash or to `ranges_for_stealing_queue`
    ///
    /// So, segments always move in one direction down this path (possibly skipping some stops):
    /// `all_parts_to_read` -> `distribution_by_hash_queue[owner]` -> `distribution_by_hash_queue[stealer_by_hash]` -> `ranges_for_stealing_queue`

    /// We take the set of parts announced by this replica as the working set for the whole query.
    /// For this replica we know for sure that
    ///     1. it sees all the parts from this set
    ///     2. it was available in the beginning of execution (since we got announcement), so if it will become unavailable at some point - query will be failed with exception.
    ///        this means that we can delegate reading of all leftover segments (i.e. segments that were not read by their owner or stealer by hash) to this node
    size_t source_replica_for_parts_snapshot{0};

    /// Parts view from the first announcement we received
    std::vector<Part> all_parts_to_read;

    /// Index into `all_parts_to_read` keyed by `getPartOrProjectionName()`. Built once at snapshot
    /// initialization (after `all_parts_to_read` is sorted into its final order) and read-only
    /// afterward; `all_parts_to_read` is not mutated past initialization in this coordinator. Lets
    /// the post-snapshot divergence-validation path look up the matching `Part` in O(1) instead of
    /// scanning `all_parts_to_read` linearly per announced part.
    std::unordered_map<std::string, size_t> part_index_by_name;

    std::unordered_map<std::string, std::unordered_set<size_t>> part_visibility; /// part_name -> set of replicas announced that part

    /// Read overlay hashes of the snapshot parts; a missing entry means 0.
    bool snapshot_read_overlay_known{false};
    UnorderedMapWithMemoryTracking<std::string, UInt64> snapshot_read_overlay_hashes;

    /// We order parts from biggest (= oldest) to newest and steal from newest. Because we assume
    /// that they're gonna be merged soon anyway and for them we should already expect worse cache hit.
    struct BiggerPartsFirst
    {
        bool operator()(const auto & lhs, const auto & rhs) const { return lhs.info.getBlocksCount() > rhs.info.getBlocksCount(); }
    };

    /// We don't precalculate the whole assignment for each node at the start.
    /// When replica asks coordinator for a new portion of data to read, it traverses `all_parts_to_read` to find ranges relevant to this replica (by consistent hash).
    /// Many hashes are being calculated during this process and just to not loose this time we save the information about all these ranges
    /// observed along the way to what node they belong to.
    /// Ranges in this queue might belong to a part that the given replica cannot read from - the corresponding check happens later.
    /// TODO: consider making it bounded in size
    std::vector<std::multiset<RangesInDataPartDescription, BiggerPartsFirst>> distribution_by_hash_queue;

    /// For some ranges their owner and stealer (by consistent hash) cannot read from the given part at all. So this range have to be stolen anyway.
    /// TODO: consider making it bounded in size
    RangesInDataPartsDescription ranges_for_stealing_queue;

    /// We take only first replica's set of parts as the whole working set for this query.
    /// For other replicas we'll just discard parts that they know, but that weren't present in the first request we received.
    /// The second and all subsequent announcements needed only to understand if we can schedule reading from the given part to the given replica.
    void initializeReadingState(InitialAllRangesAnnouncement announcement);

    void updateQueryProgress();

    enum class ScanMode : uint8_t
    {
        /// Main working set for the replica
        TakeWhatsMineByHash,
        /// We need to steal to optimize tail latency, let's do it by hash nevertheless
        TakeWhatsMineForStealing,
        /// All bets are off, we need to steal "for correctness" - to not leave any segments unread
        TakeEverythingAvailable
    };

    void selectPartsAndRanges(
        size_t replica_num,
        ScanMode scan_mode,
        size_t min_marks_per_request,
        size_t & current_marks_amount,
        RangesInDataPartsDescription & description);

    [[nodiscard]] size_t computeConsistentHash(const std::string & part_name, size_t segment_begin, ScanMode scan_mode) const;
    /// The replica allowed to steal the segment from its owner: one of the other replicas, so that a slow owner
    /// cannot keep its segments to itself. Equals the owner only when there is a single replica.
    [[nodiscard]] size_t computeStealer(const std::string & part_name, size_t segment_begin) const;

    void tryToTakeFromDistributionQueue(
        size_t replica_num, size_t min_marks_per_request, size_t & current_marks_amount, RangesInDataPartsDescription & description);

    void tryToStealFromQueues(
        size_t replica_num,
        ScanMode scan_mode,
        size_t min_marks_per_request,
        size_t & current_marks_amount,
        RangesInDataPartsDescription & description);

    void tryToStealFromQueue(
        auto & queue,
        ssize_t owner, /// In case `queue` is `distribution_by_hash_queue[replica]`
        size_t replica_num,
        ScanMode scan_mode,
        size_t min_marks_per_request,
        size_t & current_marks_amount,
        RangesInDataPartsDescription & description);

    void processPartsFurther(
        size_t replica_num,
        ScanMode scan_mode,
        size_t min_marks_per_request,
        size_t & current_marks_amount,
        RangesInDataPartsDescription & description);

    [[nodiscard]] bool possiblyCanReadPart(size_t replica, const RangesInDataPartDescription & description) const;
    void enqueueSegment(const RangesInDataPartDescription & description, const MarkRange & segment, size_t owner);
    void enqueueToStealerOrStealingQueue(const RangesInDataPartDescription & description, const MarkRange & segment);
};


DefaultCoordinator::~DefaultCoordinator()
{
    try
    {
        LOG_TRACE(log, "Coordination done: {}", toString(stats));
    }
    catch (...)
    {
        tryLogCurrentException(log);
    }
}

void DefaultCoordinator::initializeReadingState(InitialAllRangesAnnouncement announcement)
{
    const bool announced_read_overlay_known = announcement.replica_protocol_version >= DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_READ_OVERLAY;
    size_t skipped_parts = 0;
    String skipped_part_example;

    for (const auto & part : announcement.description)
    {
        if (state_initialized)
        {
            auto it = snapshot_read_overlay_hashes.find(part.getPartOrProjectionName());
            const UInt64 snapshot_hash = it == snapshot_read_overlay_hashes.end() ? 0 : it->second;
            if (!canReadWithSnapshotOverlay(
                    snapshot_read_overlay_known, snapshot_hash, announced_read_overlay_known, part.read_overlay_hash))
            {
                if (skipped_parts == 0)
                    skipped_part_example = part.getPartOrProjectionName();
                ++skipped_parts;
                continue;
            }
        }

        /// We don't really care here if this part will be included into the working set or not
        part_visibility[part.getPartOrProjectionName()].insert(announcement.replica_num);
    }

    if (skipped_parts)
        LOG_DEBUG(log, "Replica {} will not read {} parts (e.g. {}): its patch parts or on-the-fly mutations for them "
                  "differ from the snapshot replica or are unknown", announcement.replica_num, skipped_parts, skipped_part_example);

    /// Reject same-named parts whose underlying total mark count differs from the snapshot taken
    /// at first announcement. We compare `Part::initial_total_marks_in_part` (sourced from the
    /// part's `index_granularity` and therefore invariant across replicas with the same on-disk
    /// data) rather than analyzed-view fields like `description.rows` or `description.ranges`,
    /// because per-replica PK and skip-index analysis legitimately produces different analyzed
    /// views from the same underlying part. See `sameLocalLayout` for the full rationale.
    ///
    /// `part_index_by_name` was built once at snapshot initialization, so lookups are O(1) per
    /// announced part. This avoids the O(parts^2) linear scan that would otherwise dominate
    /// startup latency on large scans with many parts and many replicas.
    if (state_initialized)
    {
        for (const auto & part : announcement.description)
        {
            const auto known_idx_it = part_index_by_name.find(part.getPartOrProjectionName());
            if (known_idx_it == part_index_by_name.end())
                continue;

            const Part & known = all_parts_to_read[known_idx_it->second];
            if (!sameLocalLayout(known, part))
                throwDivergentLocalPart(announcement.replica_num, part, known);
        }
        return;
    }

    snapshot_read_overlay_known = announced_read_overlay_known;
    for (const auto & part : announcement.description)
        if (part.read_overlay_hash != 0)
            snapshot_read_overlay_hashes.emplace(part.getPartOrProjectionName(), part.read_overlay_hash);

    {
        /// To speedup search for adjacent parts
        Parts known_parts(all_parts_to_read.begin(), all_parts_to_read.end());

        for (auto && part : announcement.description)
        {
            auto intersecting_it = known_parts.lower_bound(Part{.description = part, .replicas = {}});

            if (intersecting_it != known_parts.end() && !intersecting_it->description.info.isDisjoint(part.info))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Intersecting parts found in announcement");

            known_parts.emplace(Part{.description = part, .replicas = {}});
            Part stored{.description = std::move(part), .replicas = {announcement.replica_num}};
            captureInitialLayout(stored);
            all_parts_to_read.push_back(std::move(stored));
        }
    }

    std::ranges::sort(
        all_parts_to_read, [](const Part & lhs, const Part & rhs) { return BiggerPartsFirst()(lhs.description, rhs.description); });

    /// `all_parts_to_read` is final from this point on (no `push_back`, no `erase`, no reorder).
    /// Build the lookup index so post-snapshot announcements can validate divergence in O(1).
    part_index_by_name.reserve(all_parts_to_read.size());
    for (size_t i = 0; i < all_parts_to_read.size(); ++i)
        part_index_by_name.emplace(all_parts_to_read[i].description.getPartOrProjectionName(), i);

    total_marks = 0;
    for (const auto & part : all_parts_to_read)
        for (const auto & range : part.description.ranges)
            total_marks += range.getNumberOfMarks();


    state_initialized = true;
    source_replica_for_parts_snapshot = announcement.replica_num;

    mark_segment_size = announcement.mark_segment_size;
    if (mark_segment_size == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Zero value provided for `mark_segment_size`");

    LOG_TRACE(log, "Reading state is fully initialized: {} parts, {} marks, mark_segment_size: {}, min_marks_per_request: {}",
              all_parts_to_read.size(), total_marks, mark_segment_size, announced_min_marks_per_request);

    static constexpr size_t max_parts_to_log = 100;
    if (all_parts_to_read.size() <= max_parts_to_log)
        LOG_TEST(log, "Reading state: {}", fmt::join(all_parts_to_read, "; "));
    else
        LOG_TEST(log, "Reading state: {} and {} more parts",
                 fmt::join(all_parts_to_read.begin(), all_parts_to_read.begin() + max_parts_to_log, "; "),
                 all_parts_to_read.size() - max_parts_to_log);
}

void DefaultCoordinator::markReplicaAsUnavailable(size_t replica_number)
{
    chassert(replica_number < replicas_count);

    if (stats[replica_number].is_unavailable)
        return;

    LOG_DEBUG(log, "Replica number {} is unavailable", replica_number);

    stats[replica_number].is_unavailable = true;
    ++unavailable_replicas_count;

    for (const auto & segment : distribution_by_hash_queue[replica_number])
    {
        if (segment.ranges.empty())
            continue;

        chassert(segment.ranges.size() == 1);
        enqueueToStealerOrStealingQueue(segment, segment.ranges.front());
    }
    distribution_by_hash_queue[replica_number].clear();
}

void DefaultCoordinator::updateQueryProgress()
{
    // Update progress with total rows
    if (progress_callback)
    {
        size_t total_rows_to_read = 0;
        for (const auto & part : all_parts_to_read)
            total_rows_to_read += part.description.rows;

        Progress progress;
        progress.total_rows_to_read = total_rows_to_read;
        progress_callback(progress);

        LOG_TRACE(log, "Total rows to read: {}", total_rows_to_read);
    }
}

void DefaultCoordinator::doHandleInitialAllRangesAnnouncement(InitialAllRangesAnnouncement announcement)
{
    LOG_TRACE(log, "Initial request: {}", announcement.describe());
    LOG_TEST(log, "Initial request ranges: {}", announcement.description.describe());

    const auto replica_num = announcement.replica_num;

    if (replica_num >= stats.size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Replica number ({}) is bigger than total replicas count ({})", replica_num, stats.size());

    initializeReadingState(std::move(announcement));

    ++stats[replica_num].number_of_requests;

    LOG_TRACE(log, "Received initial requests: {} Replicas count: {}", received_initial_requests, replicas_count);

    /// Update total rows to read as soon as snapshot is initialized
    if (received_initial_requests == 1)
        updateQueryProgress();

    /// Sift the queue to move out all invisible segments
    for (auto segment_it = distribution_by_hash_queue[replica_num].begin(); segment_it != distribution_by_hash_queue[replica_num].end();)
    {
        if (!part_visibility[segment_it->getPartOrProjectionName()].contains(replica_num))
        {
            chassert(segment_it->ranges.size() == 1);
            enqueueToStealerOrStealingQueue(*segment_it, segment_it->ranges.front());
            segment_it = distribution_by_hash_queue[replica_num].erase(segment_it);
        }
        else
        {
            ++segment_it;
        }
    }
}

void DefaultCoordinator::tryToTakeFromDistributionQueue(
    size_t replica_num, size_t min_marks_per_request, size_t & current_marks_amount, RangesInDataPartsDescription & description)
{
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::ParallelReplicasCollectingOwnedSegmentsMicroseconds);

    auto & distribution_queue = distribution_by_hash_queue[replica_num];
    auto replica_can_read_part = [&](auto replica, const auto & part) { return part_visibility[part.getPartOrProjectionName()].contains(replica); };

    RangesInDataPartDescription result;

    while (!distribution_queue.empty() && current_marks_amount < min_marks_per_request)
    {
        if (result.ranges.empty() || distribution_queue.begin()->info != result.info
            || distribution_queue.begin()->projection_name != result.projection_name)
        {
            if (!result.ranges.empty())
                /// We're switching to a different part, so have to save currently accumulated ranges
                description.push_back(result);
            const auto & first_element = distribution_queue.begin();
            result = {.info = first_element->info, .projection_name = first_element->projection_name, .min_marks_per_task = first_element->min_marks_per_task};
        }

        /// NOTE: this works because ranges are not considered by the comparator
        auto & part_ranges = const_cast<RangesInDataPartDescription &>(*distribution_queue.begin());
        chassert(part_ranges.ranges.size() == 1);
        auto & range = part_ranges.ranges.front();

        if (replica_can_read_part(replica_num, part_ranges))
        {
            if (auto taken = takeFromRange(range, min_marks_per_request, current_marks_amount, result); taken == range.getNumberOfMarks())
                distribution_queue.erase(distribution_queue.begin());
            else
            {
                range.begin += taken;
                break;
            }
        }
        else
        {
            /// It might be that `replica_num` is the stealer by hash itself - no problem,
            /// we'll just have a redundant hash computation inside this function
            enqueueToStealerOrStealingQueue(part_ranges, range);
            distribution_queue.erase(distribution_queue.begin());
        }
    }

    if (!result.ranges.empty())
        description.push_back(result);
}

void DefaultCoordinator::tryToStealFromQueues(
    size_t replica_num,
    ScanMode scan_mode,
    size_t min_marks_per_request,
    size_t & current_marks_amount,
    RangesInDataPartsDescription & description)
{
    auto steal_from_other_replicas = [&]()
    {
        /// Try to steal from other replicas starting from replicas with longest queues
        std::vector<size_t> order(replicas_count);
        iota(order.data(), order.size(), size_t{0});
        std::ranges::sort(
            order, [&](auto lhs, auto rhs) { return distribution_by_hash_queue[lhs].size() > distribution_by_hash_queue[rhs].size(); });

        for (auto replica : order)
            tryToStealFromQueue(
                distribution_by_hash_queue[replica],
                replica,
                replica_num,
                scan_mode,
                min_marks_per_request,
                current_marks_amount,
                description);
    };

    if (scan_mode == ScanMode::TakeWhatsMineForStealing)
    {
        ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::ParallelReplicasStealingByHashMicroseconds);
        steal_from_other_replicas();
    }
    else
    {
        ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::ParallelReplicasStealingLeftoversMicroseconds);
        /// All replicas can steal orphaned ranges to reduce long-tail latency.
        tryToStealFromQueue(
            ranges_for_stealing_queue, /*owner=*/-1, replica_num, scan_mode, min_marks_per_request, current_marks_amount, description);

        /// Last hope. In case we haven't yet figured out that some node is unavailable its segments are still in the distribution queue.
        /// Only the source replica steals from other replicas to preserve cache locality.
        if (replica_num == source_replica_for_parts_snapshot)
            steal_from_other_replicas();
    }
}

void DefaultCoordinator::tryToStealFromQueue(
    auto & queue,
    ssize_t owner,
    size_t replica_num,
    ScanMode scan_mode,
    size_t min_marks_per_request,
    size_t & current_marks_amount,
    RangesInDataPartsDescription & description)
{
    auto replica_can_read_part = [&](auto replica, const auto & part) { return part_visibility[part.getPartOrProjectionName()].contains(replica); };

    RangesInDataPartDescription result;

    auto it = queue.rbegin();
    while (it != queue.rend() && current_marks_amount < min_marks_per_request)
    {
        auto & part_ranges = const_cast<RangesInDataPartDescription &>(*it);
        chassert(part_ranges.ranges.size() == 1);
        auto & range = part_ranges.ranges.front();

        if (result.ranges.empty() || part_ranges.info != result.info || part_ranges.projection_name != result.projection_name)
        {
            if (!result.ranges.empty())
                /// We're switching to a different part, so have to save currently accumulated ranges
                description.push_back(result);
            result = {.info = part_ranges.info, .projection_name = part_ranges.projection_name,
                       .min_marks_per_task = part_ranges.min_marks_per_task};
        }

        if (replica_can_read_part(replica_num, part_ranges))
        {
            bool can_take = false;
            if (scan_mode == ScanMode::TakeWhatsMineForStealing)
            {
                chassert(owner >= 0);
                const size_t segment_begin = roundDownToMultiple(range.begin, mark_segment_size);
                can_take = computeStealer(part_ranges.getPartOrProjectionName(), segment_begin) == replica_num;
            }
            else
            {
                /// Don't steal segments with alive owner that sees them
                can_take = owner == -1 || stats[owner].is_unavailable || !replica_status[owner].is_announcement_received;
            }
            if (can_take)
            {
                auto taken = takeFromRange(range, min_marks_per_request, current_marks_amount, result);
                if (taken == range.getNumberOfMarks())
                {
                    it = decltype(it)(queue.erase(std::next(it).base()));
                    continue;
                }
                range.begin += taken;
            }
        }

        ++it;
    }

    if (!result.ranges.empty())
        description.push_back(result);
}

void DefaultCoordinator::processPartsFurther(
    size_t replica_num,
    ScanMode scan_mode,
    size_t min_marks_per_request,
    size_t & current_marks_amount,
    RangesInDataPartsDescription & description)
{
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::ParallelReplicasProcessingPartsMicroseconds);

    auto replica_can_read_part = [&](auto replica, const auto & part) { return part_visibility[part.getPartOrProjectionName()].contains(replica); };

    for (const auto & part : all_parts_to_read)
    {
        if (current_marks_amount >= min_marks_per_request)
        {
            LOG_TEST(log, "Current mark size {} is bigger than min_marks_per_request {}", current_marks_amount, min_marks_per_request);
            return;
        }

        RangesInDataPartDescription result{.info = part.description.info, .projection_name = part.description.projection_name,
                                           .min_marks_per_task = part.description.min_marks_per_task};

        auto & part_ranges = part.description.ranges;
        auto & part_description = part.description;

        while (!part_ranges.empty() && current_marks_amount < min_marks_per_request)
        {
            auto & range = part_ranges.front();

            /// Parts are divided into segments of `mark_segment_size` granules staring from 0-th granule
            for (size_t segment_begin = roundDownToMultiple(range.begin, mark_segment_size);
                 segment_begin < range.end && current_marks_amount < min_marks_per_request;
                 segment_begin += mark_segment_size)
            {
                const auto cur_segment
                    = MarkRange{std::max(range.begin, segment_begin), std::min(range.end, segment_begin + mark_segment_size)};

                const auto owner = computeConsistentHash(part_description.getPartOrProjectionName(), segment_begin, scan_mode);
                if (owner == replica_num && replica_can_read_part(replica_num, part_description))
                {
                    const auto taken = takeFromRange(cur_segment, min_marks_per_request, current_marks_amount, result);
                    if (taken == range.getNumberOfMarks())
                    {
                        part_ranges.pop_front();
                        /// Range is taken fully. Proceed further to the next one.
                        break;
                    }
                    else
                    {
                        range.begin += taken;
                        break;
                    }
                }
                else
                {
                    chassert(scan_mode == ScanMode::TakeWhatsMineByHash);
                    enqueueSegment(part_description, cur_segment, owner);
                    range.begin += cur_segment.getNumberOfMarks();
                    if (range.getNumberOfMarks() == 0)
                    {
                        part_ranges.pop_front();
                        /// Range is taken fully. Proceed further to the next one.
                        break;
                    }
                }
            }
        }

        if (!result.ranges.empty())
            description.push_back(std::move(result));
    }
}

void DefaultCoordinator::selectPartsAndRanges(
    size_t replica_num,
    ScanMode scan_mode,
    size_t min_marks_per_request,
    size_t & current_marks_amount,
    RangesInDataPartsDescription & description)
{
    if (scan_mode == ScanMode::TakeWhatsMineByHash)
    {
        tryToTakeFromDistributionQueue(replica_num, min_marks_per_request, current_marks_amount, description);
        processPartsFurther(replica_num, scan_mode, min_marks_per_request, current_marks_amount, description);
        /// We might back-fill `distribution_by_hash_queue` for this replica in `enqueueToStealerOrStealingQueue`
        tryToTakeFromDistributionQueue(replica_num, min_marks_per_request, current_marks_amount, description);
    }
    else
        tryToStealFromQueues(replica_num, scan_mode, min_marks_per_request, current_marks_amount, description);
}

bool DefaultCoordinator::possiblyCanReadPart(size_t replica, const RangesInDataPartDescription & description) const
{
    /// At this point we might not be sure if `owner` can read from the given part.
    /// Then we will check it while processing `owner`'s data requests - they are guaranteed to came after the announcement.
    return !stats[replica].is_unavailable && !replica_status[replica].is_finished
        && (!replica_status[replica].is_announcement_received || part_visibility.at(description.getPartOrProjectionName()).contains(replica));
}

void DefaultCoordinator::enqueueSegment(const RangesInDataPartDescription & description, const MarkRange & segment, size_t owner)
{
    if (possiblyCanReadPart(owner, description))
    {
        /// TODO: optimize me (maybe we can store something lighter than RangesInDataPartDescription)
        distribution_by_hash_queue[owner].insert(
            RangesInDataPartDescription{.info = description.info, .ranges = {segment}, .projection_name = description.projection_name,
                                         .min_marks_per_task = description.min_marks_per_task});
        LOG_TEST(log, "Segment {} of {} is added to its owner's ({}) queue", segment, description.getPartOrProjectionName(), owner);
    }
    else
        enqueueToStealerOrStealingQueue(description, segment);
}

void DefaultCoordinator::enqueueToStealerOrStealingQueue(const RangesInDataPartDescription & description, const MarkRange & segment)
{
    auto && range = RangesInDataPartDescription{.info = description.info, .ranges = {segment},
                                                .projection_name = description.projection_name,
                                                .min_marks_per_task = description.min_marks_per_task};
    const auto stealer_by_hash
        = computeStealer(description.getPartOrProjectionName(), roundDownToMultiple(segment.begin, mark_segment_size));
    if (possiblyCanReadPart(stealer_by_hash, description))
    {
        distribution_by_hash_queue[stealer_by_hash].insert(std::move(range));
        LOG_TEST(log, "Segment {} of {} is added to its stealer's ({}) queue", segment, description.getPartOrProjectionName(), stealer_by_hash);
    }
    else
    {
        ranges_for_stealing_queue.push_back(std::move(range));
        LOG_TEST(log, "Segment {} of {} is added to stealing queue", segment, description.getPartOrProjectionName());
    }
}

size_t DefaultCoordinator::computeConsistentHash(const std::string & part_name, size_t segment_begin, ScanMode scan_mode) const
{
    chassert(segment_begin % mark_segment_size == 0);
    auto hash = SipHash();
    hash.update(part_name);
    hash.update(segment_begin);
    hash.update(scan_mode);
    return ConsistentHashing(hash.get64(), replicas_count);
}

size_t DefaultCoordinator::computeStealer(const std::string & part_name, size_t segment_begin) const
{
    const size_t owner = computeConsistentHash(part_name, segment_begin, ScanMode::TakeWhatsMineByHash);
    if (replicas_count == 1)
        return owner;

    chassert(segment_begin % mark_segment_size == 0);
    auto hash = SipHash();
    hash.update(part_name);
    hash.update(segment_begin);
    hash.update(ScanMode::TakeWhatsMineForStealing);
    /// Choose among the other `replicas_count - 1` replicas, skipping the owner.
    const size_t stealer = ConsistentHashing(hash.get64(), replicas_count - 1);
    return stealer >= owner ? stealer + 1 : stealer;
}

ParallelReadResponse DefaultCoordinator::handleRequest(ParallelReadRequest request)
{
    /// Since DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_MIN_MARKS_PER_TASK, `min_marks_per_request` is sent once
    /// in the initial announcement. Fall back to the per-request value for older replicas.
    const size_t effective_min_marks_per_request
        = announced_min_marks_per_request > 0 ? announced_min_marks_per_request : request.min_marks_per_request;

    LOG_TRACE(
        log,
        "Handling request from replica {}, minimal marks size is {}, request count {}",
        request.replica_num,
        effective_min_marks_per_request,
        stats[request.replica_num].number_of_requests);

    ParallelReadResponse response;
    size_t current_mark_size = 0;

    /// 1. Try to select ranges meant for this replica by consistent hash
    selectPartsAndRanges(
        request.replica_num, ScanMode::TakeWhatsMineByHash, effective_min_marks_per_request, current_mark_size, response.description);
    const size_t assigned_to_me = current_mark_size;

    /// 2. Try to steal but with caching again (with different key)
    selectPartsAndRanges(
        request.replica_num, ScanMode::TakeWhatsMineForStealing, effective_min_marks_per_request, current_mark_size, response.description);
    const size_t stolen_by_hash = current_mark_size - assigned_to_me;

    /// 3. Try to steal with no preference. We're trying to postpone it as much as possible.
    if (current_mark_size == 0)
        selectPartsAndRanges(
            request.replica_num,
            ScanMode::TakeEverythingAvailable,
            effective_min_marks_per_request,
            current_mark_size,
            response.description);
    const size_t stolen_unassigned = current_mark_size - stolen_by_hash - assigned_to_me;

    stats[request.replica_num].number_of_requests += 1;
    stats[request.replica_num].sum_marks += current_mark_size;
    assigned_marks += current_mark_size;

    stats[request.replica_num].assigned_to_me += assigned_to_me;
    stats[request.replica_num].stolen_by_hash += stolen_by_hash;
    stats[request.replica_num].stolen_unassigned += stolen_unassigned;

    ProfileEvents::increment(ProfileEvents::ParallelReplicasReadAssignedMarks, assigned_to_me);
    ProfileEvents::increment(ProfileEvents::ParallelReplicasReadUnassignedMarks, stolen_unassigned);
    ProfileEvents::increment(ProfileEvents::ParallelReplicasReadAssignedForStealingMarks, stolen_by_hash);

    if (response.description.empty())
    {
        response.finish = true;

        ++finished_replicas;
        if (finished_replicas == replicas_count - unavailable_replicas_count)
        {
            /// Nobody will come to process any more data

            for (const auto & part : all_parts_to_read)
                if (!part.description.ranges.empty())
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR, "Some segments were left unread for the part {}", part.description.describe());

            if (!ranges_for_stealing_queue.empty())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Some orphaned segments were left unread");

            for (size_t replica = 0; replica < replicas_count; ++replica)
                if (!distribution_by_hash_queue[replica].empty())
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Non-empty distribution_by_hash_queue for replica {}", replica);
        }
    }

    sortResponseRanges(response.description);

    LOG_TRACE(
        log,
        "Going to respond to replica {} with {}; mine_marks={}, stolen_by_hash={}, stolen_rest={}",
        request.replica_num,
        response.describe(),
        assigned_to_me,
        stolen_by_hash,
        stolen_unassigned);
    LOG_TEST(log, "Response ranges for replica {}: {}", request.replica_num, response.description.describe());

    return response;
}

bool DefaultCoordinator::isReadingCompleted() const
{
    for (const auto & part : all_parts_to_read)
    {
        auto & part_ranges = part.description.ranges;
        if (!part_ranges.empty())
            return false;
    }

    for (const auto & r : distribution_by_hash_queue)
        if (!r.empty())
            return false;

    if (!ranges_for_stealing_queue.empty())
        return false;

    return true;
}


class InOrderCoordinator : public ParallelReplicasReadingCoordinator::ImplInterface
{
public:
    InOrderCoordinator(size_t replicas_count_, CoordinationMode mode_, const String & stream_id_ = {})
        : ParallelReplicasReadingCoordinator::ImplInterface(replicas_count_, mode_, stream_id_)
        , log(getLogger(stream_id_.empty()
            ? fmt::format("{}Coordinator", magic_enum::enum_name(mode))
            : fmt::format("{}Coordinator({})", magic_enum::enum_name(mode), stream_id_)))
    {
        chassert(mode_ == CoordinationMode::WithOrder || mode_ == CoordinationMode::ReverseOrder);
    }
    ~InOrderCoordinator() override
    {
        LOG_TRACE(log, "Coordination done: {}", toString(stats));
    }

    ParallelReadResponse handleRequest(ParallelReadRequest request) override;
    void doHandleInitialAllRangesAnnouncement(InitialAllRangesAnnouncement announcement) override;
    void markReplicaAsUnavailable(size_t replica_number) override;
    [[nodiscard]] bool isReadingCompleted() const override;

    /// An in-order stream whose announcement carried no parts is as empty as a `Default` one. Saying
    /// otherwise - the base class answers `false` for anything that does not override this - makes a
    /// fragment whose streams were all pruned away look like it still had ranges to hand out, and the
    /// release of the replicas that got nothing then trips over its own "someone must have been used"
    /// check.
    [[nodiscard]] bool initializedWithEmptyRanges() const override { return state_initialized && all_parts_to_read.empty(); }

    [[nodiscard]] RangesInDataPartsDescription getRegisteredParts() const override
    {
        RangesInDataPartsDescription result;
        for (const auto & part : all_parts_to_read)
            result.push_back(part.description);
        return result;
    }

    Parts all_parts_to_read;
    size_t total_rows_to_read = 0;
    bool state_initialized{false};
    bool snapshot_read_overlay_known{false};

    LoggerPtr log;
};

bool InOrderCoordinator::isReadingCompleted() const
{
    for (const auto & part : all_parts_to_read)
        if (!part.description.ranges.empty())
            return false;
    return true;
}

void InOrderCoordinator::markReplicaAsUnavailable(size_t replica_number)
{
    if (stats[replica_number].is_unavailable == false)
    {
        LOG_DEBUG(log, "Replica number {} is unavailable", replica_number);

        stats[replica_number].is_unavailable = true;
        ++unavailable_replicas_count;
    }
}

void InOrderCoordinator::doHandleInitialAllRangesAnnouncement(InitialAllRangesAnnouncement announcement)
{
    LOG_TRACE(log, "Received an announcement: {}", announcement.describe());
    LOG_TEST(log, "Announcement ranges: {}", announcement.description.describe());

    ++stats[announcement.replica_num].number_of_requests;

    size_t new_rows_to_read = 0;

    const bool announced_read_overlay_known = announcement.replica_protocol_version >= DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_READ_OVERLAY;
    if (!state_initialized)
        snapshot_read_overlay_known = announced_read_overlay_known;
    size_t skipped_parts = 0;
    String skipped_part_example;

    /// To get rid of duplicates
    for (auto && part: announcement.description)
    {
        auto the_same_it = all_parts_to_read.find(Part{.description = part, .replicas = {}});

        /// We have the same part - add the info about presence on the corresponding replica to it
        if (the_same_it != all_parts_to_read.end())
        {
            /// Same part name but a different underlying total mark count means replicas have
            /// divergent local data; merging here would later hand out non-existing marks to the
            /// replica whose local mark space is smaller. We compare the snapshot of the
            /// announcing replica's `data_part->index_granularity` mark count (invariant across
            /// replicas with the same on-disk data), not analyzed-view fields.
            if (!sameLocalLayout(*the_same_it, part))
                throwDivergentLocalPart(announcement.replica_num, part, *the_same_it);

            if (canReadWithSnapshotOverlay(
                    snapshot_read_overlay_known, the_same_it->description.read_overlay_hash, announced_read_overlay_known, part.read_overlay_hash))
                the_same_it->replicas.insert(announcement.replica_num);
            else
            {
                if (skipped_parts == 0)
                    skipped_part_example = part.getPartOrProjectionName();
                ++skipped_parts;
            }
            continue;
        }

        if (state_initialized)
            continue;

        /// Look for the first part >= current
        auto covering_it = all_parts_to_read.lower_bound(Part{.description = part, .replicas = {}});

        if (covering_it != all_parts_to_read.end())
        {
            /// Checks if other part covers this one or this one covers the other
            auto is_covered_or_covering = [&part] (const Part & other)
                {
                    return other.description.info.contains(part.info) || part.info.contains(other.description.info);
                };

            if (is_covered_or_covering(*covering_it))
                continue;

            /// Also look at the previous part, it could be covering the current one
            if (covering_it != all_parts_to_read.begin())
            {
                --covering_it;
                if (is_covered_or_covering(*covering_it))
                    continue;
            }
        }

        new_rows_to_read += part.rows;

        Part stored{.description = std::move(part), .replicas = {announcement.replica_num}};
        captureInitialLayout(stored);
        auto [inserted_it, _] = all_parts_to_read.emplace(std::move(stored));
        auto & ranges = inserted_it->description.ranges;
        std::sort(ranges.begin(), ranges.end());
    }

    if (skipped_parts)
        LOG_DEBUG(log, "Replica {} will not read {} parts (e.g. {}): its patch parts or on-the-fly mutations for them "
                  "differ from the snapshot replica or are unknown", announcement.replica_num, skipped_parts, skipped_part_example);

#ifndef NDEBUG
    /// Double check that there are no intersecting parts
    {
        auto intersecting_part_it = std::adjacent_find(all_parts_to_read.begin(), all_parts_to_read.end(),
            [] (const Part & lhs, const Part & rhs)
            {
                return !lhs.description.info.isDisjoint(rhs.description.info);
            });

        if (intersecting_part_it != all_parts_to_read.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Parts {} and {} intersect",
                intersecting_part_it->description.info.getPartNameV1(), std::next(intersecting_part_it)->description.info.getPartNameV1());
    }
#endif

    state_initialized = true;

    // progress_callback is not set when local plan is used for initiator
    if (progress_callback && new_rows_to_read > 0)
    {
        Progress progress;
        progress.total_rows_to_read = new_rows_to_read;
        progress_callback(progress);

        total_rows_to_read += new_rows_to_read;

        LOG_TRACE(log, "Updated total rows to read: added {} rows, total {} rows", new_rows_to_read, total_rows_to_read);
    }
}

ParallelReadResponse InOrderCoordinator::handleRequest(ParallelReadRequest request)
{
    const size_t effective_min_marks_per_request
        = announced_min_marks_per_request > 0 ? announced_min_marks_per_request : request.min_marks_per_request;

    LOG_TRACE(log, "Got read request: {}", request.describe());
    LOG_TEST(log, "Read request ranges: {}", request.description.describe());

    ParallelReadResponse response;
    response.description = request.description;
    size_t overall_number_of_marks = 0;

    for (auto & part : response.description)
    {
        auto global_part_it = std::find_if(
            all_parts_to_read.begin(),
            all_parts_to_read.end(),
            [&part](const Part & other)
            {
                return other.description.info == part.info && other.description.projection_name == part.projection_name;
            });

        if (global_part_it == all_parts_to_read.end())
            continue;

        if (global_part_it->replicas.empty())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Part {} requested by replica {} is not registered in working set",
                part.info.getPartNameV1(),
                request.replica_num);

        if (!global_part_it->replicas.contains(request.replica_num))
            continue;

        /// Propagate min_marks_per_task from the coordinator's stored data (set by the first announcement).
        part.min_marks_per_task = global_part_it->description.min_marks_per_task;

        size_t current_mark_size = 0;

        /// Now we can recommend to read more intervals
        if (mode == CoordinationMode::ReverseOrder)
        {
            while (!global_part_it->description.ranges.empty() && current_mark_size < effective_min_marks_per_request)
            {
                auto & range = global_part_it->description.ranges.back();
                const size_t needed = effective_min_marks_per_request - current_mark_size;

                if (range.getNumberOfMarks() > needed)
                {
                    auto range_we_take = MarkRange{range.end - needed, range.end};
                    part.ranges.emplace_front(range_we_take);
                    current_mark_size += range_we_take.getNumberOfMarks();

                    range.end -= needed;
                    break;
                }

                part.ranges.emplace_front(range);
                current_mark_size += range.getNumberOfMarks();
                global_part_it->description.ranges.pop_back();
            }
        }
        else if (mode == CoordinationMode::WithOrder)
        {
            while (!global_part_it->description.ranges.empty() && current_mark_size < effective_min_marks_per_request)
            {
                auto & range = global_part_it->description.ranges.front();
                const size_t needed = effective_min_marks_per_request - current_mark_size;

                if (range.getNumberOfMarks() > needed)
                {
                    auto range_we_take = MarkRange{range.begin, range.begin + needed};
                    part.ranges.emplace_back(range_we_take);
                    current_mark_size += range_we_take.getNumberOfMarks();

                    range.begin += needed;
                    break;
                }

                part.ranges.emplace_back(range);
                current_mark_size += range.getNumberOfMarks();
                global_part_it->description.ranges.pop_front();
            }
        }

        overall_number_of_marks += current_mark_size;
    }

    if (!overall_number_of_marks)
        response.finish = true;

    stats[request.replica_num].number_of_requests += 1;
    stats[request.replica_num].sum_marks += overall_number_of_marks;

    LOG_TRACE(log, "Going to respond to replica {} with {}", request.replica_num, response.describe());
    LOG_TEST(log, "Response ranges for replica {}: {}", request.replica_num, response.description.describe());
    return response;
}


InitialAllRangesAnnouncementResponse
ParallelReplicasReadingCoordinator::handleInitialAllRangesAnnouncement(InitialAllRangesAnnouncement announcement)
{
    ProfileEvents::increment(ProfileEvents::ParallelReplicasNumRequests);
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::ParallelReplicasHandleAnnouncementMicroseconds);

    OpenTelemetry::SpanHolder span("ParallelReplicasReadingCoordinator::handleInitialAllRangesAnnouncement");
    if (span.isTraceEnabled())
    {
        span.addAttribute("clickhouse.replica_num", announcement.replica_num);
        span.addAttributeIfNotEmpty("clickhouse.stream_id", announcement.stream_id);
        span.addAttribute("clickhouse.mode", magic_enum::enum_name(announcement.mode));
        span.addAttribute("clickhouse.parts", announcement.description.size());

        size_t marks_announced = 0;
        for (const auto & part : announcement.description)
            marks_announced += part.ranges.getNumberOfMarks();
        span.addAttribute("clickhouse.marks", marks_announced);
    }

    InitialAllRangesAnnouncementResponse response;
    response.stream_id = announcement.stream_id;

    if (is_reading_completed)
        return response;

    std::lock_guard lock(mutex);

    if (announcement.stream_id.empty())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Got announcement with empty stream id from replica {}. "
            "Old replicas without stream_id support should have been filtered out at connection time",
            announcement.replica_num);

    if (announcement.replica_num >= replicas_count)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Replica number ({}) is bigger than total replicas count ({})",
            announcement.replica_num,
            replicas_count);

    /// If the snapshot replica was pinned explicitly via setSnapshotReplicaNum,
    /// only that replica can create a new stream coordinator. Announcements from
    /// non-snapshot replicas for streams that don't exist yet are dropped (we return
    /// an empty parts list so the announcing replica's pool can finish immediately).
    /// If the snapshot replica wasn't pinned, any replica can be the first announcer for
    /// a stream — the per-stream coordinator is created on first arrival.
    if (snapshot_replica_num)
    {
        const bool stream_exists = stream_to_coordinator.contains(announcement.stream_id);
        if (!stream_exists && announcement.replica_num != *snapshot_replica_num)
        {
            LOG_DEBUG(
                getLogger("ParallelReplicasReadingCoordinator"),
                "Ignoring announcement from non-snapshot replica {} for unknown stream {}",
                announcement.replica_num,
                announcement.stream_id);
            return response;
        }
    }

    /// An announcement from a replica whose protocol predates
    /// `DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_PART_FINGERPRINT` reports `PartNameIdentity::Unknown`
    /// for every part, which by itself is not enough to tell whether same-named parts are safe to
    /// merge without a content fingerprint. The initiator reads the same table, so its own
    /// classification of that table (registered by `setAuthoritativePartNameIdentity`) is
    /// authoritative and is applied here, before the identity checks in the per-stream coordinator
    /// see the description. This closes the fail-open window on every path, including a remote-only
    /// plan where no announcement is produced in process and therefore none is guaranteed to speak
    /// the current protocol version.
    if (const auto it = table_to_part_name_identity.find(String(tableNameOfParallelReplicasStream(announcement.stream_id)));
        it != table_to_part_name_identity.end() && it->second != RangesInDataPartDescription::PartNameIdentity::Unknown)
    {
        for (auto & part : announcement.description)
        {
            if (part.part_name_identity == RangesInDataPartDescription::PartNameIdentity::Unknown)
                part.part_name_identity = it->second;
        }
    }

    const bool first_announcement_for_stream = !stream_to_coordinator.contains(announcement.stream_id);
    /// A `Default` mode replica discards the parts list unless it asked for the analyzed ranges.
    const bool needs_parts = announcement.mode != CoordinationMode::Default || announcement.wants_analyzed_ranges;

    auto coordinator = getOrCreateCoordinator(announcement.stream_id, announcement.mode);

    if (is_reading_completed)
        return response;

    {
        /// Only the `RemoteSource` processing the first announcement is known to be running.
        /// Its callback captures the source, so do not keep it for later requests.
        if (first_announcement_for_stream)
            coordinator->setProgressCallback(progress_callbacks[announcement.replica_num]);
        SCOPE_EXIT({ coordinator->setProgressCallback({}); });

        coordinator->handleInitialAllRangesAnnouncement(std::move(announcement));
    }

    /// Capture the authoritative parts list AFTER the coordinator has processed the first
    /// announcement. Within a single MergeTree replica's announcement, parts are non-overlapping
    /// by construction, so the working set matches the raw payload one-to-one; capturing the
    /// coordinator's own view (rather than the announcement) just keeps this lookup independent
    /// of any future per-stream coordinator that may post-process its input.
    if (first_announcement_for_stream)
        stream_to_registered_parts[response.stream_id] = coordinator->getRegisteredParts();

    if (!needs_parts)
        return response;

    if (auto it = stream_to_registered_parts.find(response.stream_id); it != stream_to_registered_parts.end())
        response.parts = it->second;

    return response;
}

void ParallelReplicasReadingCoordinator::setDataflowStatistics(ParallelReplicasDataflowStatistics statistics)
{
    std::lock_guard lock(mutex);
    dataflow_statistics = statistics;
}

std::optional<ParallelReplicasDataflowStatistics> ParallelReplicasReadingCoordinator::getDataflowStatistics() const
{
    std::lock_guard lock(mutex);
    return dataflow_statistics;
}

ParallelReadResponse ParallelReplicasReadingCoordinator::handleRequest(ParallelReadRequest request)
{
    ProfileEvents::increment(ProfileEvents::ParallelReplicasNumRequests);
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::ParallelReplicasHandleRequestMicroseconds);

    OpenTelemetry::SpanHolder span("ParallelReplicasReadingCoordinator::handleRequest");
    if (span.isTraceEnabled())
    {
        span.addAttribute("clickhouse.replica_num", request.replica_num);
        span.addAttributeIfNotEmpty("clickhouse.stream_id", request.stream_id);
        span.addAttribute("clickhouse.mode", magic_enum::enum_name(request.mode));
    }

    ParallelReadResponse response;
    response.finish = true;

    if (is_reading_completed)
        return response;

    SetWithMemoryTracking<size_t> replicas_to_exclude;
    bool reading_assignment_has_been_completed = false;
    {
        std::lock_guard lock(mutex);
        if (is_reading_completed)
            return response;

        if (request.stream_id.empty())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Got request from replica {} with empty stream id. "
                "Old replicas without stream_id support should have been filtered out at connection time",
                request.replica_num);

        auto coordinator = getCoordinator(request.stream_id);
        if (!coordinator)
        {
            /// Rolling-upgrade case: an older follower (parallel-replicas protocol <
            /// `DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_ANNOUNCEMENT_RESPONSE`) doesn't know
            /// about `#split_i` streams and announced with the bare table name. The new
            /// coordinator pinned the snapshot replica to the initiator and only registered
            /// `#split_i` streams, so this follower's stream is "unknown" — but it's also unable
            /// to read the announcement-response that would tell it to stop. Surface a
            /// `finish=true` empty response instead of throwing so the follower's pool exits
            /// cleanly; the query completes via the initiator's local splits. Newer requesters
            /// have no excuse for an unknown stream — throw, that's a real bug.
            if (request.replica_protocol_version < DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_ANNOUNCEMENT_RESPONSE)
            {
                LOG_DEBUG(
                    getLogger("ParallelReplicasReadingCoordinator"),
                    "Replica {} (protocol {}) asked for unknown stream {}; rolling-upgrade fallback: "
                    "telling it that reading is finished. The follower will not contribute work to "
                    "this query — the initiator and protocol-{}+ followers cover the read set",
                    request.replica_num,
                    request.replica_protocol_version,
                    request.stream_id,
                    DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_ANNOUNCEMENT_RESPONSE);
                return response;
            }

            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Got read request from replica {} for unknown stream {}.",
                request.replica_num,
                request.stream_id);
        }

        if (request.mode != coordinator->getCoordinationMode())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Replica {} decided to read in {} mode, not in {}. This is a bug",
                request.replica_num,
                magic_enum::enum_name(request.mode),
                magic_enum::enum_name(coordinator->getCoordinationMode()));

        const auto replica_num = request.replica_num;
        const auto request_stream_id = request.stream_id;

        if (replica_num >= replicas_count)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Replica number ({}) is bigger than total replicas count ({})",
                replica_num,
                replicas_count);

        if (coordinator->replica_status[replica_num].is_finished)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Got request from replica {} for stream {} after ranges assignment has been completed for the replica",
                replica_num,
                request_stream_id);

        response = coordinator->handleRequest(std::move(request));
        response.stream_id = request_stream_id;

        if (!response.finish)
        {
            chassert(!is_reading_completed);

            if (replicas_used.insert(replica_num).second)
                ProfileEvents::increment(ProfileEvents::ParallelReplicasUsedCount);

            /// This response may have handed out the last ranges there were. Reading completion is a
            /// property of the coordinator's own state, not of the protocol, but it used to be
            /// evaluated only when some replica asked for work and was told `finish`. If the
            /// initiator stops pulling before that happens - a `LIMIT` satisfied by the local
            /// replica, say - nobody asks again, so the replicas that got nothing are never told to
            /// stop and are left waiting on a read task that will not come. Check here too, so they
            /// are released as soon as there is provably nothing left to assign.
            ///
            /// `replicas_used` already contains `replica_num` (inserted just above), so the replica
            /// this response is for is excluded from cancellation and still gets the `finish = true`
            /// round-trip the protocol owes it.
            ///
            /// `isReadingCompleted` walks every part and range, so gate it on an O(1) check that
            /// only ever errs towards doing the exact scan.
            if (!coordinator->mayHaveUnassignedRanges() && isReadingCompleted())
            {
                reading_assignment_has_been_completed = !is_reading_completed.exchange(true);
                replicas_to_exclude = replicas_used;
            }
        }
        else
        {
            coordinator->replica_status[replica_num].is_finished = true;

            if (isReadingCompleted())
            {
                reading_assignment_has_been_completed = !is_reading_completed.exchange(true);
                replicas_to_exclude = replicas_used;
                // Exclude itself from canceling. Reason:
                // the current protocol requires additional round-trip to finish reading for a replica,
                // i.e., (1) packet with ranges to read and finish = false and (2) empty packet with finish=true.
                // So, when replica N will ask for their first task, but all tasks have already been assigned,
                // the replica N will not be in replicas_used set, but it should be excluded from cancellation.
                replicas_to_exclude.insert(replica_num);
            }
        }
    }

    if (reading_assignment_has_been_completed && read_completed_callback.has_value())
    {
        if (replicas_count > replicas_to_exclude.size())
        {
            String replicas{"none"};
            if (!replicas_to_exclude.empty())
                replicas = fmt::format("{}", fmt::join(replicas_to_exclude, ", "));

            LOG_DEBUG(
                getLogger("ParallelReplicasReadingCoordinator"),
                "All ranges for reading has been assigned to replicas. Cancelling execution for unused replicas. Used replicas: {}",
                replicas);

            bool all_initialized_with_empty_ranges = std::all_of(
                stream_to_coordinator.begin(), stream_to_coordinator.end(),
                [](const auto & p) { return p.second->initializedWithEmptyRanges(); });
            if (!all_initialized_with_empty_ranges)
                chassert(!replicas_used.empty());

            (*read_completed_callback)(replicas_to_exclude);
            read_completed_callback.reset();
        }
    }

    if (span.isTraceEnabled())
    {
        size_t marks_assigned = 0;
        for (const auto & part : response.description)
            marks_assigned += part.ranges.getNumberOfMarks();
        span.addAttribute("clickhouse.marks_assigned", marks_assigned);
        span.addAttribute("clickhouse.finish", static_cast<UInt64>(response.finish));
    }

    return response;
}

void ParallelReplicasReadingCoordinator::markReplicaAsUnavailable(size_t replica_number)
{
    std::lock_guard lock(mutex);
    markReplicaAsUnavailableLocked(replica_number);
}

bool ParallelReplicasReadingCoordinator::markReplicaAsUnavailableIfUnused(size_t replica_number)
{
    std::lock_guard lock(mutex);
    if (replicas_used.contains(replica_number))
        return false;

    if (!unavailable_replicas.contains(replica_number) && unavailable_replicas.size() + 1 == replicas_count)
        return false;

    markReplicaAsUnavailableLocked(replica_number);
    return true;
}

void ParallelReplicasReadingCoordinator::markReplicaAsUnavailableLocked(size_t replica_number)
{
    ProfileEvents::increment(ProfileEvents::ParallelReplicasUnavailableCount);

    auto [_, inserted] = unavailable_replicas.insert(replica_number);
    if (!inserted)
        return;

    if (unavailable_replicas.size() == replicas_count)
        throw Exception(ErrorCodes::ALL_CONNECTION_TRIES_FAILED, "Can't connect to any replica chosen for query execution");

    for (auto & [table, coordinator] : stream_to_coordinator)
        coordinator->markReplicaAsUnavailable(replica_number);
}

std::shared_ptr<ParallelReplicasReadingCoordinator::ImplInterface>
ParallelReplicasReadingCoordinator::getOrCreateCoordinator(const String & stream_id, CoordinationMode mode)
{
    const auto & key = stream_id;
    auto it = stream_to_coordinator.find(key);
    if (it != stream_to_coordinator.end())
    {
        if (mode != it->second->getCoordinationMode())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Coordination mode mismatch for stream {}: got {}, expected {}",
                key,
                magic_enum::enum_name(mode),
                magic_enum::enum_name(it->second->getCoordinationMode()));
        return it->second;
    }

    std::shared_ptr<ImplInterface> coordinator;
    switch (mode)
    {
        case CoordinationMode::Default:
            coordinator = std::make_shared<DefaultCoordinator>(replicas_count, mode, key);
            break;
        case CoordinationMode::WithOrder:
            coordinator = std::make_shared<InOrderCoordinator>(replicas_count, mode, key);
            break;
        case CoordinationMode::ReverseOrder:
            coordinator = std::make_shared<InOrderCoordinator>(replicas_count, mode, key);
            break;
    }

    for (const auto replica : unavailable_replicas)
        coordinator->markReplicaAsUnavailable(replica);

    stream_to_coordinator[key] = coordinator;

    LOG_DEBUG(
        getLogger("ParallelReplicasReadingCoordinator"),
        "Created coordinator for stream {} with mode {}, total streams: {}",
        key,
        magic_enum::enum_name(mode),
        stream_to_coordinator.size());

    return coordinator;
}

void ParallelReplicasReadingCoordinator::setSnapshotReplicaNum(size_t replica_num)
{
    std::lock_guard lock(mutex);
    if (snapshot_replica_num)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Snapshot replica is already set to {}, cannot pin to {}", *snapshot_replica_num, replica_num);
    snapshot_replica_num = replica_num;
    LOG_DEBUG(getLogger("ParallelReplicasReadingCoordinator"), "Replica {} is set as the snapshot replica", replica_num);
}

void ParallelReplicasReadingCoordinator::setAuthoritativePartNameIdentity(
    const String & table_name, RangesInDataPartDescription::PartNameIdentity identity)
{
    std::lock_guard lock(mutex);
    const auto [it, inserted] = table_to_part_name_identity.emplace(table_name, identity);
    if (!inserted && it->second != identity)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Part name identity of table {} is already set to {}, cannot set it to {}",
            table_name,
            magic_enum::enum_name(it->second),
            magic_enum::enum_name(identity));
}

ParallelReplicasReadingCoordinator::ParallelReplicasReadingCoordinator(size_t replicas_count_)
    : replicas_count(replicas_count_)
    , progress_callbacks(replicas_count_)
{
    LOG_DEBUG(getLogger("ParallelReplicasReadingCoordinator"), "Creating parallel replicas coordinator with replicas_count={}", replicas_count);
}

ParallelReplicasReadingCoordinator::~ParallelReplicasReadingCoordinator()
{
    // the profile event is not in constructor to check that coordinator is destroyed
    ProfileEvents::increment(ProfileEvents::ParallelReplicasQueryCount);

    /// The span itself is emitted by the member's destructor.
    if (summary_span.isTraceEnabled())
    {
        summary_span.addAttribute("clickhouse.replicas_count", replicas_count);
        summary_span.addAttribute("clickhouse.replicas_used", replicas_used.size());
        summary_span.addAttribute("clickhouse.unavailable_replicas", unavailable_replicas.size());
        summary_span.addAttribute("clickhouse.streams", stream_to_coordinator.size());
        summary_span.addAttribute("clickhouse.reading_completed", static_cast<UInt64>(is_reading_completed.load()));

        size_t total_requests = 0;
        size_t total_marks_assigned = 0;
        for (const auto & [_, coordinator] : stream_to_coordinator)
        {
            for (const auto & stat : coordinator->stats)
            {
                total_requests += stat.number_of_requests;
                total_marks_assigned += stat.sum_marks;
            }
        }
        summary_span.addAttribute("clickhouse.requests", total_requests);
        summary_span.addAttribute("clickhouse.marks_assigned", total_marks_assigned);
    }
}

void ParallelReplicasReadingCoordinator::setProgressCallback(size_t replica_number, ProgressCallback callback)
{
    if (replica_number >= replicas_count)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Replica number ({}) is bigger than total replicas count ({})", replica_number, replicas_count);

    std::lock_guard lock(mutex);
    progress_callbacks[replica_number] = std::move(callback);
}

void ParallelReplicasReadingCoordinator::setReadCompletedCallback(ReadCompletedCallback callback)
{
    read_completed_callback = std::move(callback);
}

bool ParallelReplicasReadingCoordinator::isReadingCompleted() const
{
    chassert(!stream_to_coordinator.empty());

    for (const auto & [_, coordinator] : stream_to_coordinator)
    {
        if (!coordinator->isReadingCompleted())
            return false;
    }
    return true;
}

std::shared_ptr<ParallelReplicasReadingCoordinator::ImplInterface>
ParallelReplicasReadingCoordinator::getCoordinator(const String & stream_id) const
{
    const auto & key = stream_id;
    auto it = stream_to_coordinator.find(key);
    if (it != stream_to_coordinator.end())
        return it->second;
    return nullptr;
}
}
