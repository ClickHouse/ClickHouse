#pragma once

#include <Common/Logger.h>
#include <city.h>

#include <cstdint>
#include <expected>
#include <functional>
#include <limits>
#include <string>
#include <string_view>


namespace Coordination
{

struct ZooKeeperRequest;
using ZooKeeperRequestPtr = std::shared_ptr<ZooKeeperRequest>;

struct ZooKeeperResponse;
using ZooKeeperResponsePtr = std::shared_ptr<ZooKeeperResponse>;

struct Stat;

}

namespace DB
{

class IDisk;
using DiskPtr = std::shared_ptr<IDisk>;

class ReadBuffer;

bool isLocalDisk(const IDisk & disk);

class KeeperContext;
using KeeperContextPtr = std::shared_ptr<KeeperContext>;

using SessionAndTimeout = std::unordered_map<int64_t, int64_t>;

enum class KeeperDigestVersion : uint8_t
{
    NO_DIGEST = 0,
    V1 = 1,
    V2 = 2, // added system nodes that modify the digest on startup so digest from V0 is invalid
    V3 = 3, // fixed bug with casting, removed duplicate czxid usage
    V4 = 4, // 0 is not a valid digest value
    V5 = 5  // added TTL fields (destroy_time and ttl) to the node digest
};

struct KeeperDigest
{
    KeeperDigestVersion version{KeeperDigestVersion::NO_DIGEST};
    uint64_t value{0};
};

static constexpr auto KEEPER_CURRENT_DIGEST_VERSION = KeeperDigestVersion::V5;

/// One SHA1 of user:password that a session authenticated with.
struct KeeperAuthID
{
    std::string scheme;
    std::string id;

    bool operator==(const KeeperAuthID & other) const { return scheme == other.scheme && id == other.id; }
};

struct KeeperResponseForSession
{
    int64_t session_id{};
    Coordination::ZooKeeperResponsePtr response;
    Coordination::ZooKeeperRequestPtr request = nullptr;
};

using KeeperResponsesForSessions = std::vector<KeeperResponseForSession>;

/// Delivers a response whose waiter is not a per-session response callback, and returns whether it
/// took the response. Required: KeeperRequestDispatcher rejects an empty router at construction.
using KeeperSpecialResponseRouter = std::function<bool(const KeeperResponseForSession &)>;

struct KeeperRequestForSession
{
    int64_t session_id{};
    int64_t time{0};
    Coordination::ZooKeeperRequestPtr request;
    bool use_xid_64{false};
    /// Queue byte cost of `request`, set by KeeperRequestDispatcher::tryPutRequest (0 = not computed).
    /// Used only by this server's dispatcher, never written to the log.
    size_t request_bytes_cost = 0;
};
using KeeperRequestsForSessions = std::vector<KeeperRequestForSession>;

/// The highest `write_log_entry_version` this server can write and read.
static constexpr uint64_t MAX_SUPPORTED_LOG_ENTRY_VERSION = 1;

struct KeeperRequestBatch
{
    KeeperRequestsForSessions requests;
    /// Which server's Keeper[Request]Dispatcher produced this batch. That dispatcher owns the
    /// sessions of all requests in the batch, except `Close` requests sent by `sessionCleanerTask`.
    /// So only that server produces responses to these requests when committing this batch (see
    /// produce_responses in KeeperStateMachine::commit); the `Close` response is produced everywhere.
    /// -1 if unknown (e.g. if parsed from log entry in old format); then all servers produce
    /// responses, and the ones that don't own the session discard them in their response threads.
    /// (TODO: the per-request-type `process` functions still construct the response object even
    ///  when it won't be used, because response construction is interleaved with applying the
    ///  committed deltas; skipping that too would require changing every `process` overload.)
    int32_t dispatcher_server_id{-1};
    /// Lower bound on last committed log entry idx. Used on startup.
    /// (This doesn't particularly need to be stored in each log entry; a single latest commit point
    ///  persisted by each server would suffice. But it's easier and probably more efficient to
    ///  piggy-back to log entries.)
    /// TODO: Use this to avoid the localLogsPreprocessed() dance on startup: read last local log
    ///       entry, take committed_log_idx from it, preprocess+commit entries up to it, preprocess
    ///       entries after it.
    int64_t committed_log_idx{0};
    /// Zxid of the first request; request i has zxid `first_zxid + i`. 0 means the leader hasn't
    /// assigned zxids to this batch yet. (Requests that don't create storage transactions, like
    /// `SessionID`, still occupy a zxid slot in the batch; those zxids are simply unused.)
    int64_t first_zxid{0};
    /// Digest of the storage state after preprocessing the whole batch. Assigned by the leader
    /// together with `first_zxid`. NO_DIGEST if disabled or not calculated yet.
    KeeperDigest digest{};
    /// Index of the log entry containing this batch. 0 if not known (yet). Not serialized.
    int64_t log_idx{0};

    [[nodiscard]] int64_t getZxid(size_t request_idx) const { return first_zxid == 0 ? 0 : first_zxid + static_cast<int64_t>(request_idx); }
    [[nodiscard]] int64_t getLastZxid() const { return getZxid(requests.size() - 1); }

    /// Unfortunate historical quirk: in the past SessionID requests had zxid field assigned, but
    /// that zxid wasn't actually reserved/advanced; an old leader may write a SessionID request
    /// followed by another request with the same zxid.
    /// So we handle batch of one SessionID request in special ways: they don't go into
    /// uncommitted_batches, don't advance KeeperStorage::zxid, etc.
    /// This returns true if this batch should be handled normally, false if it consists of one
    /// SessionID request.
    [[nodiscard]] bool ownsZxids() const;

    [[nodiscard]] std::string toString() const;
};
using KeeperRequestBatchPtr = std::shared_ptr<KeeperRequestBatch>;

bool checkDigest(const KeeperDigest & first, const KeeperDigest & second);

/// If `batch.digest` and `actual` are comparable (same version, not NO_DIGEST) but different,
/// logs an error and crashes.
void assertDigest(const KeeperRequestBatch & batch, const KeeperDigest & actual, std::string_view operation);

inline static constexpr std::string_view tmp_keeper_file_prefix = "tmp_";

/// The bytes that identify an immutable Keeper file while it is copied between disks.
/// The hash construction is fixed by marker version 1: CityHash128 over 2048-byte blocks.
struct KeeperFileDigest
{
    uint64_t size = 0;
    CityHash_v1_0_2::uint128 hash{0, 0};

    bool operator==(const KeeperFileDigest & other) const
    {
        return size == other.size && hash.low64 == other.hash.low64 && hash.high64 == other.hash.high64;
    }
};

enum class KeeperMoveMarkerParseError : uint8_t
{
    LegacyEmpty,
    UnknownVersion,
    Malformed,
};

using KeeperMoveMarkerParseResult = std::expected<KeeperFileDigest, KeeperMoveMarkerParseError>;

std::string serializeKeeperMoveMarker(const KeeperFileDigest & digest);
KeeperMoveMarkerParseResult parseKeeperMoveMarker(std::string_view marker);
KeeperMoveMarkerParseResult readKeeperMoveMarker(const DiskPtr & disk, const std::string & path);
KeeperFileDigest computeKeeperFileDigest(ReadBuffer & input);
KeeperFileDigest computeKeeperFileDigest(const DiskPtr & disk, const std::string & path);

/// The path of the move marker that `moveFileBetweenDisks` keeps next to the destination `destination_path`.
std::string getKeeperMoveMarkerPath(const std::string & destination_path);

/// Remove a Keeper file while holding a sync guard for its parent directory.
void removeKeeperFileIfExists(const DiskPtr & disk, const std::string & path);

/// Startup keeps a file that a move marker describes and removes the marker: either the file matches the
/// marker, or it is the only recovery candidate. Synchronizes the file first (only for `DiskLocal`), so that
/// the marker is not removed while the file is only in the page cache.
void keepKeeperFileAndRemoveMoveMarker(
    const DiskPtr & file_disk, const std::string & file_path, const DiskPtr & marker_disk, const std::string & marker_path);

/// A length decoded from a Keeper file is used as the size of a `nuraft::buffer` before the data is
/// read and before any checksum is verified. `nuraft::buffer::alloc` adds its bookkeeping header to
/// the size without an overflow check, so a damaged length close to 2^64 would wrap the allocation
/// below the size of that header. No valid changelog record or snapshot section is this large.
inline constexpr uint64_t MAX_KEEPER_SERIALIZED_BUFFER_SIZE = 1ULL << 40;

/// Throws `CORRUPTED_DATA` if `size` cannot be the length of a serialized buffer.
void checkKeeperSerializedBufferSize(uint64_t size, std::string_view description);

/// Make a removal or creation of `path` durable by synchronizing its parent directory. Does nothing
/// for disks that are not `DiskLocal`.
void syncKeeperParentDirectory(const DiskPtr & disk, const std::string & path);

enum class KeeperMoveError : uint8_t
{
    FailedBeforeMarkerPublication,
    MarkerPublishedCopyNotCompleted,
    CopyCompletedDestinationValidationFailed,
    MarkerRemovalFailed,
    CallbackRejectedOrThrew,
    DestinationPublishedSourceRemovalFailed,
};

using KeeperMoveResult = std::expected<void, KeeperMoveError>;

/// Parse the log index out of a snapshot file name/path. Works for both legacy
/// ("snapshot_100.bin.zstd") and unique ("snapshot_100_<uuid>.bin.zstd") names.
uint64_t getLogIdxFromSnapshotPath(const std::string & snapshot_path);

/// Canonical S3 key for a snapshot file: strips the unique suffix so every node uploads
/// the same logical index under the same key, e.g. "snapshot_100_<uuid>.bin.zstd" -> "snapshot_100.bin.zstd".
std::string getCanonicalSnapshotS3Name(const std::string & snapshot_path);

/// Narrow a setting to the int32 that most `nuraft::raft_params` fields are, warning instead of
/// wrapping when it does not fit.
int32_t getValueOrMaxInt32AndLogWarning(uint64_t value, const std::string & name, LoggerPtr log);

/// `path_from` must remain closed and immutable until this function returns. `before_file_remove_op`
/// runs only after the marker is removed and the destination was validated. Returning `false` keeps
/// the source. An unexpected result identifies the stage at which the move stopped.
KeeperMoveResult moveFileBetweenDisks(
    DiskPtr disk_from,
    const std::string & path_from,
    DiskPtr disk_to,
    const std::string & path_to,
    std::function<bool()> before_file_remove_op,
    LoggerPtr logger,
    const KeeperContextPtr & keeper_context);

/// Coarse admission classification for the memory soft limit: does this request plausibly
/// increase the amount of data Keeper stores?
///
/// This is deliberately coarse. It is evaluated in the dispatcher, before the request enters
/// Raft, where znode states are not available - so it cannot compute a real allocation delta,
/// and request byte counts have no defined relationship to storage growth. It only gets the
/// sign right. Computing the true delta needs the storage state and is tracked separately.
bool checkIfRequestIncreaseMem(const Coordination::ZooKeeperRequestPtr & request);

/// Callback invoked by KeeperDispatcher to deliver responses to clients.
/// Must be safe for concurrent invocation: setResponse (from responseThread) and
/// finishSession (from dead session cleaner) may invoke copies of the same callback
/// concurrently for the same session.
/// Returns true if the response was retained in some kind of queue and KeeperDispatcher::onResponseDeallocated will be called for it later.
/// It is valid to always return false - that just makes the queue bloat prevention less effective;
/// if you do return true, you *must* call KeeperDispatcher::onResponseDeallocated later.
using ZooKeeperResponseCallback = std::function<bool(const Coordination::ZooKeeperResponsePtr & response, Coordination::ZooKeeperRequestPtr request)>;

/// Metadata that must be stored for each znode, + data ptr and cached digest.
/// (Despite having many fields, this struct is not a kitchen sink, it doesn't have anything
///  unnecessary and is trying to be small.)
struct KeeperNodeStats
{
    /// Flags packed into ctime_and_flags.
    static constexpr uint64_t NUM_FLAGS = 3;
    static constexpr uint64_t EPHEMERAL = 1ull << 63;
    static constexpr uint64_t TTL = 1ull << 62;
    static constexpr uint64_t CONTAINER = 1ull << 61;
    static constexpr uint64_t FLAGS_MASK = EPHEMERAL | TTL | CONTAINER;
    static_assert(FLAGS_MASK == ~(~0ull >> NUM_FLAGS));

    /// ephemeralOwner value for container nodes (matches `CONTAINER_EPHEMERAL_OWNER` in ZooKeeper).
    static constexpr int64_t CONTAINER_EPHEMERAL_OWNER = INT64_MIN;

    uint32_t data_size = 0;
    uint32_t acl_id = 0;
    int32_t version = 0;
    /// Always 0 for ephemeral and TTL nodes (they can't have children).
    int32_t num_children = 0;

    int64_t czxid = 0;
    int64_t mzxid = 0;
    int64_t pzxid = 0;

    /// Upper NUM_FLAGS bits are flags, lower bits are signed ctime.
    uint64_t ctime_and_flags = 0;
    int64_t mtime = 0;

    int32_t cversion = 0;
    int32_t aversion = 0;

    /// Ephemeral owner (if isEphemeral()) or TTL (if isTTL(); in ms since mtime) or sequence number
    /// for sequentially named children (otherwise).
    int64_t ephemeral_or_seq_num_or_ttl = 0;

    [[nodiscard]] bool isEphemeral() const { return (ctime_and_flags & EPHEMERAL) != 0; }
    [[nodiscard]] bool isTTL() const { return (ctime_and_flags & TTL) != 0; }
    [[nodiscard]] bool isContainer() const { return (ctime_and_flags & CONTAINER) != 0; }
    [[nodiscard]] int64_t getCTime() const { return int64_t(ctime_and_flags << NUM_FLAGS) >> NUM_FLAGS; } // sign-extend

    [[nodiscard]] int32_t getNumChildren() const { return num_children; }

    /// Sets EPHEMERAL flag in ctime_and_flags, and assigns ephemeral_or_seq_num_or_ttl.
    void makeEphemeral(int64_t ephemeral_owner);
    /// Similar for TTL.
    void makeTTL(int64_t ttl);
    void makeContainer();
    void setNumChildren(uint32_t new_num_children);
    /// Whether `ctime` fits in the bits of `ctime_and_flags` that are not flags.
    [[nodiscard]] static constexpr bool isValidCTime(int64_t ctime) { return (int64_t(uint64_t(ctime) << NUM_FLAGS) >> NUM_FLAGS) == ctime; }
    void setCTime(int64_t ctime);

    void increaseNumChildren();
    void decreaseNumChildren();

    void setSeqNum(int64_t seq_num);
    void increaseSeqNum();

    [[nodiscard]] int64_t getEphemeralOwner() const
    {
        if (isEphemeral())
            return ephemeral_or_seq_num_or_ttl;
        if (isContainer())
            return CONTAINER_EPHEMERAL_OWNER;
        return 0;
    }
    [[nodiscard]] int64_t getTTL() const { return isTTL() ? ephemeral_or_seq_num_or_ttl : 0; }
    [[nodiscard]] int64_t getSeqNum() const { return (isEphemeral() || isTTL()) ? 0 : ephemeral_or_seq_num_or_ttl; }

    [[nodiscard]] int64_t destroyTime() const
    {
        chassert(isTTL());
        return mtime + getTTL();
    }

    [[nodiscard]] uint64_t calculateDigest(std::string_view path, std::string_view data) const;

    void setResponseStat(Coordination::Stat & response_stat) const;
};

}
