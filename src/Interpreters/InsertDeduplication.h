#pragma once

#include <cstddef>
#include <memory>
#include <Processors/Chunk.h>
#include <Core/Block.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/StorageIDMaybeEmpty.h>
#include <Core/Block_fwd.h>
#include <Common/PODArray_fwd.h>
#include <Common/PaddedSpan.h>

#include <Common/Logger.h>
#include <base/defines.h>


namespace DB
{
class InsertDependenciesBuilder;
using InsertDependenciesBuilderConstPtr = std::shared_ptr<const InsertDependenciesBuilder>;

struct DeduplicationHash
{
    enum class HashType : uint8_t
    {
        SYNC = 0,
        ASYNC = 1,
        UNIFIED = 2,
    };

    DeduplicationHash(UInt128 hash_, std::string partition_id_, HashType htype);

    static DeduplicationHash createUnifiedHash(UInt128 hash, std::string partition_id);

    DeduplicationHash(const DeduplicationHash & other) = default;
    DeduplicationHash(DeduplicationHash && other) = default;
    DeduplicationHash & operator =(const DeduplicationHash & other) = default;
    DeduplicationHash & operator =(DeduplicationHash && other) = default;

    /// It returns string representation of the hash
    [[nodiscard]] std::string getBlockId() const;
    /// It returns full path to the hash file on keeper
    [[nodiscard]] std::string getPath(const std::string & storage_path) const;

    void setConflictPartName(const std::string & part_name);
    [[nodiscard]] bool hasConflictPartName() const;
    [[nodiscard]] std::string getConflictPartName() const;

    UInt128 hash = 0;
    std::string partition_id;
    HashType hash_type = HashType::UNIFIED;

    std::optional<std::string> conflicted_part_name;
};


std::vector<std::string> getDeduplicationBlockIds(const std::vector<DeduplicationHash> & deduplication_hashes);
std::vector<std::string> getDeduplicationPaths(const std::string & storage_path, const std::vector<DeduplicationHash> & deduplication_hashes);


class DeduplicationInfo : public ChunkInfo
{
protected:
    // InsertDependenciesBuilder::createChainForDeduplicationRetry needs access to private members
    friend class InsertDependenciesBuilder;
    /// src/Storages/MergeTree/tests/gtest_async_inserts.cpp
    friend std::vector<Int64> testSelfDeduplicate(const std::vector<Int64> & data, std::vector<size_t> offsets, std::vector<String> hashes);
    friend std::vector<String> testSelfDeduplicateStrings(std::vector<String> data, std::vector<size_t> offsets, std::vector<String> hashes);
    friend std::vector<String> testPrewarmDataHashes(std::vector<String> data, std::vector<size_t> offsets);
    friend std::vector<String> testPrewarmFilterToPartition(const std::vector<String> & data, std::vector<size_t> token_offsets, const std::vector<UInt64> & row_to_partition, size_t num_partitions, bool prewarm);
    friend bool testPrewarmPopulatesCache(std::vector<String> data, std::vector<size_t> token_offsets, const std::vector<UInt64> & row_to_partition, size_t num_partitions);
    friend bool testPrewarmDisabledIsNoop(const std::vector<String> & data, std::vector<size_t> token_offsets);

public:
    using Ptr = std::shared_ptr<DeduplicationInfo>;

    DeduplicationInfo(const DeduplicationInfo & other);
    DeduplicationInfo(DeduplicationInfo && other) = default;

    static Ptr create(bool async_insert_);

    ChunkInfo::Ptr merge(const ChunkInfo::Ptr & right) const override;
    Ptr mergeSelf(const Ptr & right) const;

    ChunkInfo::Ptr clone() const override;
    Ptr cloneSelf() const;

    bool isAsyncInsert() const { return is_async_insert; }
    bool isDisabled() const { return disabled; }
    struct FilterResult
    {
        std::shared_ptr<Block> filtered_block = nullptr;
        Ptr deduplication_info = nullptr;
        size_t removed_rows = 0;
        size_t removed_tokens = 0;
    };
    FilterResult deduplicateSelf(bool deduplication_enabled, const std::string & partition_id, ContextPtr context) const;
    FilterResult deduplicateBlock(const std::vector<std::string> & existing_block_ids, const std::string & partition_id, ContextPtr context) const;

    /// `deduplication_enabled` mirrors the flag the sink passes to `deduplicateSelf`: when the target
    /// table does not deduplicate, no token is attributed to a partition and the drift check inside
    /// must not reject the insert. It is trailing and defaults to the fail-close value (`true`, the
    /// check active) so that the signature stays source-compatible with the previous one - the unit
    /// tests are compiled against the code without this fix by the bugfix validation job.
    Ptr filterToPartition(PaddedSpan<const UInt64> row_to_partition, size_t partition_index, bool deduplication_enabled = true) const;

    std::vector<DeduplicationHash> getDeduplicationHashes(const std::string & partition_id, bool deduplication_enabled) const;

    void prewarmDataHashes() const;

    size_t getCount() const;
    size_t getRows() const;

    std::pair<std::string, size_t> debug(size_t offset) const;
    std::string debug() const;

    // if the user token is empty, the unified hash of the data is computed later from the block
    void setUserToken(const String & token, size_t count);
    /// Equal data is not a duplicate from now on, only the same user token is.
    void ignoreDataHashes();

    /// The table changes the rows before it splits them into partitions. If duplicates are removed, the partition
    /// of the other rows is calculated again, from the original rows, and needs the same change.
    using PrepareRows = std::function<void(Block &)>;
    void setPrepareRows(PrepareRows prepare_rows_) { prepare_rows = std::move(prepare_rows_); }
    void prepareRows(Block & block) const { if (prepare_rows) prepare_rows(block); }
    void setSourceBlockNumber(size_t block_number);
    void setRootViewID(const StorageIDMaybeEmpty & id);

    void setViewID(const StorageID & id);
    void setViewBlockNumber(size_t block_number);

    void setInsertDependencies(InsertDependenciesBuilderConstPtr insert_dependencies_);
    void updateOriginalBlock(const Chunk & chunk, SharedHeader header);

    /// Compute and cache the data hashes of all tokens while `original_block` still matches
    /// `offsets`. Must be called before handing the info to a nested INSERT pipeline (an `Alias`
    /// hop) whose squashing and `AddDeduplicationInfoTransform` re-anchor `original_block` to the
    /// chunks of that pipeline: a dependent view with a row-count-changing inner query makes those
    /// chunks differ from the rows the offsets describe, and a hash computed after such
    /// re-anchoring would read out of the block's bounds.
    void cacheDataHashes() const;

    /// Memoizing overload for the `Alias` hop. `RestoreChunkInfosTransform` clones the same
    /// source-level info onto every output chunk of a row-count-changing view, and the clones do
    /// not share `data_hash_batch` (tokens are copied by value). Caching per chunk would re-hash
    /// the whole source block once per emitted chunk - O(source_rows * output_chunks). All those
    /// clones carry the same `original_block` and `offsets` and differ only in view-block numbers,
    /// which do not affect the hashed range, so the per-token hashes are computed once for a given
    /// block and reused across its clones.
    struct DataHashCache
    {
        std::shared_ptr<Block> block;
        std::vector<size_t> offsets;
        std::vector<std::optional<UInt128>> hashes;
    };
    void cacheDataHashes(DataHashCache & cache) const;

    const std::vector<StorageIDMaybeEmpty> & getVisitedViews() const;

private:
    explicit DeduplicationInfo(bool async_insert_);

    /// Column-major hash of every token that still needs one, in a single pass over the columns.
    void calculateDataHashes() const;

    /// The token's column-major data hash, computing the batch on first demand. Used by the
    /// unified path for the tokens which carry no user token.
    UInt128 getDataHash(size_t offset) const;
    DeduplicationHash getBlockUnifiedHash(size_t offset, const std::string & partition_) const;


    Ptr cloneSelfFilterImpl() const;
    std::set<size_t> filterSelf(const String & partition_id) const;
    std::set<size_t> filterOriginal(const std::vector<std::string> & collisions, const String & partition_id) const;
    FilterResult filterImpl(const std::set<size_t> & collision_offsets) const;

    Ptr cloneMergeImpl() const;

    FilterResult recalculateBlock(FilterResult && filtered, const std::string & partition_id, ContextPtr context) const;
    void truncateTokensForRetry();
    Block goRetry(SharedHeader && header, Chunk && filtered_data, Ptr filtered_info, const std::string & partition_id, ContextPtr context) const;

    size_t getTokenBegin(size_t pos) const;
    size_t getTokenEnd(size_t pos) const;
    size_t getTokenRows(size_t pos) const;

    std::vector<std::pair<UInt128, std::vector<size_t>>> buildOffsetsMapImpl(const std::string & partition_id) const;
    std::unordered_map<std::string, std::vector<size_t>> buildBlockIdToOffsetsMap(const std::string & partition_id) const;

    enum class Level
    {
        SOURCE,
        VIEW,
    };

    LoggerPtr logger = getLogger("DedupInfo");
    size_t instance_id = 0;
    bool is_async_insert = false;


    InsertDependenciesBuilderConstPtr insert_dependencies;

    /// When true, no deduplication is performed
    bool disabled = false;

    mutable Level level = Level::SOURCE;

    struct TokenDefinition
    {
        // if by_user is set, the block id is a hash of this string extended with extra tokens;
        // when it is empty, the unified column-wise hash of the data is used instead
        std::string by_user;

        std::optional<UInt128> data_hash_batch;

        struct Extra
        {
            enum Type
            {
                SOURCE_ID,
                SOURCE_NUMBER,
                VIEW_ID,
                VIEW_NUMBER,
            };

            Type type;

            using Range = std::pair<size_t, size_t>;
            std::variant<Range, StorageIDMaybeEmpty> value_variant;

            bool operator==(const Extra & other) const;
            static Extra asSourceID(const StorageIDMaybeEmpty & id);
            static Extra asSourceNumber(uint64_t number);
            static Extra asViewID(const StorageIDMaybeEmpty & id);
            static Extra asViewNumber(uint64_t number);
            [[nodiscard]] std::string debug() const;
            [[nodiscard]] std::string toString() const;
            // when debug=false it takes the right boundary for Range types
            // that supports backward compatibility with previous squasing/mergind logic
            // when the right token was used
            [[nodiscard]] std::string toStringImpl(bool debug = false) const;
        };

        std::vector<Extra> extra_tokens;

        static TokenDefinition asUserToken(std::string token);

        [[nodiscard]] std::string debug() const;
        [[nodiscard]] bool empty() const;
        [[nodiscard]] bool canBeExtended(const TokenDefinition & right) const;
        void doExtend(const TokenDefinition & right);
        bool operator==(const TokenDefinition & other) const;
    };

    void addExtraPart(const TokenDefinition::Extra & extra);

    mutable std::vector<TokenDefinition> tokens;
    std::vector<size_t> offsets; // points to the last row for each offset

    /// Mutable because getDeduplicationHashes releases columns after caching all hashes.
    mutable std::shared_ptr<Block> original_block;
    StorageIDMaybeEmpty original_block_view_id;

    std::vector<StorageIDMaybeEmpty> visited_views;

    StorageIDMaybeEmpty retried_view_id;

    PrepareRows prepare_rows;
};

}
