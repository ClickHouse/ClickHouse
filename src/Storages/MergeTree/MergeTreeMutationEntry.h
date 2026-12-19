#pragma once

#include <map>
#include <memory>
#include <optional>
#include <base/types.h>
#include <Disks/IDisk.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Storages/MutationCommands.h>
#include <Common/TransactionID.h>


namespace DB
{
class IBackupEntry;
class WriteBuffer;
struct StorageInMemoryMetadata;
using StorageMetadataPtr = std::shared_ptr<const StorageInMemoryMetadata>;

/// A mutation entry for non-replicated MergeTree storage engines.
/// Stores information about mutation in file mutation_*.txt.
struct MergeTreeMutationEntry
{
    time_t create_time = 0;
    std::shared_ptr<MutationCommands> commands;

    DiskPtr disk;
    String path_prefix;
    String file_name;
    bool is_temp = false;

    /// True once this in-memory entry is the canonical owner of the on-disk
    /// `mutation_*.txt` file. Set when the entry is registered in
    /// `current_mutations_by_version` or loaded from disk by `loadMutations`.
    /// If this stays `false` at destruction (e.g. `commit` succeeded but the
    /// caller threw before registering, see `StorageMergeTree::prepareMutationEntry`
    /// and `StorageMergeTree::addPreparedMutationEntry`), the destructor
    /// removes the orphaned file so `loadMutations` cannot replay a stale
    /// mutation against rolled-back metadata. See #80648.
    bool is_registered = false;

    /// This flag is set periodically in a background thread.
    /// If it is true, then mutation is done. If it is false,
    /// then mutation may be already done but not processed by this thread.
    bool is_done = false;

    /// Time when the mutation was observed as done. Tracked in memory only (not persisted
    /// in the mutation file): zero if the mutation is not done yet or if it was completed
    /// before the table was loaded (e.g. before a server restart).
    time_t finish_time = 0;

    /// The number of rows affected by each command of the mutation in the parts mutated so far.
    VectorWithMemoryTracking<UInt64> affected_rows_by_command;

    UInt64 block_number = 0;

    String latest_failed_part;
    MergeTreePartInfo latest_failed_part_info;
    time_t latest_fail_time = 0;
    String latest_fail_reason;
    String latest_fail_error_code_name;

    /// ID of transaction which has created mutation.
    TransactionID tid = Tx::NonTransactionalTID;
    /// CSN of transaction which has created mutation
    /// or UnknownCSN if it's not committed (yet) or RolledBackCSN if it's rolled back or NonTransactionalCSN if there is no transaction.
    CSN csn = Tx::UnknownCSN;

    /// Sizes for selecting the mutations of one mutate task (see `StorageMergeTree::selectPartsToMutate`), with the metadata
    /// snapshot they were evaluated with. Each change of the metadata publishes a new snapshot, so a size is valid only for
    /// the same snapshot object. The pointer is held, so that a newer snapshot cannot get the address of a freed one.
    /// In memory only, guarded by `currently_processing_in_background_mutex`.
    /// What the commands of this mutation add to the predicate of a batch, see `evaluateMutationCommandsSizeInBatch`.
    std::optional<std::pair<StorageMetadataPtr, size_t>> commands_size;
    /// Whether the batch of mutations from this one to the one with the given block number passes the size check of the mutate task,
    /// for the metadata snapshot `batch_fits_metadata`.
    std::map<UInt64, bool> batch_fits;
    StorageMetadataPtr batch_fits_metadata;

    /// Create a new entry and write it to a temporary file.
    MergeTreeMutationEntry(MutationCommands commands_, DiskPtr disk, const String & path_prefix_, UInt64 tmp_number,
                           const TransactionID & tid_, const WriteSettings & settings);
    MergeTreeMutationEntry(const MergeTreeMutationEntry &) = delete;
    /// Must clear the moved-from ownership token (`file_name`, `is_temp`,
    /// `is_registered`); a defaulted move leaves `file_name` unspecified (SSO
    /// often keeps it) so the source would destruct as a spurious owner and
    /// remove the file the destination just took over.
    MergeTreeMutationEntry(MergeTreeMutationEntry &&) noexcept;

    /// Commit entry and rename it to a permanent file.
    void commit(UInt64 block_number_);

    void removeFile();

    /// Rewrites the file with the `csn:` line through a temporary file. `sync_directory` is
    /// `fsync_part_directory`: it fsyncs the mutations directory after the rename.
    void writeCSN(CSN csn_, bool sync_directory);

    [[nodiscard]] std::shared_ptr<const IBackupEntry> backup() const;

    static String versionToFileName(UInt64 block_number_);
    static UInt64 tryParseFileName(const String & file_name_);
    static UInt64 parseFileName(const String & file_name_);

    /// Load an existing entry.
    MergeTreeMutationEntry(DiskPtr disk_, const String & path_prefix_, const String & file_name_);

    ~MergeTreeMutationEntry();

private:
    /// Serializes everything except the `csn:` line, in the format the loading constructor reads.
    void writeRecord(WriteBuffer & out) const;
};

}
