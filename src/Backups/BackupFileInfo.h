#pragma once

#include <Core/Types.h>
#include <Common/CopyPolicy.h>
#include <Common/ThreadPool_fwd.h>
#include <Common/Logger.h>
#include <Common/VectorWithMemoryTracking.h>

#include <memory>

namespace DB
{

class IBackup;
class IBackupEntry;
using BackupPtr = std::shared_ptr<const IBackup>;
using BackupEntryPtr = std::shared_ptr<const IBackupEntry>;
using BackupEntries = std::vector<std::pair<String, BackupEntryPtr>>;
struct ReadSettings;
class QueryStatus;
using QueryStatusPtr = std::shared_ptr<QueryStatus>;


/// Information about a file stored in a backup.
struct BackupFileInfo
{
    String file_name;

    UInt64 size = 0;
    UInt128 checksum{0};

    /// for incremental backups
    UInt64 base_size = 0;
    UInt128 base_checksum{0};

    /// `data_file_name`, `data_file_index` and `data_file_copies` are set during backup coordination, by
    /// `BackupCoordinationFileInfos::prepare`, which decides how the files are stored as data files:
    /// - In a deduplicating backup a file which is empty or is taken from the base backup as a whole has no data file.
    ///   Other files with the same size and checksum share one data file: they get the same `data_file_name` and
    ///   `data_file_index`, and also the same `base_size` and `base_checksum`, so they have the same bytes in
    ///   `[base_size, size)`. A reference gets the data file of its target. A file with an `object_key` gets a data file
    ///   too. Which of these files may write the data file, see `hasDataToWrite`.
    /// - In a plain backup every file has its own data file named as the file, empty files and references included.
    ///   The data file of a reference is written by its target as a copy, see `data_file_copies`.

    /// Name of the data file. An empty string means there is no data file.
    String data_file_name;

    /// Identifies the data file, -1 means there is no data file. It is a position in the list of the files of all hosts
    /// sorted by name, not an index into the file infos of one host: of the first file of this data file that is not
    /// a reference, or in a plain backup of the file itself. Every host of `BACKUP ON CLUSTER` computes it on its own, and
    /// it is the key of `IBackupCoordination::startWritingFile`, so all hosts must number the data files the same way.
    size_t data_file_index = static_cast<size_t>(-1);

    /// Index of the pack object holding this data file's bytes when `backup_use_packed_format` is on;
    /// -1 means the data file is its own object (the default and the only value in non-packed backups).
    /// Set during coordination to route writing; the id itself never reaches the manifest.
    Int64 pack_id = -1;

    /// Whether this file is encrypted by an encrypted disk.
    bool encrypted_by_disk = false;

    /// The fields below are set only for some of the files of a backup, but an empty `String` or `Strings` still costs
    /// 24 bytes in every file info, and a backup of millions of files keeps one info per file resident. So they are held
    /// behind pointers and allocated only where they are used. They are two groups rather than one because the two kinds
    /// of file do not overlap: a lightweight snapshot gives every file an object key and no file a reference, so a single
    /// group would be allocated for every file of such a backup only to carry the reference fields it never sets.

    /// Set for a file that is a reference to another file, and for the target of such a file in a plain backup.
    struct ReferenceExtras
    {
        /// Set if this file is just a reference to another file
        String reference_target;

        /// (While writing a backup) if this list is not empty then after writing
        /// `data_file_name` it should be copied to this list of destinations too.
        /// This is used for plain backups.
        Strings data_file_copies;
    };

    /// Set for a file whose data the backup does not store, only the key of the object holding it.
    struct SnapshotExtras
    {
        /// if this file uses lightwegith backup, we only store object key in the metafile.
        String object_key;
    };

    /// Empty for a file that is not a reference. Reading it allocates nothing.
    [[nodiscard]] const String & referenceTarget() const;
    [[nodiscard]] bool isReference() const { return reference_extras && !reference_extras->reference_target.empty(); }
    /// Allocates the group unless `target` is empty.
    void setReferenceTarget(String target);

    /// Empty outside a plain backup, and there for every file that is not the target of a reference.
    [[nodiscard]] const Strings & dataFileCopies() const;
    void addDataFileCopy(String copy_file_name);
    /// Allocates nothing: a group that is not there already holds no copies.
    void clearDataFileCopies();

    /// Empty for a file whose data the backup stores itself. Reading it allocates nothing.
    [[nodiscard]] const String & objectKey() const;
    [[nodiscard]] bool hasObjectKey() const { return snapshot_extras && !snapshot_extras->object_key.empty(); }
    /// Allocates the group unless `key` is empty.
    void setObjectKey(String key);

    /// Whether this file writes its data file to the backup. A reference writes nothing, its target writes the data. A file
    /// with an `object_key` writes nothing, the backup stores only the key. All the other files sharing a data file return
    /// true, and `IBackupCoordination::startWritingFile` lets only one of them write it.
    [[nodiscard]] bool hasDataToWrite() const { return !data_file_name.empty() && !isReference() && !hasObjectKey(); }

    BackupFileInfo() = default;
    /// The copy constructor is defaulted and `DeepCopyPtr` makes it deep-copy, so a copy gets its own groups and keeps
    /// the value semantics the fields had while they were stored inline. The copy assignment is a copy and a move
    /// rather than a list of fields, so that a field added here later is copied without anyone having to remember it;
    /// `RESTORE` needs it, copying infos with `info = it->second;`. The moves must stay declared: without them this
    /// `operator=` would be the only assignment and would call itself.
    BackupFileInfo(const BackupFileInfo &) = default;
    BackupFileInfo & operator=(const BackupFileInfo & other)
    {
        /// The self-check spares a copy, and without one `cert-oop54-cpp` does not accept this.
        if (this != &other)
            *this = BackupFileInfo(other);
        return *this;
    }
    BackupFileInfo(BackupFileInfo &&) noexcept = default;
    BackupFileInfo & operator=(BackupFileInfo &&) noexcept = default;

    struct LessByFileName
    {
        bool operator()(const BackupFileInfo & lhs, const BackupFileInfo & rhs) const { return (lhs.file_name < rhs.file_name); }
        bool operator()(const BackupFileInfo * lhs, const BackupFileInfo * rhs) const { return (lhs->file_name < rhs->file_name); }
    };

    struct EqualByFileName
    {
        bool operator()(const BackupFileInfo & lhs, const BackupFileInfo & rhs) const { return (lhs.file_name == rhs.file_name); }
        bool operator()(const BackupFileInfo * lhs, const BackupFileInfo * rhs) const { return (lhs->file_name == rhs->file_name); }
    };

    struct LessBySizeOrChecksum
    {
        bool operator()(const BackupFileInfo & lhs, const BackupFileInfo & rhs) const
        {
            return (lhs.size < rhs.size) || (lhs.size == rhs.size && lhs.checksum < rhs.checksum);
        }
    };

    /// Note: this format doesn't allow to parse data back.
    /// Must be used only for debugging purposes.
    [[nodiscard]] String describe() const;

private:
    /// `DeepCopyPtr` rather than `unique_ptr`, so that a copy of an info gets its own groups rather than failing to
    /// compile: `DeepCopyPtr` deep-copies the pointed object.
    DeepCopyPtr<std::unique_ptr<ReferenceExtras>> reference_extras;
    DeepCopyPtr<std::unique_ptr<SnapshotExtras>> snapshot_extras;
};

using BackupFileInfos = std::vector<BackupFileInfo>;

/// The file infos and the entries they were built for, indexed the same way. The entries come back
/// without their names: a name lives in the file info it was moved into, and nowhere else. The type
/// says so, so that a later read of a name is a compile error rather than an empty string.
struct BackupFileInfosAndEntries
{
    BackupFileInfos file_infos;
    std::vector<BackupEntryPtr> entries;
};

/// Builds a BackupFileInfo for a specified backup entry.
BackupFileInfo buildFileInfoForBackupEntry(String file_name, const BackupEntryPtr & backup_entry, const BackupPtr & base_backup, const ReadSettings & read_settings, LoggerPtr log);

/// Builds the file infos for the entries. Consumes `backup_entries`.
BackupFileInfosAndEntries buildFileInfosForBackupEntries(BackupEntries && backup_entries, const BackupPtr & base_backup, const ReadSettings & read_settings, ThreadPool & thread_pool, QueryStatusPtr process_list_element);

/// Selects the members of each PackedFilesIO ".packed" object from this host's `file_infos`, index-aligned with its
/// backup entries. The outer index is pack_id; the inner values are indices into `file_infos`, one per data file: its
/// first entry in `file_infos`, whose bytes the pack stores.
VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>> selectPackMembers(const BackupFileInfos & file_infos);

}
