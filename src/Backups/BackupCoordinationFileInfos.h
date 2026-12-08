#pragma once

#include <Backups/BackupDataFileNameGeneratorType.h>
#include <Backups/BackupFileInfo.h>

#include <functional>
#include <map>
#include <memory>
#include <unordered_map>
#include <unordered_set>


namespace DB
{

/// Hosts use this class to coordinate lists of files they are going to write to a backup.
/// Because different hosts shouldn't write the same file twice and or even files with different names but with the same checksum.
/// Also the initiator of the BACKUP query uses this class to get a whole list of files written by all hosts to write that list
/// as a part of the contents of the .backup file (the backup metadata file).
class BackupCoordinationFileInfos
{
public:
    /// plain_backup sets that we're writing a plain backup, which means all duplicates are written as is, and empty files are written as is.
    /// (For normal backups only the first file amongst duplicates is actually stored, and empty files are not stored).
    struct Config
    {
        bool plain_backup;
        BackupDataFileNameGeneratorType data_file_name_generator;
        size_t data_file_name_prefix_length;

        /// See BackupSettings::backup_use_packed_format.
        bool use_packed_format = false;
        UInt64 pack_size = 0;      /// Size a pack object is filled up to, its front index included; a lone file can exceed it by one index header and entry.
        UInt64 pack_min_size = 0;  /// Data files with a physical size below this get packed; others stay their own object.
    };

    explicit BackupCoordinationFileInfos(const Config & config_)
        : config(config_)
    {
    }

    /// Adds file infos for the specified host.
    void addFileInfos(BackupFileInfos && file_infos, const String & host_id);

    /// Returns file infos for the specified host after preparation.
    /// Returned by reference; the referenced storage is immutable after prepare() (see addFileInfos()).
    const BackupFileInfos & getFileInfos(const String & host_id) const;

    /// Iterates the file infos of all hosts in place, without copying them into a vector.
    void forEachFileInfoForAllHosts(const std::function<void(const BackupFileInfo &)> & callback) const;

    /// Returns the number of data files written to the backup, see `IBackup::getNumEntries`.
    /// For a normal backup that's one data file per distinct size and checksum, excluding empty files and files
    /// taken from the base backup as a whole. For a plain backup every file is written as is, so that's the number
    /// of all files, including empty files and the copies written for references.
    /// A pack counts as one data file and its members as none, see `assignPacks`.
    size_t getNumEntries() const;

    /// Returns the total size of the data files counted by `getNumEntries`, without the parts taken from
    /// the base backup, see `IBackup::getSizeOfEntries`.
    UInt64 getSizeOfEntries() const;

private:
    void prepare() const;

    /// Bin-packs representative data files smaller than config.pack_min_size into packs filled up to config.pack_size
    /// and sets BackupFileInfo::pack_id of them and their duplicates. Runs after dedup and reference resolution.
    /// Counts each pack as one entry sized as the whole object, in place of its members.
    void assignPacks() const;

    /// before preparation
    const Config config;

    mutable std::unordered_map<String, BackupFileInfos> file_infos;

    /// after preparation
    mutable bool prepared = false;
    mutable std::vector<BackupFileInfo *> file_infos_for_all_hosts;
    mutable size_t num_entries{};
    mutable UInt64 size_of_entries{};
};

}
