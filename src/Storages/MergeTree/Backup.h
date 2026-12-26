#pragma once

#include <functional>
#include <optional>
#include <base/types.h>
#include <Disks/IDisk.h>

namespace DB
{

struct WriteSettings;

/** Creates a local (at the same mount point) backup (snapshot) directory.
  *
  * In the specified destination directory, it creates hard links on all source-directory files
  *  and in all nested directories, with saving (creating) all relative paths;
  *  and also `chown`, removing the write permission.
  *
  * This protects data from accidental deletion or modification,
  *  and is intended to be used as a simple means of protection against a human or program error,
  *  but not from a hardware failure.
  *
  * If max_level is specified, than only files with depth relative source_path less or equal max_level will be copied.
  *  So, if max_level=0 than only direct file child are copied.
  *
  * If `transaction` is provided, the changes will be added to it instead of performend on disk.
  *
  * If the copy fails, the destination directory is removed (see `removeDirectoryOfFailedCopy`).
  */
    void Backup(
        const DiskPtr & src_disk,
        const DiskPtr & dst_disk,
        const String & source_path,
        const String & destination_path,
        const ReadSettings & read_settings,
        const WriteSettings & write_settings,
        bool make_source_readonly = true,
        std::optional<size_t> max_level = {},
        bool copy_instead_of_hardlinks = false,
        const NameSet & files_to_copy_intead_of_hardlinks = {},
        DiskTransactionPtr disk_transaction = nullptr,
        const std::function<bool()> & may_remove_after_failure = {});

/** Removes the directory `path` that a failed copy has left on `disk` (with `keep_all_shared_data`, by
  *  `IDisk::removeSharedRecursive` that keeps the data shared with other parts).
  *
  * Without `may_remove_after_failure` nobody else writes to the storage, and the directory is removed by its name.
  *
  * With `may_remove_after_failure` (see `MergeTreeData::getRemovalGuardOfFailedCopy`) the storage is shared with other
  *  servers, and the name may refer to a directory of another server by the time of the removal. So the directory is
  *  removed only if the predicate returns true, and only if it is still the directory that had this name before the
  *  predicate was called (see `IDisk::getDirectoryIdentity`): while the predicate holds, only this server writes to
  *  the storage, so that directory is the one that the copy has left, and the removal is refused if another directory
  *  has got the name since then.
  *
  * Returns false if the directory was kept. Throws if the removal fails, also when it is refused because the name
  *  refers to another directory.
  */
bool removeDirectoryOfFailedCopy(
    const DiskPtr & disk, const String & path, bool keep_all_shared_data, const std::function<bool()> & may_remove_after_failure);

}
