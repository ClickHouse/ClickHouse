#include <base/pathToString.h>
#include <Storages/MergeTree/Backup.h>

#include <Common/Exception.h>
#include <Common/ErrnoException.h>
#include <Common/logger_useful.h>
#include <Disks/IDiskTransaction.h>
#include <string>
#include <cerrno>


namespace DB
{

namespace ErrorCodes
{
    extern const int TOO_DEEP_RECURSION;
    extern const int DIRECTORY_ALREADY_EXISTS;
}

namespace
{

void BackupImpl(
    const DiskPtr & src_disk,
    const DiskPtr & dst_disk,
    IDiskTransaction * transaction,
    const String & source_path,
    const String & destination_path,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings,
    bool make_source_readonly,
    size_t level,
    std::optional<size_t> max_level,
    bool copy_instead_of_hardlinks,
    const NameSet & files_to_copy_instead_of_hardlinks)
{
    if (max_level && level > *max_level)
        return;

    if (level >= 1000)
        throw DB::Exception(DB::ErrorCodes::TOO_DEEP_RECURSION, "Too deep recursion");

    if (transaction)
        transaction->createDirectories(destination_path);
    else
        dst_disk->createDirectories(destination_path);

    for (auto it = src_disk->iterateDirectory(source_path); it->isValid(); it->next())
    {
        auto source = it->path();
        auto destination = pathFromString(destination_path) / pathFromString(it->name());

        if (!src_disk->existsDirectory(source))
        {
            if (make_source_readonly)
            {
                if (transaction)
                    transaction->setReadOnly(source);
                else
                    src_disk->setReadOnly(source);
            }
            if (copy_instead_of_hardlinks || files_to_copy_instead_of_hardlinks.contains(it->name()))
            {
                if (transaction)
                    transaction->copyFile(source, pathToGenericString(destination), read_settings, write_settings);
                else
                    src_disk->copyFile(source, *dst_disk, pathToGenericString(destination), read_settings, write_settings);
            }
            else
            {
                if (transaction)
                    transaction->createHardLink(source, pathToGenericString(destination));
                else
                    src_disk->createHardLink(source, pathToGenericString(destination));
            }
        }
        else
        {
            BackupImpl(
                src_disk,
                dst_disk,
                transaction,
                source,
                pathToGenericString(destination),
                read_settings,
                write_settings,
                make_source_readonly,
                level + 1,
                max_level,
                copy_instead_of_hardlinks,
                files_to_copy_instead_of_hardlinks);
        }
    }
}

class CleanupOnFail
{
public:
    explicit CleanupOnFail(std::function<void()> && cleaner_)
        : cleaner(cleaner_)
    {}

    ~CleanupOnFail()
    {
        if (!is_success)
        {
            /// We are trying to handle race condition here. So if we was not
            /// able to backup directory try to remove garbage, but it's ok if
            /// it doesn't exist.
            try
            {
                cleaner();
            }
            catch (...)
            {
                tryLogCurrentException(__PRETTY_FUNCTION__);
            }
        }
    }

    void success()
    {
        is_success = true;
    }

private:
    std::function<void()> cleaner;
    bool is_success{false};
};
}

bool removeDirectoryOfFailedCopy(
    const DiskPtr & disk, const String & path, bool keep_all_shared_data, const std::function<bool()> & may_remove_after_failure)
{
    if (!may_remove_after_failure)
    {
        if (keep_all_shared_data)
            disk->removeSharedRecursive(path, /*keep_all_shared_data=*/ true, {});
        else
            disk->removeRecursive(path);
        return true;
    }

    /// The order matters: the identity is taken before the predicate is called. If the predicate holds afterwards,
    /// this server has been the only one that writes to the storage since before the copy, so the directory that had
    /// the name a moment ago is the one that the copy has left. What the name refers to after the predicate was called
    /// is not known: the lease may be lost right after, and a refresh of the disk may bring a directory of the next
    /// leader under the same name.
    const auto identity = disk->getDirectoryIdentity(path);

    if (!may_remove_after_failure())
    {
        LOG_WARNING(getLogger("Backup"), "Keeping directory {} after a failed copy: it may no longer be ours to remove",
            DB::fullPath(disk, path));
        return false;
    }

    if (!identity)
    {
        /// The copy has failed before it created the directory. If there is a directory nevertheless, it is not
        /// known to be the one of the copy (it has appeared just now, or it cannot be told from another one),
        /// and so it is not removed by its name.
        if (!disk->existsDirectory(path))
            return true;

        LOG_WARNING(getLogger("Backup"), "Keeping directory {} after a failed copy: it cannot be told from a directory of another server",
            DB::fullPath(disk, path));
        return false;
    }

    auto transaction = disk->createTransaction();
    transaction->expectDirectoryIdentity(path, *identity);
    if (keep_all_shared_data)
        transaction->removeSharedRecursive(path, /*keep_all_shared_data=*/ true, {});
    else
        transaction->removeRecursive(path);
    transaction->commit();
    return true;
}

/// src_disk and dst_disk can be the same disk when local backup.
/// copy_instead_of_hardlinks must be true when remote backup.
void Backup(
    const DiskPtr & src_disk,
    const DiskPtr & dst_disk,
    const String & source_path,
    const String & destination_path,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings,
    bool make_source_readonly,
    std::optional<size_t> max_level,
    bool copy_instead_of_hardlinks,
    const NameSet & files_to_copy_intead_of_hardlinks,
    DiskTransactionPtr disk_transaction,
    const std::function<bool()> & may_remove_after_failure)
{
    /// See `removeDirectoryOfFailedCopy`. Once the removal is refused, or is not known to be done on a storage shared
    /// with other servers, the destination is no longer ours to write either: a retry would write into a directory
    /// that may belong to another server by now, next to the leftovers of the failed attempt.
    bool destination_kept = false;
    auto remove_destination = [&](bool keep_all_shared_data)
    {
        destination_kept = static_cast<bool>(may_remove_after_failure);
        if (removeDirectoryOfFailedCopy(dst_disk, destination_path, keep_all_shared_data, may_remove_after_failure))
            destination_kept = false;
    };

    if (dst_disk->existsFileOrDirectory(destination_path) && !dst_disk->isDirectoryEmpty(destination_path))
    {
        throw DB::Exception(ErrorCodes::DIRECTORY_ALREADY_EXISTS, "Directory {} already exists and is not empty.",
                            DB::fullPath(dst_disk, destination_path));
    }

    size_t try_no = 0;
    const size_t max_tries = 10;

    /** Files in the directory can be permanently added and deleted.
      * If some file is deleted during an attempt to make a backup, then try again,
      * because it's important to take into account any new files that might appear.
      * A retry is made only if the destination of the failed attempt has been removed: when the removal was refused
      * (`destination_kept`), or when this server may no longer write there, the error of the attempt is rethrown.
      */
    auto may_retry = [&]
    {
        return !destination_kept && (!may_remove_after_failure || may_remove_after_failure());
    };

    while (true)
    {
        try
        {
            if (disk_transaction)
            {
                BackupImpl(
                    src_disk,
                    dst_disk,
                    disk_transaction.get(),
                    source_path,
                    destination_path,
                    read_settings,
                    write_settings,
                    make_source_readonly,
                    /* level= */ 0,
                    max_level,
                    copy_instead_of_hardlinks,
                    files_to_copy_intead_of_hardlinks
                    );
            }
            else if (copy_instead_of_hardlinks)
            {
                CleanupOnFail cleanup([&]() { remove_destination(/*keep_all_shared_data=*/ false); });
                src_disk->copyDirectoryContent(source_path, dst_disk, destination_path, read_settings, write_settings, /*cancellation_hook=*/{});
                cleanup.success();
            }
            else
            {
                /// Note: this code will create garbage on s3. We should always remove `copy_instead_of_hardlinks` files.
                /// The third argument of `removeSharedRecursive` should be a list of exceptions, but (looks like) it is
                /// ignored for keep_all_shared_data = true.
                CleanupOnFail cleanup([&, keep_all_shared_data = dst_disk->supportZeroCopyReplication()]()
                {
                    remove_destination(keep_all_shared_data);
                });
                BackupImpl(
                    src_disk,
                    dst_disk,
                    disk_transaction.get(),
                    source_path,
                    destination_path,
                    read_settings,
                    write_settings,
                    make_source_readonly,
                    /* level= */ 0,
                    max_level,
                    /* copy_instead_of_hardlinks= */ false,
                    files_to_copy_intead_of_hardlinks);
                cleanup.success();
            }
        }
        catch (const DB::ErrnoException & e)
        {
            if (e.getErrno() != ENOENT)
                throw;

            ++try_no;
            if (try_no == max_tries || !may_retry())
                throw;

            continue;
        }
        catch (const fs::filesystem_error & e)
        {
            if (e.code() == std::errc::no_such_file_or_directory)
            {
                ++try_no;
                if (try_no == max_tries || !may_retry())
                    throw;
                continue;
            }
            throw;
        }

        break;
    }
}

}
