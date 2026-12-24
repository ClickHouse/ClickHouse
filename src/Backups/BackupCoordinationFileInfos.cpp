#include <Backups/BackupCoordinationFileInfos.h>
#include <Backups/BackupUtils.h>
#include <Backups/getBackupDataFileName.h>
#include <IO/PackedFilesWriter.h>
#include <Common/FailPoint.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/quoteString.h>
#include <Common/Exception.h>
#include <Common/VectorWithMemoryTracking.h>

#include <tuple>


namespace DB
{

namespace ErrorCodes
{
    extern const int BACKUP_ENTRY_ALREADY_EXISTS;
    extern const int LOGICAL_ERROR;
    extern const int MEMORY_LIMIT_EXCEEDED;
}

namespace FailPoints
{
    extern const char backup_coordination_prepare_memory_limit_exceeded[];
}


void BackupCoordinationFileInfos::addFileInfos(BackupFileInfos && file_infos_, const String & host_id_)
{
    if (prepared)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "addFileInfos() must not be called after preparing");
    file_infos.emplace(host_id_, std::move(file_infos_));
}

const BackupFileInfos & BackupCoordinationFileInfos::getFileInfos(const String & host_id_) const
{
    prepare();
    auto it = file_infos.find(host_id_);
    if (it == file_infos.end())
    {
        static const BackupFileInfos empty;
        return empty;
    }
    /// Safe to return by reference: after prepare() the per-host vectors are never mutated (addFileInfos() throws
    /// once prepared), and file_infos_for_all_hosts already holds raw pointers into them.
    return it->second;
}

void BackupCoordinationFileInfos::forEachFileInfoForAllHosts(const std::function<void(const BackupFileInfo &)> & callback) const
{
    prepare();
    for (const auto * file_info : file_infos_for_all_hosts)
        callback(*file_info);
}

namespace
{

/// copy all the file infos that are shared between reference target and source
void copyFileInfoToReference(const BackupFileInfo & target, BackupFileInfo & reference)
{
    reference.size = target.size;
    reference.checksum = target.checksum;
    reference.base_size = target.base_size;
    reference.base_checksum = target.base_checksum;
    reference.encrypted_by_disk = target.encrypted_by_disk;
}

/// The names of the data files that `prepare` makes grow with the number of files.
void checkMemoryLimitInPrepare(size_t num_processed_infos)
{
    /// Fails at the first file info, where the check below checks the limit too, and is suppressed where the memory tracker
    /// would not throw either.
    fiu_do_on(FailPoints::backup_coordination_prepare_memory_limit_exceeded,
    {
        if (!LockMemoryExceptionInThread::isBlocked(VariableContext::Global, true) && !std::uncaught_exceptions())
            throw Exception(ErrorCodes::MEMORY_LIMIT_EXCEEDED, "Injecting memory limit exceeded while preparing the file infos of a backup");
    });

    BackupUtils::checkMemoryLimitPeriodically(num_processed_infos);
}

/// Sets `data_file_index` of every file of a non-plain backup that has data of its own (it is not a reference, not empty,
/// and not taken from the base backup as a whole) to the position of the first such file with the same size and
/// checksum in `file_infos_sorted_by_name`. The positions are sorted rather than mapped from the size and checksum, so it
/// holds only 8 bytes per such file, and only until it returns.
void assignDataFileIndices(const std::vector<BackupFileInfo *> & file_infos_sorted_by_name)
{
    const auto has_own_data = [](const BackupFileInfo & info) { return info.reference_target.empty() && info.size != info.base_size; };

    size_t num_files_with_own_data = 0;
    for (const auto * info : file_infos_sorted_by_name)
        num_files_with_own_data += has_own_data(*info);

    /// May throw on the memory limit, so it is filled and sorted before anything is written to the file infos.
    VectorWithMemoryTracking<size_t> positions;
    positions.reserve(num_files_with_own_data);
    for (size_t i = 0; i != file_infos_sorted_by_name.size(); ++i)
    {
        if (has_own_data(*file_infos_sorted_by_name[i]))
            positions.push_back(i);
    }

    std::sort(positions.begin(), positions.end(), [&](size_t lhs, size_t rhs)
    {
        const auto & lhs_info = *file_infos_sorted_by_name[lhs];
        const auto & rhs_info = *file_infos_sorted_by_name[rhs];
        return std::tie(lhs_info.size, lhs_info.checksum, lhs) < std::tie(rhs_info.size, rhs_info.checksum, rhs);
    });

    /// Now the files with the same size and checksum are adjacent, and the first of them has the smallest position.
    size_t run_begin = 0;
    for (size_t k = 0; k != positions.size(); ++k)
    {
        auto & info = *file_infos_sorted_by_name[positions[k]];
        const auto & first_info = *file_infos_sorted_by_name[positions[run_begin]];
        if (info.size != first_info.size || info.checksum != first_info.checksum)
            run_begin = k;
        info.data_file_index = positions[run_begin];
    }
}

}

void BackupCoordinationFileInfos::prepare() const
{
    if (prepared)
        return;

    /// After a failure `prepare` runs again: the cleanup of the backup lists the files to remove through it
    /// (see `BackupImpl::tryRemoveAllFiles`). So it starts from scratch, and every field of the infos it sets is set again.
    file_infos_for_all_hosts.clear();

    /// Make a list of all file infos from all hosts.
    size_t total_num_infos = 0;
    for (const auto & [_, infos] : file_infos)
        total_num_infos += infos.size();

    file_infos_for_all_hosts.reserve(total_num_infos);
    for (auto & [_, infos] : file_infos)
        for (auto & info : infos)
            file_infos_for_all_hosts.emplace_back(&info);

    /// Sort the list of all file infos by file name (file names must be unique).
    std::sort(file_infos_for_all_hosts.begin(), file_infos_for_all_hosts.end(), BackupFileInfo::LessByFileName{});

    auto adjacent_it = std::adjacent_find(file_infos_for_all_hosts.begin(), file_infos_for_all_hosts.end(), BackupFileInfo::EqualByFileName{});
    if (adjacent_it != file_infos_for_all_hosts.end())
    {
        throw Exception(
            ErrorCodes::BACKUP_ENTRY_ALREADY_EXISTS, "Entry {} added multiple times to backup", quoteString((*adjacent_it)->file_name));
    }

    num_entries = 0;
    size_of_entries = 0;

    std::vector<BackupFileInfo *> unresolved_references;

    /// A reference is resolved through the info of the file it points at, so only those files have to be looked up by
    /// name. Collected first, because a reference can point at a file that comes later. Most backups have no references
    /// at all, and then the map below stays empty instead of holding an entry per file of the backup.
    std::unordered_set<std::string_view> reference_targets;
    for (const auto * info : file_infos_for_all_hosts)
    {
        if (!info->reference_target.empty())
            reference_targets.emplace(info->reference_target);
    }
    std::unordered_map<std::string_view, BackupFileInfo *> file_name_to_info;
    file_name_to_info.reserve(reference_targets.size());

    const auto handle_unresolved_references = [&](const auto & try_resolve_reference)
    {
        for (auto * reference : unresolved_references)
        {
            if (!try_resolve_reference(*reference))
                throw DB::Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Couldn't resolve reference {} with target {}",
                    reference->file_name,
                    reference->reference_target);
        }
    };

    if (config.plain_backup)
    {
        const auto try_resolve_reference = [&](BackupFileInfo & reference)
        {
            auto it = file_name_to_info.find(reference.reference_target);

            if (it == file_name_to_info.end())
                return false;

            auto & target_info = it->second;
            target_info->data_file_copies.push_back(reference.file_name);
            copyFileInfoToReference(*target_info, reference);
            size_of_entries += reference.size;
            return true;
        };

        /// For plain backup all file infos are stored as is, without checking for duplicates or skipping empty files.
        for (size_t i = 0; i != file_infos_for_all_hosts.size(); ++i)
        {
            checkMemoryLimitInPrepare(i);

            auto & info = *(file_infos_for_all_hosts[i]);
            info.data_file_name = info.file_name;
            info.data_file_index = i;
            info.base_size = 0; /// Base backup must not be used while creating a plain backup.
            info.base_checksum = 0;
            info.data_file_copies.clear(); /// `try_resolve_reference` fills it only after this iteration of the target.

            if (info.reference_target.empty())
            {
                if (reference_targets.contains(info.file_name))
                    file_name_to_info.emplace(info.file_name, &info);
                size_of_entries += info.size;
            }
            else if (!try_resolve_reference(info))
            {
                unresolved_references.push_back(&info);
            }
        }

        handle_unresolved_references(try_resolve_reference);

        num_entries = file_infos_for_all_hosts.size();
    }
    else
    {
        const auto try_resolve_reference = [&](BackupFileInfo & reference)
        {
            auto it = file_name_to_info.find(reference.reference_target);

            if (it == file_name_to_info.end())
                return false;

            auto & target_info = it->second;
            copyFileInfoToReference(*target_info, reference);
            reference.data_file_name = target_info->data_file_name;
            reference.data_file_index = target_info->data_file_index;
            return true;
        };

        /// For non-plain backups files with the same size and checksum are stored only once.
        assignDataFileIndices(file_infos_for_all_hosts);

        for (size_t i = 0; i != file_infos_for_all_hosts.size(); ++i)
        {
            checkMemoryLimitInPrepare(i);

            auto & info = *(file_infos_for_all_hosts[i]);

            if (!info.reference_target.empty())
            {
                if (!try_resolve_reference(info))
                    unresolved_references.push_back(&info);

                continue;
            }

            if (info.size == info.base_size)
            {
                /// A file is either empty or can be get from the base backup as a whole.
                info.data_file_name.clear();
                info.data_file_index = static_cast<size_t>(-1);
            }
            else if (info.data_file_index == i)
            {
                /// Found a new file.
                info.data_file_name = getBackupDataFileName(info, config.data_file_name_generator, config.data_file_name_prefix_length);
                ++num_entries;
                size_of_entries += info.size - info.base_size;
            }
            else
            {
                /// Found a file with the same size and checksum as some file before, reuse its `data_file_name`.
                chassert(info.data_file_index < i);
                const auto & first_info = *file_infos_for_all_hosts[info.data_file_index];
                info.data_file_name = first_info.data_file_name;
                /// Restore reads all files with this size and checksum through the first one, and any of them can write the data file.
                info.base_size = first_info.base_size;
                info.base_checksum = first_info.base_checksum;
            }

            if (reference_targets.contains(info.file_name))
                file_name_to_info.emplace(info.file_name, &info);
        }

        handle_unresolved_references(try_resolve_reference);

        if (config.use_packed_format)
            assignPacks();
    }

    prepared = true;
}

void BackupCoordinationFileInfos::assignPacks() const
{
    /// A pack object is its front index (a header, then one entry per member) followed by the member bodies;
    /// a pack is filled up to pack_size, so it stays a single-part upload unless a lone file exceeds it by one
    /// index header and entry. The entry size depends on the index version, which must be the one writeFilePack writes.
    constexpr UInt8 version = PackedFilesIO::VERSION_WITHOUT_UNCOMPRESSED_SIZE;
    const UInt64 index_header_size = PackedFilesWriter::getSerializedIndexSize({}, version);
    Int64 current_pack_id = -1;
    UInt64 current_pack_bytes = 0;
    for (size_t i = 0; i != file_infos_for_all_hosts.size(); ++i)
    {
        auto & info = *(file_infos_for_all_hosts[i]);
        /// References keep pack_id -1: they carry no bytes, and restore reads them through the target's data_file_name.
        if (!info.reference_target.empty() || info.data_file_index == static_cast<size_t>(-1))
            continue;

        /// A duplicate is written with its representative, which comes first.
        if (info.data_file_index != i)
        {
            info.pack_id = file_infos_for_all_hosts[info.data_file_index]->pack_id;
            continue;
        }

        const UInt64 physical_size = info.size - info.base_size;
        if (physical_size >= config.pack_min_size)
            continue;

        const UInt64 member_size
            = PackedFilesWriter::getSerializedIndexSize({info.data_file_name}, version) - index_header_size + physical_size;
        if (current_pack_id < 0 || current_pack_bytes + member_size > config.pack_size)
        {
            ++current_pack_id;
            current_pack_bytes = index_header_size;
            ++num_entries;
            size_of_entries += index_header_size;
        }
        info.pack_id = current_pack_id;
        current_pack_bytes += member_size;
        /// The member stops being an entry of its own; its bytes and index entry count toward its pack.
        --num_entries;
        size_of_entries += member_size - physical_size;
    }
}

size_t BackupCoordinationFileInfos::getNumEntries() const
{
    prepare();
    return num_entries;
}

UInt64 BackupCoordinationFileInfos::getSizeOfEntries() const
{
    prepare();
    return size_of_entries;
}

}
