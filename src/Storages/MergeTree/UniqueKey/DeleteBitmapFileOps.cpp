#include <Storages/MergeTree/UniqueKey/DeleteBitmapFileOps.h>

#include <Disks/IDisk.h>
#include <Storages/MergeTree/IDataPartStorage.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>

#include <IO/ReadSettings.h>
#include <IO/HashingReadBuffer.h>
#include <IO/HashingWriteBuffer.h>
#include <IO/PackedFilesReader.h>
#include <IO/PackedFilesWriter.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteSettings.h>

#include <Common/Exception.h>

#include <algorithm>
#include <tuple>

namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
}

namespace DeleteBitmapFileOps
{

namespace
{

/// The digits up to the first `_` are the version, the rest is the target.
BitmapFile parseMemberName(const String & member)
{
    BitmapFile file;
    const auto separator = member.find('_');
    if (separator == String::npos || separator + 1 == member.size() || !tryParse(file.version, member.data(), separator))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "{} has a member '{}' that is not a delete bitmap", PACKED_FILE_NAME, member);

    file.target = member.substr(separator + 1);
    return file;
}

}

std::string BitmapFile::memberName() const
{
    return fmt::format("{}_{}", version, target);
}

std::string BitmapFile::toString() const
{
    return isCarried() ? fmt::format("{}_for_{}", version, target) : fmt::format("for_{}", target);
}

void sortByVersion(std::vector<BitmapFile> & files)
{
    std::sort(files.begin(), files.end(), [](const BitmapFile & l, const BitmapFile & r)
    {
        /// One part can hold several versions of one target: its own, and any it carried in.
        return std::tie(l.target, l.version) < std::tie(r.target, r.version);
    });
}

std::vector<BitmapFile> enumerateFiles(const PackedFilesReader * pack)
{
    std::vector<BitmapFile> result;
    if (pack)
        for (const auto & [member, _] : pack->getIndex())
            result.push_back(parseMemberName(member));
    return result;
}

void checkPack(const IMergeTreeDataPart & part)
{
    const auto & storage = part.getDataPartStorage();
    if (!storage.existsFile(PACKED_FILE_NAME))
        return;

    auto in = storage.readFile(PACKED_FILE_NAME, ReadSettings{}, /*read_hint=*/{});
    HashingReadBuffer hashing(*in);
    hashing.ignoreAll();
    const auto listed = part.checksums.files.find(PACKED_FILE_NAME);
    if (listed == part.checksums.files.end() || listed->second.file_size != hashing.count()
        || listed->second.file_hash != hashing.getHash())
        throw Exception(ErrorCodes::CORRUPTED_DATA, "{} of part {} does not match its entry in checksums.txt", PACKED_FILE_NAME, part.name);
}

void addBitmap(PackedFilesWriter & pack, const BitmapFile & file, const DeleteBitmap & bitmap)
{
    auto out = pack.writeFile(file.memberName());
    bitmap.serialize(*out);
    out->finalize();
}

/// The file goes straight to its final name: it is written into a part nothing can see before `publish`,
/// so a crash leaves a torn file only in a temporary part.
std::unique_ptr<WriteBufferFromFileBase> writePack(
    IDataPartStorage & holder, const PackedFilesWriter & pack, MergeTreeDataPartChecksums & out_checksums)
{
    /// A pack hardlinked from another part would be truncated in place, damaging that part too.
    if (holder.existsFile(PACKED_FILE_NAME))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Part {} already has {}", holder.getPartDirectory(), PACKED_FILE_NAME);

    WriteSettings write_settings;
    /// Later writes and SELECTs read the file, so it is cached whatever this query's setting is. The disk's
    /// `cache_on_write_operations` still decides.
    write_settings.enable_filesystem_cache_on_write_operations = true;
    auto buf = holder.writeFile(PACKED_FILE_NAME, /*buf_size=*/4096, WriteMode::Rewrite, write_settings);
    HashingWriteBuffer hashing(*buf);
    pack.finalize(hashing, /*files_order_hint=*/{}, PackedFilesIO::VERSION_WITHOUT_UNCOMPRESSED_SIZE);
    hashing.finalize();
    out_checksums.addFile(PACKED_FILE_NAME, hashing.count(), hashing.getHash());
    buf->preFinalize();

    return buf;
}

DeleteBitmapPtr tryReadBitmap(const IDataPartStorage & holder, const PackedFilesReader * pack, const BitmapFile & file)
{
    const auto name = file.memberName();
    if (!pack || !pack->exists(name))
        return nullptr;

    const auto member = pack->getFileOffsetAndSize(name);
    /// The buffer is no larger than what is read, as `PackedFilesReader` bounds it.
    auto in = holder.readFile(
        PACKED_FILE_NAME, PackedFilesReader::disableDirectIOAndMmap(ReadSettings{}).adjustBufferSize(member.size), {});
    return DeleteBitmap::deserialize(*PackedFilesReader::viewMember(std::move(in), name, member.offset, member.size));
}

void removeClonedBitmaps(IMergeTreeDataPart & clone, bool sync)
{
    auto & storage = clone.getDataPartStorage();
    /// Not `existsFile`: the disk does not list the files of a clone that is still in a disk transaction.
    if (clone.checksums.has(PACKED_FILE_NAME))
    {
        storage.removeFile(PACKED_FILE_NAME);
        clone.checksums.remove(PACKED_FILE_NAME);
    }

    /// It can be a hardlink, and a write in place would change the source's file too.
    storage.removeFile("checksums.txt");
    {
        auto out = storage.writeFile("checksums.txt", /*buf_size=*/4096, WriteSettings{});
        clone.checksums.write(*out);
        if (sync)
            out->sync();
        out->finalize();
    }

    clone.setBytesOnDisk(clone.checksums.getTotalSizeOnDisk());
}

}

}
