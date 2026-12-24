#pragma once

#include <Disks/DiskLocal.h>
#include <Disks/SingleDiskVolume.h>
#include <IO/PackedFilesReader.h>
#include <IO/PackedFilesWriter.h>
#include <Storages/MergeTree/DataPartStorageOnDiskFull.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmap.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmapFileOps.h>

#include <unistd.h>
#include <filesystem>
#include <memory>
#include <string>

namespace DB
{

/// A tempdir-backed part storage, for the unique-key gtests that need real sidecar files without a
/// part in any table's part set. The directory is unique per instance, so tests can run in parallel.
struct PartStorageFixture
{
    std::filesystem::path base_path;
    std::string part_dir;
    DiskPtr disk;
    VolumePtr volume;
    MutableDataPartStoragePtr storage;

    explicit PartStorageFixture(const std::string & name = "part_storage")
    {
        const auto unique_id
            = std::to_string(::getpid()) + "_" + std::to_string(reinterpret_cast<uintptr_t>(this));
        base_path = std::filesystem::temp_directory_path() / ("uk_gtest_" + name + "_" + unique_id);
        part_dir = "part";
        std::filesystem::create_directories(base_path / part_dir);

        disk = std::make_shared<DiskLocal>("test_disk_" + unique_id, base_path.string());
        volume = std::make_shared<SingleDiskVolume>("test_volume", disk);
        storage = std::make_shared<DataPartStorageOnDiskFull>(volume, /*root_path=*/"", part_dir);
    }

    ~PartStorageFixture()
    {
        std::error_code ec;
        std::filesystem::remove_all(base_path, ec);
    }
};

/// Adds a bitmap to the part's pack: writes the pack again with the other members it had, and lists it in the part's
/// checksums.
inline void writeBitmap(const IMergeTreeDataPart & part, const DeleteBitmapFileOps::BitmapFile & file, const DeleteBitmap & bitmap)
{
    auto & storage = const_cast<IDataPartStorage &>(part.getDataPartStorage());
    auto & checksums = const_cast<IMergeTreeDataPart &>(part).checksums;
    PackedFilesWriter pack;
    if (checksums.has(DeleteBitmapFileOps::PACKED_FILE_NAME))
    {
        const PackedFilesReader old(PackedFilesReader::readIndex(
            *storage.readFile(DeleteBitmapFileOps::PACKED_FILE_NAME, ReadSettings{}, /*read_hint=*/{})));
        for (const auto & member : DeleteBitmapFileOps::enumerateFiles(&old))
            if (!(member == file))
                DeleteBitmapFileOps::addBitmap(pack, member, *DeleteBitmapFileOps::tryReadBitmap(storage, &old, member));
        storage.removeFile(DeleteBitmapFileOps::PACKED_FILE_NAME);
    }
    DeleteBitmapFileOps::addBitmap(pack, file, bitmap);
    checksums.files[DeleteBitmapFileOps::PACKED_FILE_NAME] = DeleteBitmapFileOps::writePack(storage, pack, /*sync=*/ false);
}

}
