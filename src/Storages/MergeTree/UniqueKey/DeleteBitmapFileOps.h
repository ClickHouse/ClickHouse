#pragma once

#include <Storages/MergeTree/MergeTreeDataPartChecksum.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmap.h>
#include <base/types.h>

#include <functional>
#include <string>
#include <vector>

namespace DB
{

class IDataPartStorage;
class IMergeTreeDataPart;
class WriteBuffer;

/// Primitive file-I/O helpers for delete-bitmap files
namespace DeleteBitmapFileOps
{
    /// One bitmap file: which part it kills into, and at which version. Every file names its
    /// target; only a carried one names its version too, a staged one taking its holder's. This
    /// type is what knows the difference, so the name on disk, the `system.parts` string and the
    /// sort order all come from here.
    struct BitmapFile
    {
        BitmapVersion version = 0;
        std::string target;

        /// No committed transaction has csn 0, so a recorded version can only be an inherited one.
        [[nodiscard]] bool isCarried() const { return version != 0; }

        [[nodiscard]] std::string fileName() const
        {
            return isCarried()
                ? DeleteBitmap::fileNameForCarriedTarget(version, target)
                : DeleteBitmap::fileNameForStagedTarget(target);
        }

        /// The `system.parts` form: the name without the prefix and suffix all of them share.
        [[nodiscard]] std::string toString() const;

        bool operator==(const BitmapFile & other) const = default;
    };

    /// Every bitmap file in the part directory, in filesystem order. Anything else there is
    /// somebody else's file.
    std::vector<BitmapFile> enumerateFiles(const IDataPartStorage & storage);

    /// By target, then by version -- numerically, so a listing does not start putting
    /// `delete_bitmap_10_for_x` before `delete_bitmap_9_for_x` once a table crosses csn 10.
    void sortByVersion(std::vector<BitmapFile> & files);

    /// Replaces `file_name` atomically through `<file_name>.tmp`.
    void replacePartFile(IDataPartStorage & storage, const String & file_name, const std::function<void(WriteBuffer &)> & write_body, bool sync);

    /// Stage a bitmap file for the given holder
    MergeTreeDataPartChecksum stageBitmap(
        IDataPartStorage & holder,
        const BitmapFile & file,
        const DeleteBitmap & bitmap);

    /// Copy a bitmap file under a carried name. The version travels with the bytes: renumbering
    /// it to the destination's csn would land a copy newest-by-number and stale-by-content.
    MergeTreeDataPartChecksum carryBitmap(
        const IDataPartStorage & from,
        const BitmapFile & from_file,
        IDataPartStorage & to,
        const BitmapFile & to_file);

    /// Null when the file is absent -- the one outcome a caller interprets rather than treats as
    /// a failure.
    DeleteBitmapPtr tryReadBitmap(const IDataPartStorage & holder, const BitmapFile & file);

    /// Remove the bitmap files a mutation's clone took from its source, and from its `checksums.txt`.
    /// Returns the removed files.
    std::vector<BitmapFile> removeClonedBitmaps(IMergeTreeDataPart & clone);

}

}
