#pragma once

#include <Storages/MergeTree/MergeTreeDataPartChecksum.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmap.h>
#include <base/types.h>

#include <memory>
#include <string>
#include <vector>

namespace DB
{

class IDataPartStorage;
class IMergeTreeDataPart;
class PackedFilesReader;
class PackedFilesWriter;
class WriteBufferFromFileBase;

/// Primitive file-I/O helpers for a part's delete bitmap pack
namespace DeleteBitmapFileOps
{
    /// Holds all of a part's bitmaps, each as a member named by `BitmapFile::memberName`
    constexpr auto PACKED_FILE_NAME = "delete_bitmaps.packed";

    /// The target name of a part's bitmap for its own rows. Not a part name: the part may have none yet.
    constexpr auto OWN_TARGET = "self";

    /// One bitmap: which part it kills into, and at which version. A carried one records its
    /// version; a staged one records 0 and takes its holder's. This type is what knows the
    /// difference, so the member name, the `system.parts` string and the sort order all come from here.
    struct BitmapFile
    {
        BitmapVersion version = 0;
        std::string target;

        /// No committed transaction has csn 0, so a recorded version can only be an inherited one.
        [[nodiscard]] bool isCarried() const { return version != 0; }

        /// `<version>_<target>`, e.g. `0_all_1234_1234_0`, short enough to stay inside a `String` in the pack's index.
        /// The version leads because a part name ends in a number: `all_1_5_1_19` could be target `all_1_5_1` at 19.
        [[nodiscard]] std::string memberName() const;

        /// The `system.parts` form: `for_<target>`, with `<version>_` in front for a carried one.
        [[nodiscard]] std::string toString() const;

        bool operator==(const BitmapFile & other) const = default;
    };

    /// Every bitmap in the part's pack (`IMergeTreeDataPart::getDeleteBitmapsPackReader`); none without one.
    std::vector<BitmapFile> enumerateFiles(const PackedFilesReader * pack);

    /// A pack names its bitmaps inside it, out of `checksums.txt`'s sight, so at load the whole file must match its
    /// entry there. Throws `CORRUPTED_DATA` if it does not, or has none.
    void checkPack(const IMergeTreeDataPart & part);

    /// By target, then by version -- numerically, so a listing does not start putting
    /// `10_for_x` before `9_for_x` once a table crosses csn 10.
    void sortByVersion(std::vector<BitmapFile> & files);

    /// Add `bitmap` to `pack` as the member for `file`
    void addBitmap(PackedFilesWriter & pack, const BitmapFile & file, const DeleteBitmap & bitmap);

    /// Write `pack` into `holder` as `PACKED_FILE_NAME` and add its checksum. The returned file is only pre-finalized: the
    /// caller finalizes it.
    std::unique_ptr<WriteBufferFromFileBase> writePack(
        IDataPartStorage & holder, const PackedFilesWriter & pack, MergeTreeDataPartChecksums & out_checksums);

    /// Null when the part's pack (`IMergeTreeDataPart::getDeleteBitmapsPackReader`) does not have it -- the one
    /// outcome a caller interprets rather than treats as a failure.
    DeleteBitmapPtr tryReadBitmap(const IDataPartStorage & holder, const PackedFilesReader * pack, const BitmapFile & file);

    /// Remove the pack a mutation's clone took from its source, and its entry in `checksums.txt`.
    void removeClonedBitmaps(IMergeTreeDataPart & clone, bool sync);

}

}
