#pragma once

#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/Metadata/FsSnapshot.h>

#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace DB
{

/** The contents of a `prefix.path` object, which maps the random remote prefix of a directory to its logical path.
  *
  * The object has two forms.
  *
  * In the implicit form it contains just the logical path of the directory:
  *
  *     /hello/world/
  *
  * The files of the directory are the blobs stored under the remote prefix of the directory, under their own names.
  *
  * In the explicit form the logical path is followed by the list of files with the keys of their blobs
  * (relative to the common key prefix of the disk) and their sizes:
  *
  *     /hello/world/
  *     files: 2
  *     hello.json    gfkoqxvyhaasroiodbeurnftnwieiihy/hello.json    1234
  *     upyachka.bin  aaealinyzgdzycgcnpgaapdssrjirnnr/upyachka.bin  567
  *
  * The file names and the blob keys are escaped as in the `TSV` format. The blobs may live under a different prefix
  * (a hard link to a file of another directory), and the blobs stored under the prefix but absent from the list
  * do not belong to the directory. The explicit form is used only for directories that have (or had) hard links,
  * so a disk without hard links keeps the implicit form everywhere and stays readable by older versions.
  *
  * A removal under a path shared with other servers moves the directory under a removed name with the list of only
  * the files whose blobs it is going to delete, so that whoever finishes the removal deletes exactly these. The files
  * whose blobs stay (they have links outside of the removed subtree) are listed after them:
  *
  *     /__removed.abcdefgh/world/
  *     files: 1
  *     upyachka.bin  aaealinyzgdzycgcnpgaapdssrjirnnr/upyachka.bin  567
  *     kept: 1
  *     hello.json    gfkoqxvyhaasroiodbeurnftnwieiihy/hello.json    1234
  *
  * If the removal is not committed, the directory gets its path back with the files of both lists: without the second
  * one the files that the removal would have kept would be lost for the directory.
  */
struct PrefixPathContents
{
    struct File
    {
        std::string name;
        std::string blob_key;
        size_t bytes_size = 0;
    };

    std::string logical_path;
    bool has_explicit_file_list = false;
    std::vector<File> files;
    /// The files of the directory that a removal in progress keeps, see above.
    std::vector<File> kept_files;
};

/// `kept_files` are the files of `directory` that a removal in progress keeps (see above): they are not in `directory.files`.
std::string serializePrefixPath(
    const std::string & logical_path, const DirectoryRemoteInfo & directory, const std::unordered_map<std::string, FileRemoteInfo> & kept_files = {});
PrefixPathContents parsePrefixPath(std::string_view contents);

}
