#pragma once

#include <Core/Types.h>

#include <functional>
#include <memory>


namespace DB::KDB
{

/** A file of a table that is open for reading: a file of the local file system or an object of an object storage.
  * It is read by pieces, at any place of it. One thread reads it at a time.
  */
class IReadableFile
{
public:
    virtual ~IReadableFile() = default;

    [[nodiscard]] virtual UInt64 size() const = 0;

    /// Reads exactly `size` bytes from `offset`. Throws if the file does not have them.
    virtual void read(UInt64 offset, char * to, size_t size) = 0;

    /// Asks for the size of the file again, where it can change while the file is open: a local file,
    /// which an `INSERT` appends to. An object of a storage is read as the object that was listed.
    virtual void refreshSize() {}
};

/** Where the files of tables are. The local file system is one such place. An object storage is another one:
  * the names of its objects are the paths of the files, and a directory is what the names of the objects in it begin with.
  * What reads a table works with this interface, so it does not depend on where the table is.
  *
  * A local file is read by the local implementation itself, through its descriptor, and not through the interfaces
  * of an object storage. So how a local file is read is a matter of that implementation alone: it can as well
  * map the file to memory.
  */
class IFiles
{
public:
    virtual ~IFiles() = default;

    /// Opens a file for reading. Throws `FILE_DOESNT_EXIST` if there is no such file.
    [[nodiscard]] virtual std::unique_ptr<IReadableFile> open(const String & path) const = 0;

    /// True if `path` is a file: not a directory, and not nothing.
    [[nodiscard]] virtual bool isFile(const String & path) const = 0;

    /// True if there is something at `path`: a file or a directory.
    [[nodiscard]] virtual bool exists(const String & path) const = 0;

    /// The names of the directories that are in the directory `path`.
    [[nodiscard]] virtual Strings listDirectories(const String & path) const = 0;

    /// Tells that the files are going to be opened: the ones of the columns of a table. Where a file is read by requests,
    /// what tells what a file is (its first bytes, and the description of a compressed file at its end) is asked for
    /// all the files at the same time, and it is kept for everything that opens these files. The rows of the files
    /// of `paths_with_rows` are going to be read as well: they are asked for at once if a file is not large.
    /// A path that is not a file is passed by. Nothing is done for the local files.
    virtual void prefetch(const Strings & /*paths*/, const Strings & /*paths_with_rows*/) const {}

    /// What tells the place of the files apart from another place, in whatever way a URL tells it: the endpoint
    /// of the storage, the bucket and the path. Two segments of a database with the same one are one segment
    /// that is listed twice. Nothing for the local files, whose directories the file system tells apart,
    /// and for a place whose files are not looked at.
    [[nodiscard]] virtual String getPlace() const { return {}; }

    /// What tells the files of a directory from the files of any other directory without reading them, if the place
    /// of the files can tell it: for an object storage, the names of the files with their sizes, tags and modification
    /// times. Two directories of storages with the same one are one directory that two URLs lead to, such as two names
    /// of the host of one storage, which `getPlace` does not tell. Nothing for a directory without files, for a storage
    /// that does not tell all of it, and for the local files: the file system tells its directories apart.
    [[nodiscard]] virtual String getIdentityOfDirectory(const String & /*path*/) const { return {}; }

    /// What tells the content of the file at `path` from another content of it, without reading the file: for the entries
    /// of a cache that are about the content. For a local file it is its modification time, device, inode and size
    /// (`computeFileCacheVersionToken`), and only if the file was not changed in the last seconds: a file that is being
    /// written can be changed once more with all of them the same. For an object of a storage it is its tag, if the tag
    /// tells the content. Nothing if there is no such file, or if nothing tells its content.
    [[nodiscard]] virtual String getVersionOfFile(const String & /*path*/) const { return {}; }

    /// True for the local file system. The files of another place are only read, and looking at one of them
    /// is a request to that place: what is asked about every partition of a table is asked there
    /// only for the partitions that a query reads.
    [[nodiscard]] virtual bool isLocal() const = 0;
};

using FilesPtr = std::shared_ptr<const IFiles>;

/// The local file system.
const FilesPtr & getLocalFiles();

/// A place without files, for the files of a segment that are not to be looked at: nothing is found there,
/// and nothing is asked from where the segment is.
const FilesPtr & getNoFiles();

/// Makes the place of the files that are told by a URL, such as a segment of a database in an object storage.
/// It checks if the query is allowed to read from there.
using RemoteFilesFactory = std::function<FilesPtr(const String & url)>;

/// True if `path` is a URL (`scheme://...`) and not a path of the local file system.
bool isURL(std::string_view path);

/// The path of a file in a directory: for a URL as well, where the parts of a path are not put in order as they are for a file system.
String joinPath(const String & directory, std::string_view name);

}
