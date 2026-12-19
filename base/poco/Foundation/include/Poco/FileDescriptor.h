//
// FileDescriptor.h
//
// Library: Foundation
// Package: Filesystem
// Module:  FileDescriptor
//
// Definition of the FileDescriptor class.
//
// SPDX-License-Identifier:	BSL-1.0
//


#ifndef Foundation_FileDescriptor_INCLUDED
#define Foundation_FileDescriptor_INCLUDED


#include <cstddef>
#include <string>
#include "Poco/Foundation.h"


namespace Poco
{


class Foundation_API FileDescriptor
/// A file that is read and written through a file descriptor
/// of the operating system, without iostreams and without a buffer.
///
/// It is used by the classes of the Logging package
/// (LogFile, FileChannel and its strategies, ConsoleChannel).
///
/// The descriptor is not inherited by child processes and
/// is closed by the destructor. The bytes are read and written
/// as they are (on Windows the file is opened in binary mode,
/// and its path is in UTF-8).
{
public:
    enum Mode
    {
        MODE_READ,
        /// Read a file that exists.

        MODE_APPEND,
        /// Write at the end of the file. The file is created if it does not exist.

        MODE_TRUNCATE
        /// Write to an empty file. The file is created if it does not exist,
        /// and it loses its contents if it does.
    };

    enum Whence
    {
        SEEK_BEGIN,
        SEEK_CURRENT,
        SEEK_FROM_END
    };

    FileDescriptor(const std::string & path, Mode mode);
    /// Opens the file. A file that is created is readable and writable
    /// by everyone, as far as the umask of the process allows it.
    ///
    /// Throws a FileException (or a similar exception, see File::handleLastError)
    /// if the file cannot be opened.

    ~FileDescriptor();
    /// Closes the file.

    void close();
    /// Closes the file. Does nothing if it is closed already.

    bool write(const char * data, std::size_t size, std::size_t & written);
    /// Writes all the bytes: it goes on after a write that took
    /// a part of them and after an interruption by a signal.
    ///
    /// Returns false if a write failed, with the reason in errno.
    /// In both cases, `written` is the number of bytes that were written.

    Int64 read(char * data, std::size_t size);
    /// Reads until `size` bytes are read or the file ends,
    /// and returns the number of bytes read.
    ///
    /// Returns -1 if a read failed, with the reason in errno.

    Int64 seek(Int64 offset, Whence whence);
    /// Moves the position of the descriptor and returns the new position,
    /// or -1 if the position cannot be moved.

    Int64 position() const;
    /// Returns the position of the descriptor, or -1 if it has none.

    bool isRegular() const;
    /// Returns true if the descriptor is a regular file, not a pipe, a terminal or a device.

    bool truncate(UInt64 size);
    /// Sets the size of the file. Returns false on failure, with the reason in errno.

    static bool write(int fd, const char * data, std::size_t size, std::size_t & written);
    /// Writes all the bytes to the given descriptor, like the non-static write.

private:
    FileDescriptor(const FileDescriptor &);
    FileDescriptor & operator=(const FileDescriptor &);

    int _fd;
};


} // namespace Poco


#endif // Foundation_FileDescriptor_INCLUDED
