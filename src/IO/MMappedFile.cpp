#include <unistd.h>
#include <fcntl.h>

#include <Common/ProfileEvents.h>
#include <Common/formatReadable.h>
#include <Common/Exception.h>
#include <Common/ErrnoException.h>
#include <IO/MMappedFile.h>
#include <IO/OpenedFile.h>
#include <IO/PlatformFileIO.h>


namespace ProfileEvents
{
    extern const Event FileOpen;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int FILE_DOESNT_EXIST;
    extern const int CANNOT_OPEN_FILE;
    extern const int CANNOT_CLOSE_FILE;
}


MMappedFile::MMappedFile(const std::string & file_name_)
    : file_name(file_name_)
{
    ProfileEvents::increment(ProfileEvents::FileOpen);

    /// Through `platformOpenFile`, so that on Windows the UTF-8 name is not decoded in the ANSI code page
    /// and the file can still be renamed or removed while it is mapped, as on POSIX.
    fd = platformOpenFile(file_name, O_RDONLY | O_CLOEXEC);

    if (-1 == fd)
        ErrnoException::throwFromPath(
            errno == ENOENT ? ErrorCodes::FILE_DOESNT_EXIST : ErrorCodes::CANNOT_OPEN_FILE, file_name, "Cannot open file {}", file_name);
}


std::string MMappedFile::getFileName() const
{
    return file_name;
}


MMappedFile::MMappedFile(const std::string & file_name_, size_t offset_, size_t length_)
    : MMappedFile(file_name_)
{
    set(fd, offset_, length_);
}


MMappedFile::MMappedFile(const std::string & file_name_, size_t offset_)
    : MMappedFile(file_name_)
{
    set(fd, offset_);
}


MMappedFile::MMappedFile(const OpenedFile & file)
    : file_name(file.getFileName())
{
    set(file.getFD(), 0);
    fd = -1; /// `file` closes it.
    metric_increment.destroy();
}


MMappedFile::~MMappedFile()
{
    if (fd != -1)
        close();    /// Exceptions will lead to std::terminate and that's Ok.
}


void MMappedFile::close()
{
    finish();

    if (0 != ::close(fd))
    {
        fd = -1;
        throw Exception(ErrorCodes::CANNOT_CLOSE_FILE, "Cannot close file");
    }

    fd = -1;
    metric_increment.destroy();
}

}
