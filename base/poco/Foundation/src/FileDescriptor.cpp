//
// FileDescriptor.cpp
//
// Library: Foundation
// Package: Filesystem
// Module:  FileDescriptor
//
// SPDX-License-Identifier:	BSL-1.0
//


#include "Poco/FileDescriptor.h"
#include "Poco/File.h"
#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/types.h>
#if defined(POCO_OS_FAMILY_WINDOWS)
#include <io.h>
#include <share.h>
#else
#include <unistd.h>
#endif


namespace Poco {


namespace
{
	/// The count of one read or write: the Windows CRT takes it as an unsigned int,
	/// and Linux does not transfer more than 2 GiB at once either.
	const std::size_t MAX_CHUNK_SIZE = 1 << 30;
}


FileDescriptor::FileDescriptor(const std::string& path, Mode mode):
	_fd(-1)
{
#if defined(POCO_OS_FAMILY_WINDOWS)
	/// The same access and sharing as the file streams have: a file that is written can be read by others, but not written.
	int flags = _O_BINARY | _O_NOINHERIT;
	int share = _SH_DENYWR;
	switch (mode)
	{
	case MODE_READ:
		flags |= _O_RDONLY;
		share = _SH_DENYNO;
		break;
	case MODE_APPEND:
		flags |= _O_WRONLY | _O_APPEND | _O_CREAT;
		break;
	case MODE_TRUNCATE:
		flags |= _O_WRONLY | _O_CREAT | _O_TRUNC;
		break;
	}

	std::wstring utf16Path;
	FileImpl::convertPath(path, utf16Path);
	_fd = ::_wsopen(utf16Path.c_str(), flags, share, _S_IREAD | _S_IWRITE);
#else
	int flags = O_CLOEXEC;
	switch (mode)
	{
	case MODE_READ:
		flags |= O_RDONLY;
		break;
	case MODE_APPEND:
		flags |= O_WRONLY | O_APPEND | O_CREAT;
		break;
	case MODE_TRUNCATE:
		flags |= O_WRONLY | O_CREAT | O_TRUNC;
		break;
	}

	/// An open that a signal interrupted is not repeated: opening a FIFO waits for the other side,
	/// and a signal is the way to end this wait.
	_fd = ::open(path.c_str(), flags, S_IRUSR | S_IWUSR | S_IRGRP | S_IWGRP | S_IROTH | S_IWOTH);
#endif

	if (_fd == -1)
		File::handleLastError(path);
}


FileDescriptor::~FileDescriptor()
{
	close();
}


void FileDescriptor::close()
{
	if (_fd != -1)
	{
#if defined(POCO_OS_FAMILY_WINDOWS)
		::_close(_fd);
#else
		::close(_fd);
#endif
		_fd = -1;
	}
}


bool FileDescriptor::write(const char* data, std::size_t size, std::size_t& written)
{
	return write(_fd, data, size, written);
}


bool FileDescriptor::write(int fd, const char* data, std::size_t size, std::size_t& written)
{
	written = 0;
	while (written < size)
	{
		const std::size_t chunk = std::min(size - written, MAX_CHUNK_SIZE);
#if defined(POCO_OS_FAMILY_WINDOWS)
		const Int64 n = ::_write(fd, data + written, static_cast<unsigned>(chunk));
#else
		const Int64 n = ::write(fd, data + written, chunk);
#endif
		if (n > 0)
		{
			written += static_cast<std::size_t>(n);
		}
		else if (n == 0)
		{
			/// Nothing was written and no reason was given: do not try forever.
			errno = EIO;
			return false;
		}
		else if (errno != EINTR)
		{
			return false;
		}
	}
	return true;
}


Int64 FileDescriptor::read(char* data, std::size_t size)
{
	std::size_t done = 0;
	while (done < size)
	{
		const std::size_t chunk = std::min(size - done, MAX_CHUNK_SIZE);
#if defined(POCO_OS_FAMILY_WINDOWS)
		const Int64 n = ::_read(_fd, data + done, static_cast<unsigned>(chunk));
#else
		const Int64 n = ::read(_fd, data + done, chunk);
#endif
		if (n > 0)
			done += static_cast<std::size_t>(n);
		else if (n == 0)
			break;
		else if (errno != EINTR)
			return -1;
	}
	return static_cast<Int64>(done);
}


Int64 FileDescriptor::seek(Int64 offset, Whence whence)
{
	int origin = SEEK_SET;
	if (whence == SEEK_CURRENT)
		origin = SEEK_CUR;
	else if (whence == SEEK_FROM_END)
		origin = SEEK_END;

#if defined(POCO_OS_FAMILY_WINDOWS)
	return ::_lseeki64(_fd, offset, origin);
#else
	return ::lseek(_fd, offset, origin);
#endif
}


Int64 FileDescriptor::position() const
{
#if defined(POCO_OS_FAMILY_WINDOWS)
	return ::_lseeki64(_fd, 0, SEEK_CUR);
#else
	return ::lseek(_fd, 0, SEEK_CUR);
#endif
}


bool FileDescriptor::isRegular() const
{
#if defined(POCO_OS_FAMILY_WINDOWS)
	struct _stat64 st;
	return ::_fstat64(_fd, &st) == 0 && (st.st_mode & _S_IFMT) == _S_IFREG;
#else
	struct stat st;
	return ::fstat(_fd, &st) == 0 && S_ISREG(st.st_mode);
#endif
}


bool FileDescriptor::truncate(UInt64 size)
{
#if defined(POCO_OS_FAMILY_WINDOWS)
	const int err = ::_chsize_s(_fd, static_cast<Int64>(size));
	if (err != 0)
	{
		errno = err;
		return false;
	}
	return true;
#else
	return ::ftruncate(_fd, static_cast<off_t>(size)) == 0;
#endif
}


} // namespace Poco
