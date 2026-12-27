//
// FileInput.cpp
//
// Library: XML
// Package: XML
// Module:  FileInput
//
// SPDX-License-Identifier:	BSL-1.0
//


#include "Poco/XML/FileInput.h"
#include "Poco/File.h"
#include <algorithm>
#if defined(_WIN32)
#include "Poco/UnWindows.h"
#else
#include <cerrno>
#include <fcntl.h>
#include <unistd.h>
#endif


namespace Poco {
namespace XML {


namespace
{
	/// More than this is not read by one call.
	const size_t MAX_PORTION = 0x40000000;
}


#if defined(_WIN32)


FileInput::FileInput(const std::string& path):
	_path(path),
	_handle(INVALID_HANDLE_VALUE),
	_eof(false)
{
	std::wstring utf16Path;
	FileImpl::convertPath(_path, utf16Path);
	_handle = CreateFileW(utf16Path.c_str(), GENERIC_READ, FILE_SHARE_READ | FILE_SHARE_WRITE, NULL, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, NULL);
	if (_handle == INVALID_HANDLE_VALUE)
		File::handleLastError(_path);
}


FileInput::~FileInput()
{
	CloseHandle(_handle);
}


size_t FileInput::read(char* to, size_t size)
{
	size_t count = 0;
	while (!_eof && count < size)
	{
		DWORD bytesRead = 0;
		if (!ReadFile(_handle, to + count, static_cast<DWORD>(std::min(size - count, MAX_PORTION)), &bytesRead, NULL))
			File::handleLastError(_path);
		if (bytesRead == 0)
			_eof = true;
		count += bytesRead;
	}
	return count;
}


#else


FileInput::FileInput(const std::string& path):
	_path(path),
	_fd(-1),
	_eof(false)
{
	_fd = ::open(_path.c_str(), O_RDONLY | O_CLOEXEC);
	if (_fd == -1)
		File::handleLastError(_path);
}


FileInput::~FileInput()
{
	::close(_fd);
}


size_t FileInput::read(char* to, size_t size)
{
	size_t count = 0;
	while (!_eof && count < size)
	{
		ssize_t n = ::read(_fd, to + count, std::min(size - count, MAX_PORTION));
		if (n > 0)
			count += static_cast<size_t>(n);
		else if (n == 0)
			_eof = true;
		else if (errno != EINTR)
			File::handleLastError(_path);
	}
	return count;
}


#endif


} } // namespace Poco::XML
