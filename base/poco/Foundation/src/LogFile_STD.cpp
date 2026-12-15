//
// LogFile_STD.cpp
//
// Library: Foundation
// Package: Logging
// Module:  LogFile
//
// Copyright (c) 2004-2006, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//


#include "Poco/LogFile_STD.h"
#include "Poco/File.h"
#include "Poco/Exception.h"
#include <cerrno>


namespace Poco {


namespace
{
	/// The buffer does not keep the memory of a message that is longer than this.
	const std::size_t MAX_IDLE_BUFFER_CAPACITY = 65536;
}


LogFileImpl::LogFileImpl(const std::string& path): 
	_path(path),
	_file(_path, FileDescriptor::MODE_APPEND)
{
	/// The position of a descriptor that appends is at the start of the file until the first write.
	_file.seek(0, FileDescriptor::SEEK_FROM_END);

	if (sizeImpl() == 0)
		_creationDate = File(path).getLastModified();
	else
		_creationDate = File(path).created();
}


LogFileImpl::~LogFileImpl()
{
	if (!_buffer.empty())
	{
		/// A failure is ignored: nobody can handle it here.
		std::size_t written;
		_file.write(_buffer.data(), _buffer.size(), written);
	}
}


void LogFileImpl::writeImpl(const std::string& text, bool flush)
{
	/// The message and its newline go to the file in one piece.
	_buffer.reserve(_buffer.size() + text.size() + 1);
	_buffer.append(text);
	_buffer += '\n';
	writeBuffer(flush);
}

void LogFileImpl::writeBinaryImpl(const char * data, size_t size, bool flush)
{
	_buffer.append(data, size);
	writeBuffer(flush);
}

void LogFileImpl::writeBuffer(bool flush)
{
	if (!flush && _buffer.size() < BUFFER_SIZE)
		return;

	std::size_t written;
	if (!_file.write(_buffer.data(), _buffer.size(), written))
	{
		int err = errno;
		/// What was not written stays in the buffer, to allow recovery after disk full. `LogFile::write` discards it.
		_buffer.erase(0, written);
		/// `FileChannel::log` looks at the reason.
		errno = err;
		throw WriteFileException(_path);
	}

	if (_buffer.capacity() > MAX_IDLE_BUFFER_CAPACITY)
		std::string().swap(_buffer);
	else
		_buffer.clear();
}

void LogFileImpl::truncateImpl(UInt64 size)
{
	/// Through the descriptor: the file may have been renamed or removed meanwhile.
	_buffer.clear();
	if (!_file.truncate(size))
		File::handleLastError(_path);
	_file.seek(static_cast<Int64>(size), FileDescriptor::SEEK_BEGIN);
}

void LogFileImpl::discardBufferImpl()
{
	_buffer.clear();
}

UInt64 LogFileImpl::sizeImpl() const
{
	/// From the descriptor, not from a count of what was written: the file may have been truncated by someone else.
	Int64 pos = _file.position();
	if (pos == -1)
		return static_cast<UInt64>(-1);
	return static_cast<UInt64>(pos) + _buffer.size();
}


Timestamp LogFileImpl::creationDateImpl() const
{
	return _creationDate;
}


const std::string& LogFileImpl::pathImpl() const
{
	return _path;
}


void LogFileImpl::renameToImpl(const std::string& path)
{
	File(_path).renameTo(path);
	_path = path;
}


} // namespace Poco
