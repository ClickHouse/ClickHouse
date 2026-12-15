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


namespace Poco {


LogFileImpl::LogFileImpl(const std::string& path): 
	_path(path),
	_str(_path, std::ios::app)
{
	if (sizeImpl() == 0)
		_creationDate = File(path).getLastModified();
	else
		_creationDate = File(path).created();
}


LogFileImpl::~LogFileImpl()
{
}


void LogFileImpl::writeImpl(const std::string& text, bool flush)
{
	_str << text;
	if (flush)
		_str << std::endl;
	else
		_str << "\n";
	if (!_str.good())
	{
		_str.clear();  // Clear error flags to allow recovery after disk full
		throw WriteFileException(_path);
	}
}

void LogFileImpl::writeBinaryImpl(const char * data, size_t size, bool flush)
{
	_str.write(data, size);
	if (flush) _str.flush();
	if (!_str.good())
	{
		_str.clear();  // Clear error flags to allow recovery after disk full
		throw WriteFileException(_path);
	}
}

void LogFileImpl::truncateImpl(UInt64 size)
{
	/// Through the descriptor: the file may have been renamed or removed meanwhile.
	_str.rdbuf()->truncate(size);
	_str.clear();
}

void LogFileImpl::discardBufferImpl()
{
	_str.rdbuf()->discardBuffer();
	_str.clear();
}

UInt64 LogFileImpl::sizeImpl() const
{
	if (!_str.good())
		throw FileException(_path);
	/// Not `tellp`: it writes the buffer, and a failure there would bypass the handling in `LogFile::write`.
	return (UInt64) _str.rdbuf()->writePosition();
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
