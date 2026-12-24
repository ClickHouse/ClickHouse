//
// RotateStrategy.cpp
//
// Library: Foundation
// Package: Logging
// Module:  FileChannel
//
// Copyright (c) 2004-2006, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//


#include "Poco/RotateStrategy.h"
#include "Poco/FileDescriptor.h"
#include "Poco/DateTimeParser.h"
#include "Poco/DateTimeFormatter.h"
#include "Poco/DateTimeFormat.h"
#include <cstring>


namespace Poco {


namespace
{
	std::string readFirstLine(const std::string& path, const std::string& prefix)
		/// Returns the first line of the file, without the newline.
		/// A line that does not start with the prefix is not read to its end:
		/// what is returned of it does not start with the prefix either.
	{
		FileDescriptor file(path, FileDescriptor::MODE_READ);
		std::string line;
		char buffer[4096];
		for (;;)
		{
			/// A failed read ends the line, like the end of the file.
			Int64 n = file.read(buffer, sizeof(buffer));
			if (n <= 0)
				break;

			const char* end = static_cast<const char*>(std::memchr(buffer, '\n', static_cast<std::size_t>(n)));
			if (end)
			{
				line.append(buffer, static_cast<std::size_t>(end - buffer));
				break;
			}
			line.append(buffer, static_cast<std::size_t>(n));

			/// The rest of a line which is not the one that is looked for does not matter, and it can be long.
			if (line.size() >= prefix.size() && line.compare(0, prefix.size(), prefix) != 0)
				break;
		}
		return line;
	}
}


//
// RotateStrategy
//


RotateStrategy::RotateStrategy()
{
}


RotateStrategy::~RotateStrategy()
{
}


//
// RotateByIntervalStrategy
//


[[clang::no_destroy]] const std::string RotateByIntervalStrategy::ROTATE_TEXT("# Log file created/rotated ");


RotateByIntervalStrategy::RotateByIntervalStrategy(const Timespan& span): 
	_span(span),
	_lastRotate(0)
{
	if (span.totalMicroseconds() <= 0) throw InvalidArgumentException("time span must be greater than zero");
}


RotateByIntervalStrategy::~RotateByIntervalStrategy()
{
}


bool RotateByIntervalStrategy::mustRotate(LogFile* pFile)
{
	if (_lastRotate == 0 || pFile->size() == 0)
	{
		if (pFile->size() != 0)
		{
			std::string tag = readFirstLine(pFile->path(), ROTATE_TEXT);
			if (tag.compare(0, ROTATE_TEXT.size(), ROTATE_TEXT) == 0)
			{
				std::string timestamp(tag, ROTATE_TEXT.size());
				int tzd;
				_lastRotate = DateTimeParser::parse(DateTimeFormat::RFC1036_FORMAT, timestamp, tzd).timestamp();
			}
			else _lastRotate = pFile->creationDate();
		}
		else
		{
			_lastRotate.update();
			std::string tag(ROTATE_TEXT);
			DateTimeFormatter::append(tag, _lastRotate, DateTimeFormat::RFC1036_FORMAT);
			pFile->write(tag);
		}
	}
	Timestamp now;
	if (_span > now - _lastRotate)
		return false;
	/// The period restarts here as well: a new compressed file is not empty, it starts with the header of its frame.
	_lastRotate = now;
	return true;
}


//
// RotateBySizeStrategy
//


RotateBySizeStrategy::RotateBySizeStrategy(UInt64 size): _size(size)
{
	if (size == 0) throw InvalidArgumentException("size must be greater than zero");
}


RotateBySizeStrategy::~RotateBySizeStrategy()
{
}


bool RotateBySizeStrategy::mustRotate(LogFile* pFile)
{
	return pFile->size() >= _size;
}


} // namespace Poco
