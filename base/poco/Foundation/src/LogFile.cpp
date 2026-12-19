//
// LogFile.cpp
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


#include "Poco/LogFile.h"


#include "LogFile_STD.cpp"


namespace Poco {


LogFile::LogFile(const std::string& path): LogFileImpl(path)
{
}


LogFile::~LogFile()
{
}


void LogFile::write(const std::string& text, bool flush)
{
	if (_broken)
	{
		/// The disk may stay full for hours: drop messages without any syscall and retry once per second.
		auto now = std::chrono::steady_clock::now();
		if (now - _lastFailure < std::chrono::seconds(1))
			return;
		_lastFailure = now;
	}

	try
	{
		if (_broken)
		{
			recover();
			_broken = false;
		}
		writeMessage(text, flush);
	}
	catch (...)
	{
		_broken = true;
		_lastFailure = std::chrono::steady_clock::now();
		/// Otherwise the next flush would write the rest of the failed data.
		discardBufferImpl();
		throw;
	}
}


void LogFile::writeMessage(const std::string& text, bool flush)
{
	writeImpl(text, flush);
}


void LogFile::recover()
{
	/// The last line may have been cut by the failed write.
	writeBinaryImpl("\n", 1, true);
}


} // namespace Poco
