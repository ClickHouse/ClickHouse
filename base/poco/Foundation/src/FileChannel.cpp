//
// FileChannel.cpp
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


#include "Poco/FileChannel.h"
#include "Poco/ArchiveStrategy.h"
#include "Poco/RotateStrategy.h"
#include "Poco/PurgeStrategy.h"
#include "Poco/Message.h"
#include "Poco/NumberParser.h"
#include "Poco/DateTimeFormatter.h"
#include "Poco/DateTime.h"
#include "Poco/LocalDateTime.h"
#include "Poco/String.h"
#include "Poco/Exception.h"
#include "Poco/Ascii.h"
#include "Poco/CombinedRotateStrategy.h"
#include "Poco/FileDescriptor.h"
#include <cerrno>
#include <cstring>
#include <memory>
#include <utility>
#include <unistd.h>


namespace Poco {


const std::string FileChannel::PROP_PATH           = "path";
const std::string FileChannel::PROP_ROTATION       = "rotation";
const std::string FileChannel::PROP_ARCHIVE        = "archive";
const std::string FileChannel::PROP_TIMES          = "times";
const std::string FileChannel::PROP_COMPRESS       = "compress";
const std::string FileChannel::PROP_STREAMCOMPRESS = "streamCompress";
const std::string FileChannel::PROP_PURGEAGE       = "purgeAge";
const std::string FileChannel::PROP_PURGECOUNT     = "purgeCount";
const std::string FileChannel::PROP_FLUSH          = "flush";
const std::string FileChannel::PROP_ROTATEONOPEN   = "rotateOnOpen";

FileChannel::FileChannel(): 
	_times("utc"),
	_compress(false),
	_streamCompress(false),
	_flush(true),
	_rotateOnOpen(false),
	_pArchiveStrategy(std::make_unique<ArchiveByNumberStrategy>())
{
}


FileChannel::FileChannel(const std::string& path):
	_path(path),
	_times("utc"),
	_compress(false),
	_streamCompress(false),
	_flush(true),
	_rotateOnOpen(false),
	_pArchiveStrategy(std::make_unique<ArchiveByNumberStrategy>())
{
}


FileChannel::~FileChannel()
{
	try
	{
		close();
	}
	catch (...)
	{
		poco_unexpected();
	}
}


void FileChannel::open()
{
	FastMutex::ScopedLock lock(_mutex);
	
	unsafeOpen();
}


void FileChannel::close()
{
	FastMutex::ScopedLock lock(_mutex);

	_pFile.reset();
}


void FileChannel::log(const Message& msg)
{
	FastMutex::ScopedLock lock(_mutex);

	/// Opening the file failed recently (e.g. the disk is full): drop messages instead of retrying for each of them.
	if (!_pFile && std::chrono::steady_clock::now() - _lastOpenFailure < std::chrono::seconds(1))
		return;

	try
	{
		unsafeOpen();
		unsafeRotateIfDue();
	}
	catch (...)
	{
		if (!_pFile)
			_lastOpenFailure = std::chrono::steady_clock::now();
		throw;
	}

	try
	{
		_pFile->write(msg.getText(), _flush);
    }
    catch (const WriteFileException & e)
    {
        // In case of no space left on device,
        // we try to purge old files or truncate current file.

        // NOTE: error reason is not preserved in WriteFileException, we need to check errno manually.
        // NOTE: other reasons like quota exceeded are not handled.
        // NOTE: current log message will be lost.

        /// Not while an archive is compressed: the purge could remove the source of the compression,
        /// which then fails without space as well, and the archive would be lost.
        if (errno == ENOSPC && !(_pArchiveStrategy && _pArchiveStrategy->isCompressing()))
        {
            PurgeOneFileStrategy().purge(_path);
        }
    }
}

	
void FileChannel::setProperty(const std::string& name, const std::string& value)
{
	FastMutex::ScopedLock lock(_mutex);

	if (name == PROP_TIMES)
	{
		_times = value;

		if (!_rotation.empty())
			setRotation(_rotation);

		if (!_archive.empty())
			setArchive(_archive);
	}
	else if (name == PROP_PATH)
		_path = value;
	else if (name == PROP_ROTATION)
		setRotation(value);
	else if (name == PROP_ARCHIVE)
		setArchive(value);
	else if (name == PROP_COMPRESS)
		setCompress(value);
	else if (name == PROP_STREAMCOMPRESS)
		setStreamCompress(value);
	else if (name == PROP_PURGEAGE)
		setPurgeAge(value);
	else if (name == PROP_PURGECOUNT)
		setPurgeCount(value);
	else if (name == PROP_FLUSH)
		setFlush(value);
	else if (name == PROP_ROTATEONOPEN)
		setRotateOnOpen(value);
	else
		Channel::setProperty(name, value);
}


std::string FileChannel::getProperty(const std::string& name) const
{
	if (name == PROP_TIMES)
		return _times;
	else if (name == PROP_PATH)
		return _path;
	else if (name == PROP_ROTATION)
		return _rotation;
	else if (name == PROP_ARCHIVE)
		return _archive;
	else if (name == PROP_COMPRESS)
		return std::string(_compress ? "true" : "false");
	else if (name == PROP_STREAMCOMPRESS)
		return std::string(_streamCompress ? "true" : "false");
	else if (name == PROP_PURGEAGE)
		return _purgeAge;
	else if (name == PROP_PURGECOUNT)
		return _purgeCount;
	else if (name == PROP_FLUSH)
		return std::string(_flush ? "true" : "false");
	else if (name == PROP_ROTATEONOPEN)
		return std::string(_rotateOnOpen ? "true" : "false");
	else
		return Channel::getProperty(name);
}


Timestamp FileChannel::creationDate() const
{
	if (_pFile)
		return _pFile->creationDate();
	else
		return 0;
}

	
UInt64 FileChannel::size() const
{
	if (_pFile)
		return _pFile->size();
	else
		return 0;
}


const std::string& FileChannel::path() const
{
	return _path;
}


void FileChannel::setRotation(const std::string& rotation)
{
	_pRotateStrategy = std::make_unique<CombinedRotateStrategy>(rotation, _times);
	_rotation = rotation;
}


void FileChannel::setArchiveStrategy(std::unique_ptr<ArchiveStrategy> strategy)
{
	poco_check_ptr (strategy.get());
	FastMutex::ScopedLock lock(_mutex);

	strategy->compress(_compress && !_streamCompress);
	_pArchiveStrategy = std::move(strategy);
}


void FileChannel::setArchive(const std::string& archive)
{
	std::unique_ptr<ArchiveStrategy> pStrategy;
	if (archive == "number")
	{
		pStrategy = std::make_unique<ArchiveByNumberStrategy>();
	}
	else if (archive == "timestamp")
	{
		if (_times == "utc")
			pStrategy = std::make_unique<ArchiveByTimestampStrategy<DateTime>>();
		else if (_times == "local")
			pStrategy = std::make_unique<ArchiveByTimestampStrategy<LocalDateTime>>();
		else
			throw PropertyNotSupportedException("times", _times);
	}
	else throw InvalidArgumentException("archive", archive);
	pStrategy->compress(_compress && !_streamCompress);
	_pArchiveStrategy = std::move(pStrategy);
	_archive = archive;
}


void FileChannel::setCompress(const std::string& compress)
{
	_compress = icompare(compress, "true") == 0;
	if (_pArchiveStrategy)
		_pArchiveStrategy->compress(_compress && !_streamCompress);
}


void FileChannel::setStreamCompress(const std::string& streamCompress)
{
	_streamCompress = icompare(streamCompress, "true") == 0;

	if (_pArchiveStrategy)
		_pArchiveStrategy->compress(_compress && !_streamCompress);
}


void FileChannel::setPurgeAge(const std::string& age)
{
	if (setNoPurge(age)) return;

	std::string::const_iterator nextToDigit;
	int num = extractDigit(age, &nextToDigit);
	Timespan::TimeDiff factor = extractFactor(age, nextToDigit);

	_pPurgeStrategy = std::make_unique<PurgeByAgeStrategy>(Timespan(num * factor));
	_purgeAge = age;
}


void FileChannel::setPurgeCount(const std::string& count)
{
	if (setNoPurge(count)) return;

	_pPurgeStrategy = std::make_unique<PurgeByCountStrategy>(extractDigit(count));
	_purgeCount = count;
}


void FileChannel::setFlush(const std::string& flush)
{
	_flush = icompare(flush, "true") == 0;
}


void FileChannel::setRotateOnOpen(const std::string& rotateOnOpen)
{
	_rotateOnOpen = icompare(rotateOnOpen, "true") == 0;
}


void FileChannel::purge()
{
	if (_pPurgeStrategy)
	{
		try
		{
			_pPurgeStrategy->purge(_path);
		}
		catch (...)
		{
		}
	}
}


void FileChannel::unsafeOpen()
{
	if (!_pFile)
	{
		_pFile = newLogFile();
		if (_rotateOnOpen && _pFile->size() > 0)
		{
			_rotationPending = true;
			unsafeRotateIfDue();
		}
	}
}


namespace
{
std::string currentExceptionText()
{
	try
	{
		throw;
	}
	catch (const Exception& e)
	{
		return e.displayText();
	}
	catch (const std::exception& e)
	{
		return e.what();
	}
	catch (...)
	{
		return "unknown error";
	}
}

void writeToStderr(const std::string& text)
{
	const char* data = text.data();
	size_t size = text.size();
	while (size > 0)
	{
		ssize_t res = ::write(STDERR_FILENO, data, size);
		if (res < 0 && errno == EINTR)
			continue;
		if (res <= 0)
			return;
		data += res;
		size -= static_cast<size_t>(res);
	}
}
}


void FileChannel::unsafeRotateIfDue()
{
	if (!_pArchiveStrategy)
		return;

	std::string archived;
	try
	{
		if (!_rotationPending && !(_pRotateStrategy && _pRotateStrategy->mustRotate(_pFile.get())))
		{
			_rotationFailureReported = false;
			return;
		}
		_rotationPending = true;
		/// The compression of the previous archive works on file names: the renames and the purge wait for it to end.
		/// Meanwhile logging continues in the current file, and the first message after the compression rotates it.
		if (_pArchiveStrategy->isCompressing())
			return;
		archived = _pArchiveStrategy->archive(_pFile, _streamCompress);
		/// The new file is in place: a failure below must not rotate it again.
		_rotationPending = false;
	}
	catch (...)
	{
		/// The current file is still open: keep logging into it and retry with the next message.
		/// A pending rotation stays pending; a failed check is simply repeated.
		if (!_pFile)
			throw;
		/// Report once per failure, to stderr: the file holds records formatted above this channel, for example JSON.
		if (!_rotationFailureReported)
			writeToStderr("Log file rotation failed for " + _path + ", logging continues in the current file: " + currentExceptionText() + "\n");
		_rotationFailureReported = true;
		return;
	}

	_rotationFailureReported = false;
	/// Purge before the compression starts: while it runs, the archive exists twice, with and without `.gz`.
	purge();

	try
	{
		_pArchiveStrategy->compressArchived(archived);
	}
	catch (...)
	{
		writeToStderr("Cannot compress archived log file " + archived + ", it stays uncompressed: " + currentExceptionText() + "\n");
	}

	// we must call mustRotate() again to give the
	// RotateByIntervalStrategy a chance to write its timestamp
	// to the new file.
	if (_pRotateStrategy)
		_pRotateStrategy->mustRotate(_pFile.get());
}


namespace
{
void archiveByNumber(const std::string& basePath)
	/// A monotonic increasing number is appended to the
	/// log file name. The most recent archived file
	/// always has the number zero.
{
	std::string base = basePath;
	std::string ext = "";

	if (base.ends_with(".lz4"))
	{
		base.resize(base.size() - 4);
		ext = ".lz4";
	}
	
	int n = -1;
	std::string path;
	File f;
	do
	{
		path = base;
		path.append(".");
		NumberFormatter::append(path, ++n);
		path.append(ext);
		f = path;
	}
	while (f.exists());
	
	while (n >= 0)
	{
		std::string oldPath = base;
		if (n > 0)
		{
			oldPath.append(".");
			NumberFormatter::append(oldPath, n - 1);
		}
		oldPath.append(ext);

		std::string newPath = base;
		newPath.append(".");
		NumberFormatter::append(newPath, n);
		newPath.append(ext);
		f = oldPath;
		if (f.exists())
			f.renameTo(newPath);
		--n;
	}
}
}


void FileChannel::archiveCorrupted(const std::string& path)
{
	Poco::File file(path + ".lz4");
	if (file.exists())
	{
		Poco::File::FileSize size = file.getSize();
		if (size > 0)
		{
			bool err = false;

			if (size < 4)
			{
				err = true;
			}
			else
			{
				char buffer[4];
				FileDescriptor descriptor(path + ".lz4", FileDescriptor::MODE_READ);

				if (descriptor.seek(-4, FileDescriptor::SEEK_FROM_END) == -1 || descriptor.read(buffer, 4) != 4)
					err = true;
				else if (std::memcmp(buffer, "\0\0\0\0", 4) != 0)
					err = true;
			}

			if (err)
			{
				file.renameTo(path + ".incomplete.lz4");
				archiveByNumber(path + ".incomplete.lz4");
			}
				
		}
	}
}

std::unique_ptr<LogFile> FileChannel::newLogFile()
{
	if (_streamCompress) {
		archiveCorrupted(_path);
		return std::make_unique<CompressedLogFile>(_path);
	}
	else
	{
		return std::make_unique<LogFile>(_path);
	}
}


bool FileChannel::setNoPurge(const std::string& value)
{
	if (value.empty() || 0 == icompare(value, "none"))
	{
		_pPurgeStrategy.reset();
		_purgeAge = "none";
		return true;
	}
	else return false;
}


int FileChannel::extractDigit(const std::string& value, std::string::const_iterator* nextToDigit) const
{
	std::string::const_iterator it  = value.begin();
	std::string::const_iterator end = value.end();
	int digit 						= 0;

	while (it != end && Ascii::isSpace(*it)) ++it;
	while (it != end && Ascii::isDigit(*it))
	{ 
		digit *= 10;
		digit += *it++ - '0';
	}

	if (digit == 0)
		throw InvalidArgumentException("Zero is not valid purge age.");	

	if (nextToDigit) *nextToDigit = it;
	return digit;
}


Timespan::TimeDiff FileChannel::extractFactor(const std::string& value, std::string::const_iterator start) const
{
	while (start != value.end() && Ascii::isSpace(*start)) ++start;

	std::string unit;
	while (start != value.end() && Ascii::isAlpha(*start)) unit += *start++;
 
	if (unit == "seconds")
		return Timespan::SECONDS;
	if (unit == "minutes")
		return Timespan::MINUTES;
	else if (unit == "hours")
		return Timespan::HOURS;
	else if (unit == "days")
		return Timespan::DAYS;
	else if (unit == "weeks")
		return 7 * Timespan::DAYS;
	else if (unit == "months")
		return 30 * Timespan::DAYS;
	else throw InvalidArgumentException("purgeAge", value);

	return Timespan::TimeDiff();
}



} // namespace Poco
