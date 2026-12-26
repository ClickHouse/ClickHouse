//
// ArchiveStrategy.cpp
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


#include "Poco/ArchiveStrategy.h"
#include "Poco/NumberFormatter.h"
#include "Poco/File.h"
#include "Poco/Path.h"
#include "Poco/Buffer.h"
#include "Poco/Exception.h"
#include "Poco/ActiveDispatcher.h"
#include "Poco/ActiveMethod.h"
#include "Poco/Void.h"
#include "Poco/FileDescriptor.h"
#include <cstring>
#include <filesystem>
#include <utility>
#include <zlib.h>


namespace Poco {


namespace
{
	enum
	{
		GZIP_INPUT_SIZE  = 1024,
		GZIP_OUTPUT_SIZE = 32768
	};

	bool gzipFile(FileDescriptor& in, FileDescriptor& out, Buffer<char>& inBuffer, Buffer<char>& outBuffer)
		/// Compresses what is read from one file into the other one, in the gzip format.
		/// Returns false if reading, compressing or writing fails.
		///
		/// The compressor gets the data in pieces of GZIP_INPUT_SIZE bytes and
		/// an output buffer of GZIP_OUTPUT_SIZE bytes for each of them: the archive
		/// has the same bytes as the one that the stream classes, which did this
		/// before, made of the file.
	{
		z_stream zstr;
		std::memset(&zstr, 0, sizeof(zstr));
		if (deflateInit2(&zstr, Z_DEFAULT_COMPRESSION, Z_DEFLATED, 15 + 16, 8, Z_DEFAULT_STRATEGY) != Z_OK)
			return false;

		struct Guard
		{
			z_stream& zstr;
			~Guard() { deflateEnd(&zstr); }
		} guard{zstr};

		auto writeOutput = [&]()
		{
			std::size_t size = GZIP_OUTPUT_SIZE - zstr.avail_out;
			std::size_t written;
			if (size != 0 && !out.write(outBuffer.begin(), size, written))
				return false;
			zstr.next_out  = reinterpret_cast<unsigned char*>(outBuffer.begin());
			zstr.avail_out = GZIP_OUTPUT_SIZE;
			return true;
		};

		bool empty = true;
		for (;;)
		{
			const Int64 n = in.read(inBuffer.begin(), inBuffer.size());
			if (n < 0)
				return false;

			for (Int64 pos = 0; pos < n; pos += GZIP_INPUT_SIZE)
			{
				empty = false;
				zstr.next_in   = reinterpret_cast<unsigned char*>(inBuffer.begin() + pos);
				zstr.avail_in  = static_cast<unsigned>(n - pos < GZIP_INPUT_SIZE ? n - pos : GZIP_INPUT_SIZE);
				zstr.next_out  = reinterpret_cast<unsigned char*>(outBuffer.begin());
				zstr.avail_out = GZIP_OUTPUT_SIZE;
				for (;;)
				{
					if (deflate(&zstr, Z_NO_FLUSH) != Z_OK)
						return false;
					if (zstr.avail_out == 0 && !writeOutput())
						return false;
					if (zstr.avail_in == 0)
					{
						if (!writeOutput())
							return false;
						break;
					}
				}
			}

			/// The end of the file.
			if (static_cast<std::size_t>(n) < inBuffer.size())
				break;
		}

		/// Nothing is written for an empty file.
		if (empty)
			return true;

		for (;;)
		{
			const int rc = deflate(&zstr, Z_FINISH);
			if (rc != Z_OK && rc != Z_STREAM_END)
				return false;
			if (!writeOutput())
				return false;
			if (rc == Z_STREAM_END)
				return true;
		}
	}
}


//
// ArchiveCompressor
//


class ArchiveCompressor: public ActiveDispatcher
{
public:
	ArchiveCompressor():
		compress(this, &ArchiveCompressor::compressImpl)
	{
	}
	
	~ArchiveCompressor()
	{
		/// Join here: the worker may still be running compressImpl, which must not outlive this class.
		try
		{
			stop();
		}
		catch (...)
		{
		}
	}
	
	ActiveMethod<void, std::string, ArchiveCompressor, ActiveStarter<ActiveDispatcher> > compress;

protected:
	void compressImpl(const std::string& path)
	{
		std::string gzPath(path);
		gzPath.append(".gz");
		Buffer<char> inBuffer(8 * GZIP_INPUT_SIZE);
		Buffer<char> outBuffer(GZIP_OUTPUT_SIZE);
		FileDescriptor in(path, FileDescriptor::MODE_READ);
		FileDescriptor out(gzPath, FileDescriptor::MODE_TRUNCATE);
		if (!gzipFile(in, out, inBuffer, outBuffer))
		{
			// deflating failed - remove gz file and leave uncompressed log file
			out.close();
			Poco::File gzf(gzPath);
			gzf.remove();
			return;
		}
		out.close();
		in.close();
		/// The archive keeps the time of its last line, as `gzip` does: the purge takes the archive with the smallest time as the oldest.
		/// If this fails, the archive only looks newer; it is complete, so the source is removed anyway.
		std::error_code error;
		const auto lastModified = std::filesystem::last_write_time(path, error);
		if (!error)
			std::filesystem::last_write_time(gzPath, lastModified, error);
		File f(path);
		f.remove();
		return;
	}
};


//
// ArchiveStrategy
//


ArchiveStrategy::ArchiveStrategy(): 
	_compress(false),
	_pCompressor(0)
{
}


ArchiveStrategy::~ArchiveStrategy()
{
	delete _pCompressor;
}


void ArchiveStrategy::compress(bool flag)
{
	_compress = flag;
}


void ArchiveStrategy::moveFile(const std::string& oldPath, const std::string& newPath)
{
	/// An archive keeps its form: one that is not compressed by now (its compression failed) stays uncompressed.
	File f(oldPath);
	if (f.exists())
		f.renameTo(newPath);
	else
		File(oldPath + ".gz").renameTo(newPath + ".gz");
}


std::unique_ptr<LogFile> ArchiveStrategy::openFile(const std::string& base, bool streamCompress)
{
	if (streamCompress)
		return std::make_unique<CompressedLogFile>(base);
	return std::make_unique<LogFile>(base);
}


std::string ArchiveStrategy::rotateFile(
	std::unique_ptr<LogFile>& file,
	const std::string& base,
	const std::string& ext,
	const std::string& archived,
	bool streamCompress,
	const std::function<void()>& makeRoom)
{
	const std::string current = base + ext;
	if (!File(current).exists())
	{
		/// The file was removed from outside, so there is nothing to archive.
		file = openFile(base, streamCompress);
		return {};
	}

	/// Open the new file first: if this fails, nothing is renamed and the current file stays as it is.
	const std::string nextBase = base + ".new.incomplete";
	File nextFile(nextBase + ext);
	if (nextFile.exists())
		nextFile.remove();
	std::unique_ptr<LogFile> next = openFile(nextBase, streamCompress);

	bool currentArchived = false;
	try
	{
		makeRoom();
		File(current).renameTo(archived);
		currentArchived = true;
		next->renameTo(current);
	}
	catch (...)
	{
		next.reset();
		try
		{
			nextFile.remove();
		}
		catch (...)
		{
			/// The original error is more useful; the next attempt removes the leftover.
		}
		if (currentArchived)
		{
			try
			{
				File(archived).renameTo(current);
			}
			catch (...)
			{
				/// The current file stays archived, so the caller must open a new one.
				file.reset();
			}
		}
		throw;
	}

	file = std::move(next);
	return archived;
}


void ArchiveStrategy::compressArchived(const std::string& path)
{
	if (!_compress || path.empty())
		return;
	if (!_pCompressor) _pCompressor = new ArchiveCompressor;
	_compression.emplace(_pCompressor->compress(path));
}


bool ArchiveStrategy::isCompressing() const
{
	return _compression && !_compression->available();
}


bool ArchiveStrategy::exists(const std::string& name)
{
	File f(name);
	if (f.exists())
	{
		return true;
	}
	else if (_compress)
	{
		std::string gzName(name);
		gzName.append(".gz");
		File gzf(gzName);
		return gzf.exists();
	}
	else return false;
}


//
// ArchiveByNumberStrategy
//


ArchiveByNumberStrategy::ArchiveByNumberStrategy()
{
}


ArchiveByNumberStrategy::~ArchiveByNumberStrategy()
{
}


std::string ArchiveByNumberStrategy::archive(std::unique_ptr<LogFile> & file, bool streamCompress)
{
	std::string base = file->path();
	std::string ext = "";

	if (base.ends_with(".lz4"))
	{
		base.resize(base.size() - 4);
		ext = ".lz4";
	}

	return rotateFile(file, base, ext, base + ".0" + ext, streamCompress, [&]
	{
		int n = -1;
		std::string path;
		do
		{
			path = base;
			path.append(".");
			NumberFormatter::append(path, ++n);
			path.append(ext);
		}
		while (exists(path));

		while (n > 0)
		{
			std::string oldPath = base;
			oldPath.append(".");
			NumberFormatter::append(oldPath, n - 1);
			oldPath.append(ext);

			std::string newPath = base;
			newPath.append(".");
			NumberFormatter::append(newPath, n);
			newPath.append(ext);
			moveFile(oldPath, newPath);
			--n;
		}
	});
}


} // namespace Poco
