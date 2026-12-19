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
	bool compressed = false;
	Path p(oldPath);
	File f(oldPath);
	if (!f.exists())
	{
		f = oldPath + ".gz";
		compressed = true;
	}
	std::string mvPath(newPath);
	if (_compress || compressed)
		mvPath.append(".gz");
	if (!_compress || compressed)
	{
		f.renameTo(mvPath);
	}
	else
	{
		f.renameTo(newPath);
		if (!_pCompressor) _pCompressor = new ArchiveCompressor;
		_pCompressor->compress(newPath);
	}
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


LogFile* ArchiveByNumberStrategy::archive(LogFile* pFile, bool streamCompress)
{
	std::string base = pFile->path();
	std::string ext = "";

	if (base.ends_with(".lz4"))
	{
		base.resize(base.size() - 4);
		ext = ".lz4";
	}

	delete pFile;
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
		moveFile(oldPath, newPath);
		--n;
	}

	if (streamCompress)
		return new CompressedLogFile(base);
	else
		return new LogFile(base);
}


} // namespace Poco
