//
// CompressedLogFile.cpp
//
// Library: Foundation
// Package: Logging
// Module:  CompressedLogFile
//
// Copyright (c) 2004-2006, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//


#include "Poco/CompressedLogFile.h"

namespace Poco {

namespace
{
/// The end mark of an LZ4 frame without a content checksum.
constexpr char END_MARK[4] = {};
}


CompressedLogFile::CompressedLogFile(const std::string& path): 
	LogFile(path + ".lz4"),
	_buffer(0)
{
	memset(&_kPrefs, 0, sizeof(_kPrefs));

	size_t ret = LZ4F_createCompressionContext(&_ctx, LZ4F_VERSION);

	if (LZ4F_isError(ret))
		throw IOException(LZ4F_getErrorName(ret));

	try
	{
		/// That should be enough
		_buffer.setCapacity(LZ4F_compressBound(16 * 1024, &_kPrefs));

		/// Write frame header and check for errors
		size_t header_size = LZ4F_compressBegin(_ctx, static_cast<void *>(_buffer.begin()), _buffer.capacity(), &_kPrefs);

		if (LZ4F_isError(header_size))
			throw IOException(LZ4F_getErrorName(header_size));

		writeBlocks(_buffer.begin(), header_size);
	}
	catch (...)
	{
		LZ4F_freeCompressionContext(_ctx);
		throw;
	}
}

CompressedLogFile::~CompressedLogFile()
{
	try
	{
		if (isBroken())
		{
			/// The data buffered in the context may reference the lost blocks, so it is dropped.
			truncateImpl(_goodSize);
			writeBinary(END_MARK, sizeof(END_MARK), true);
		}
		else
		{
			size_t end_size = LZ4F_compressEnd(_ctx, static_cast<void *>(_buffer.begin()), _buffer.capacity(), nullptr);
			if (!LZ4F_isError(end_size))
				writeBinary(_buffer.begin(), end_size, true);
		}
	}
	catch (...)
	{
		/// The file cannot be written (e.g. the disk is full): it is left without the end mark, as after a crash.
	}

	LZ4F_freeCompressionContext(_ctx);
}

void CompressedLogFile::writeBlocks(const char * data, size_t length)
{
	/// Flushed, so that the file on disk ends exactly at `_goodSize`. It is called once per LZ4 block, not per message.
	writeBinary(data, length, true);
	_goodSize = size();
}

void CompressedLogFile::recover()
{
	/// Nothing written after a partial block could be decoded.
	truncateImpl(_goodSize);

	size_t header_size = LZ4F_compressBegin(_ctx, static_cast<void *>(_buffer.begin()), _buffer.capacity(), &_kPrefs);
	if (LZ4F_isError(header_size))
		throw IOException(LZ4F_getErrorName(header_size));

	/// Concatenated frames are decoded as one stream.
	writeBinary(END_MARK, sizeof(END_MARK), false);
	writeBlocks(_buffer.begin(), header_size);

	/// The last line may have been cut at the block boundary.
	writeMessage({}, false);
}

void CompressedLogFile::writeMessage(const std::string& text, bool flush)
{
	size_t in_capacity = text.size();
	const char * in_data = text.data();

	while (in_capacity > 0)
	{
		/// LZ4F_compressUpdate compresses whole input buffer at once so we need to shink it manually
		size_t cur_buffer_size = in_capacity;

		while (_buffer.capacity() < LZ4F_compressBound(cur_buffer_size, &_kPrefs))
			cur_buffer_size /= 2;

		size_t compressed_size = LZ4F_compressUpdate(
			_ctx,
			static_cast<void *>(_buffer.begin()),
			_buffer.capacity(),
			static_cast<const void *>(in_data),
			cur_buffer_size,
			nullptr);

		if (LZ4F_isError(compressed_size))
			throw IOException(LZ4F_getErrorName(compressed_size));
		
		if (compressed_size > 0)
			writeBlocks(_buffer.begin(), compressed_size);

		in_capacity -= cur_buffer_size;
		in_data += cur_buffer_size;
	}

	char newline = '\n';

	size_t compressed_size = LZ4F_compressUpdate(
		_ctx,
		static_cast<void *>(_buffer.begin()),
		_buffer.capacity(),
		&newline,
		sizeof(newline),
		nullptr);

	if (LZ4F_isError(compressed_size))
		throw IOException(LZ4F_getErrorName(compressed_size));
	
	if (compressed_size == 0 && flush)
	{
		compressed_size = LZ4F_flush(_ctx, static_cast<void *>(_buffer.begin()), _buffer.capacity(), nullptr);

		if (LZ4F_isError(compressed_size))
			throw IOException(LZ4F_getErrorName(compressed_size));
	}
		

	if (compressed_size > 0)
		writeBlocks(_buffer.begin(), compressed_size);
}


} // namespace Poco
