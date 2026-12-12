//
// CompressedLogFile.h
//
// Library: Foundation
// Package: Logging
// Module:  CompressedLogFile
//
// Definition of the LogFile class.
//
// Copyright (c) 2004-2006, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//


#ifndef Foundation_CompressedLogFile_INCLUDED
#define Foundation_CompressedLogFile_INCLUDED


#include "Poco/Buffer.h"
#include "Poco/Foundation.h"
#include "Poco/LogFile.h"

#include <lz4.h>
#include <lz4frame.h>


namespace Poco
{


class Foundation_API CompressedLogFile : public LogFile
{
public:
    CompressedLogFile(const std::string & path);
    /// Allocates buffer and initializes compession state.

    ~CompressedLogFile();
    /// Destoys CompressedLogFile

protected:
    void writeMessage(const std::string & text, bool flush) override;

    void recover() override;
    /// Cuts the partial block, ends the frame after the last complete block and starts a new one.

private:
    void writeBlocks(const char * data, size_t length);
    /// Writes complete LZ4 blocks and remembers where they end.

    Poco::Buffer<char> _buffer;
    UInt64 _goodSize = 0;

    LZ4F_preferences_t _kPrefs;
    LZ4F_compressionContext_t _ctx;
};


} // namespace Poco


#endif // Foundation_CompressedLogFile_INCLUDED
