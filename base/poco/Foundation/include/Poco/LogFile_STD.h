//
// LogFile_STD.h
//
// Library: Foundation
// Package: Logging
// Module:  LogFile
//
// Definition of the LogFileImpl class using a file descriptor.
//
// Copyright (c) 2004-2006, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//


#ifndef Foundation_LogFile_STD_INCLUDED
#define Foundation_LogFile_STD_INCLUDED


#include <string>
#include "Poco/FileDescriptor.h"
#include "Poco/Foundation.h"
#include "Poco/Timestamp.h"


namespace Poco
{


class Foundation_API LogFileImpl
/// The implementation of LogFile.
///
/// The file is written through a file descriptor. Every write
/// to the file consists of whole messages: a message which is
/// flushed is written by a single write, together with the
/// messages which were not flushed before it.
{
public:
    LogFileImpl(const std::string & path);
    ~LogFileImpl();
    void writeImpl(const std::string & text, bool flush);
    void writeBinaryImpl(const char * data, size_t size, bool flush);
    void truncateImpl(UInt64 size);
    void discardBufferImpl();
    UInt64 sizeImpl() const;
    bool isRegularImpl() const { return _regular; }
    Timestamp creationDateImpl() const;
    const std::string & pathImpl() const;

private:
    enum
    {
        BUFFER_SIZE = 4096
        /// The data which is not flushed is written to the file when there is at least that much of it.
    };

    void writeBuffer(bool flush);
    /// Writes the buffer to the file if it must be flushed or has grown enough.

    std::string _path;
    FileDescriptor _file;
    std::string _buffer;
    /// What is not written to the file yet.
    Timestamp _creationDate;
    bool _regular;
};


} // namespace Poco


#endif // Foundation_LogFile_STD_INCLUDED
