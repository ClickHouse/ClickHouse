//
// LogFile.h
//
// Library: Foundation
// Package: Logging
// Module:  LogFile
//
// Definition of the LogFile class.
//
// Copyright (c) 2004-2006, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//


#ifndef Foundation_LogFile_INCLUDED
#define Foundation_LogFile_INCLUDED


#include "Poco/Foundation.h"

#include <chrono>


#    include "Poco/LogFile_STD.h"


namespace Poco
{


class Foundation_API LogFile : public LogFileImpl
/// This class is used by FileChannel to work
/// with a log file.
{
public:
    LogFile(const std::string & path);
    /// Creates the LogFile.

    virtual ~LogFile();
    /// Destroys the LogFile.

    void write(const std::string & text, bool flush = true);
    /// Writes the given text to the log file.
    /// If flush is true, the text will be immediately
    /// flushed to the file.
    /// After a failed write, messages are dropped and the write is retried once per second.

    void writeBinary(const char * data, size_t size, bool flush = true);
    /// Writes the given bytes to the log file.
    /// If flush is true, the text will be immediately
    /// flushed to the file.

    UInt64 size() const;
    /// Returns the current size in bytes of the log file.

    Timestamp creationDate() const;
    /// Returns the date and time the log file was created.

    const std::string & path() const;
    /// Returns the path given in the constructor.

    bool isRegular() const;
    /// Returns false if the log file is a pipe, a terminal or a device: it is never rotated.

protected:
    virtual void writeMessage(const std::string & text, bool flush);

    virtual void recover();
    /// Called before the first write after a failed one.

    bool isBroken() const { return _broken; }

private:
    bool _broken = false;
    std::chrono::steady_clock::time_point _lastFailure;
};


//
// inlines
//
inline void LogFile::writeBinary(const char * data, size_t data_size, bool flush)
{
    writeBinaryImpl(data, data_size, flush);
}


inline UInt64 LogFile::size() const
{
    return sizeImpl();
}


inline Timestamp LogFile::creationDate() const
{
    return creationDateImpl();
}


inline bool LogFile::isRegular() const
{
    return isRegularImpl();
}


inline const std::string & LogFile::path() const
{
    return pathImpl();
}


} // namespace Poco


#endif // Foundation_LogFile_INCLUDED
