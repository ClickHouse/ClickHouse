//
// Process.h
//
// Library: Foundation
// Package: Processes
// Module:  Process
//
// Definition of the Process class.
//
// Copyright (c) 2004-2006, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//


#ifndef Foundation_Process_INCLUDED
#define Foundation_Process_INCLUDED


#include "Poco/Foundation.h"


#if   defined(POCO_OS_FAMILY_WINDOWS)
#    include "Poco/Process_WIN32U.h"
#elif defined(POCO_OS_FAMILY_UNIX)
#    include "Poco/Process_UNIX.h"
#endif


namespace Poco
{


class Foundation_API Process : public ProcessImpl
/// This class provides methods for working with processes.
{
public:
    typedef PIDImpl PID;

    static PID id();
    /// Returns the process ID of the current process.

    static void times(long & userTime, long & kernelTime);
    /// Returns the number of seconds spent by the
    /// current process in user and kernel mode.

    static bool isRunning(PID pid);
    /// Check if the process specified by given pid is running or not.

    static void kill(PID pid);
    /// Kills the process with the given pid.

    static void requestTermination(PID pid);
    /// Requests termination of the process with the give PID.
    ///
    /// On Unix platforms, this will send a SIGINT to the
    /// process and thus work with arbitrary processes.
    ///
    /// On other platforms, a global event flag
    /// will be set. Setting the flag will cause
    /// Util::ServerApplication::waitForTerminationRequest() to
    /// return. Therefore this will only work with applications
    /// based on Util::ServerApplication.
};


//
// inlines
//
inline Process::PID Process::id()
{
    return ProcessImpl::idImpl();
}


inline void Process::times(long & userTime, long & kernelTime)
{
    ProcessImpl::timesImpl(userTime, kernelTime);
}


} // namespace Poco


#endif // Foundation_Process_INCLUDED
