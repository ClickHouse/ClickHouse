//
// Process_UNIX.h
//
// Library: Foundation
// Package: Processes
// Module:  Process
//
// Definition of the ProcessImpl class for Unix.
//
// Copyright (c) 2004-2006, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//


#ifndef Foundation_Process_UNIX_INCLUDED
#define Foundation_Process_UNIX_INCLUDED


#include <unistd.h>
#include "Poco/Foundation.h"


namespace Poco
{


class Foundation_API ProcessImpl
{
public:
    typedef pid_t PIDImpl;

    static PIDImpl idImpl();
    static void timesImpl(long & userTime, long & kernelTime);
    static void killImpl(PIDImpl pid);
    static bool isRunningImpl(PIDImpl pid);
    static void requestTerminationImpl(PIDImpl pid);
};


} // namespace Poco


#endif // Foundation_Process_UNIX_INCLUDED
