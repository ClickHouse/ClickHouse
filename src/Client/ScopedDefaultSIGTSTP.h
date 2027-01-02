#pragma once

#include <csignal>

#include <boost/noncopyable.hpp>

namespace DB
{

/// Keep one while the client waits for a program that it has started: on Ctrl+Z the client's own SIGTSTP handler
/// returns, so the client would keep waiting for the stopped program, and the shell would not get the terminal back.
class ScopedDefaultSIGTSTP : private boost::noncopyable
{
public:
    ScopedDefaultSIGTSTP();
    ~ScopedDefaultSIGTSTP();

private:
#if !defined(OS_WINDOWS)
    struct sigaction saved_action{};
#endif
};

}
