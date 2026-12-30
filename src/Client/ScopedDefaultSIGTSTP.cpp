#include <Client/ScopedDefaultSIGTSTP.h>

#include <Common/ErrnoException.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_SET_SIGNAL_HANDLER;
}

#if defined(OS_WINDOWS)

ScopedDefaultSIGTSTP::ScopedDefaultSIGTSTP() = default;
ScopedDefaultSIGTSTP::~ScopedDefaultSIGTSTP() = default;

#else

ScopedDefaultSIGTSTP::ScopedDefaultSIGTSTP()
{
    struct sigaction default_action{};
    /// glibc and the Emscripten libc define `sa_handler` as a self-referential macro.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"
    default_action.sa_handler = SIG_DFL;
#pragma clang diagnostic pop
    sigemptyset(&default_action.sa_mask);
    if (0 != sigaction(SIGTSTP, &default_action, &saved_action))
        throw ErrnoException(ErrorCodes::CANNOT_SET_SIGNAL_HANDLER, "Cannot reset the SIGTSTP handler");
}

ScopedDefaultSIGTSTP::~ScopedDefaultSIGTSTP()
{
    sigaction(SIGTSTP, &saved_action, nullptr);
}

#endif

}
