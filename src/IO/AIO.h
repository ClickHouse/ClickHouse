#pragma once

#include <boost/core/noncopyable.hpp>

#if defined(OS_LINUX)

/// https://stackoverflow.com/questions/20759750/resolving-redefinition-of-timespec-in-time-h
#    define timespec linux_timespec
#    define timeval linux_timeval
#    define itimerspec linux_itimerspec
#    define sigset_t linux_sigset_t

#    include <linux/aio_abi.h>

#    undef timespec
#    undef timeval
#    undef itimerspec
#    undef sigset_t


/** Small wrappers for asynchronous I/O.
  */

int io_setup(unsigned nr, aio_context_t * ctxp);

int io_destroy(aio_context_t ctx);

/// last argument is an array of pointers technically speaking
int io_submit(aio_context_t ctx, long nr, struct iocb * iocbpp[]); /// NOLINT

int io_getevents(aio_context_t ctx, long min_nr, long max_nr, io_event * events, struct timespec * timeout); /// NOLINT


struct AIOContext : private boost::noncopyable
{
    aio_context_t ctx = 0;

    AIOContext() = default;
    explicit AIOContext(unsigned int nr_events);
    ~AIOContext();
    AIOContext(AIOContext && rhs) noexcept;
    AIOContext & operator=(AIOContext && rhs) noexcept;
};

#elif defined(OS_FREEBSD)

#    include <aio.h>
#    include <sys/event.h>
#    include <sys/time.h>
#    include <sys/types.h>

typedef struct kevent io_event;
typedef int aio_context_t;

struct iocb
{
    struct aiocb aio;
    long aio_data;
};

int io_setup(void);

int io_destroy(int ctx);

/// last argument is an array of pointers technically speaking
int io_submit(int ctx, long nr, struct iocb * iocbpp[]);

int io_getevents(int ctx, long min_nr, long max_nr, struct kevent * events, struct timespec * timeout);


struct AIOContext : private boost::noncopyable
{
    int ctx;

    AIOContext(unsigned int nr_events = 128);
    ~AIOContext();
};

#elif defined(OS_DARWIN)

#    include <aio.h>
#    include <sys/types.h>

/// macOS has POSIX aio but not Linux AIO and not FreeBSD's SIGEV_KEVENT notification. POSIX aio
/// also caps outstanding operations at _SC_AIO_MAX (90 here), which the SSD cache's read window can
/// exceed - and the caller only retries io_submit on EINTR, not the EAGAIN that would follow. So
/// this shim performs the I/O synchronously behind the io_submit/io_getevents interface (used only
/// by the SSD cache dictionary storage). Requests are set up as FreeBSD-style aiocb; results are
/// read Linux-style via io_event::res.

struct iocb
{
    struct aiocb aio;
    long aio_data;
};

struct io_event
{
    long data;    /// copied from iocb::aio_data
    ssize_t res;  /// bytes transferred, or -1 on error
};

struct DarwinAIOContext;
using aio_context_t = DarwinAIOContext *;

int io_setup(unsigned nr, aio_context_t * ctxp);

int io_destroy(aio_context_t ctx);

/// last argument is an array of pointers technically speaking
int io_submit(aio_context_t ctx, long nr, struct iocb * iocbpp[]);

int io_getevents(aio_context_t ctx, long min_nr, long max_nr, struct io_event * events, struct timespec * timeout);


struct AIOContext : private boost::noncopyable
{
    aio_context_t ctx = nullptr;

    AIOContext() = default;
    explicit AIOContext(unsigned int nr_events);
    ~AIOContext();
    AIOContext(AIOContext && rhs) noexcept;
    AIOContext & operator=(AIOContext && rhs) noexcept;
};

#endif
