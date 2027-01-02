#pragma once

#include "Poco/Net/Net.h"
#include "Poco/Net/SocketDefs.h"
#include "Poco/Timespan.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <limits>


namespace Poco {
namespace Net {

/// `Timespan::totalSeconds` returns an `int`. Keep the full seconds for Unix socket options
/// and clamp them for `select` on Windows, where `tv_sec` is only 32 bits wide.
inline timeval socketTimeoutToTimeval(const Poco::Timespan & timeout)
{
	timeval tv;
	using Seconds = decltype(tv.tv_sec);
	const auto seconds = timeout.totalMicroseconds() / Poco::Timespan::SECONDS;
	tv.tv_sec = static_cast<Seconds>(std::min<Poco::Timespan::TimeDiff>(seconds, std::numeric_limits<Seconds>::max()));
	tv.tv_usec = timeout.useconds();
	return tv;
}

/// Calls `wait(timeoutMs)` (`poll` or `epoll_wait`) until a descriptor is ready, it fails with an error other than
/// `EINTR`, or `remainingTime` has passed on the monotonic clock (the call can return 0 early). Returns the last result
/// and writes the time left to `remainingTime`. Zero is a single readiness probe, a negative time waits indefinitely.
template <typename Wait>
int waitUntilDeadline(Poco::Timespan & remainingTime, Wait && wait)
{
	using Clock = std::chrono::steady_clock;
	const Poco::Timespan::TimeDiff timeoutUs = remainingTime.totalMicroseconds();
	const bool hasDeadline = timeoutUs > 0;
	const Clock::time_point start = Clock::now();
	const Poco::Timespan::TimeDiff maxUs = std::chrono::duration_cast<std::chrono::microseconds>(Clock::time_point::max() - start).count();
	const Clock::time_point deadline = hasDeadline && timeoutUs < maxUs ? start + std::chrono::microseconds(timeoutUs) : Clock::time_point::max();

	while (true)
	{
		const Poco::Timespan::TimeDiff leftUs = remainingTime.totalMicroseconds();
		/// Rounded up, so that a wait shorter than a millisecond is not a zero-timeout probe.
		const int timeoutMs = leftUs < 0
			? -1
			: static_cast<int>(std::min<Poco::Timespan::TimeDiff>(leftUs / 1000 + (leftUs % 1000 != 0), std::numeric_limits<int>::max()));

		const int rc = wait(timeoutMs);
		const int err = rc < 0 ? errno : 0;

		if (hasDeadline)
			remainingTime = std::max<Poco::Timespan::TimeDiff>(
				0, std::chrono::duration_cast<std::chrono::microseconds>(deadline - Clock::now()).count());

		if (rc > 0)
			return rc;
		if (rc < 0 && err != POCO_EINTR)
		{
			errno = err;
			return rc;
		}
		if (rc == 0 && !hasDeadline)
			return 0;
		if (hasDeadline && remainingTime.totalMicroseconds() == 0)
			return 0;
	}
}

} } // namespace Poco::Net
