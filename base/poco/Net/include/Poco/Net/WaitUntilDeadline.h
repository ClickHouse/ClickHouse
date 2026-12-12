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

/// Calls `wait(timeoutMs)`, a `poll` or `epoll_wait`, until it reports a ready descriptor or fails with an error other
/// than `EINTR`, or `remainingTime` has passed, and returns its last result (`errno` is that of a failure). A positive
/// wait ends only at its deadline on the monotonic clock, because the call can return 0 before it; the time that is
/// left is written back to `remainingTime` after every call. Zero is a single readiness probe, a negative time waits
/// indefinitely.
template <typename Wait>
int waitUntilDeadline(Poco::Timespan & remainingTime, Wait && wait)
{
	using Clock = std::chrono::steady_clock;
	const Poco::Timespan::TimeDiff timeoutUs = remainingTime.totalMicroseconds();
	const bool hasDeadline = timeoutUs > 0;
	const Clock::time_point start = Clock::now();
	/// A timeout beyond what the clock can represent waits without a deadline of its own.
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
		/// Nothing ready, or interrupted: wait again for the rest, unless this was a probe or the time is up.
		if (rc == 0 && !hasDeadline)
			return 0;
		if (hasDeadline && remainingTime.totalMicroseconds() == 0)
			return 0;
	}
}

} } // namespace Poco::Net
