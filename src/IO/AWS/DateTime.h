#pragma once

#include "config.h"

#if USE_AWS_S3

#include <base/types.h>

#include <chrono>
#include <optional>


namespace DB::AWS
{

using TimePoint = std::chrono::system_clock::time_point;

/// `20150830T123600Z`: the form of `x-amz-date`.
String formatISO8601Basic(TimePoint time);

/// `20150830`: the date of the credential scope.
String formatDateBasic(TimePoint time);

/// `2015-08-30T12:36:00Z`.
String formatISO8601(TimePoint time);

/// Parses a timestamp of a response: ISO 8601 (`2015-08-30T12:36:00.000Z`), as in the XML and JSON documents,
/// or RFC 1123 (`Sun, 30 Aug 2015 12:36:00 GMT`), as in the HTTP headers. The precision is a millisecond.
std::optional<TimePoint> tryParseDateTime(std::string_view text);

/// A number of seconds since the epoch, possibly with a fraction: the form of the JSON protocol.
TimePoint fromEpochSeconds(double seconds);

}

#endif
