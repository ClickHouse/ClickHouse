#include "config.h"

#if USE_AWS_S3

#include <IO/AWS/DateTime.h>

#include <gtest/gtest.h>

using namespace DB;

namespace
{

AWS::TimePoint fromSeconds(Int64 seconds)
{
    return AWS::TimePoint(std::chrono::seconds(seconds));
}

AWS::TimePoint fromMilliseconds(Int64 milliseconds)
{
    return AWS::TimePoint(std::chrono::milliseconds(milliseconds));
}

/// 2015-08-30 12:36:00 UTC, the time of the examples of the Signature Version 4.
constexpr Int64 example_time = 1440938160;

}

TEST(AWSDateTime, Format)
{
    EXPECT_EQ(AWS::formatISO8601Basic(fromSeconds(example_time)), "20150830T123600Z");
    EXPECT_EQ(AWS::formatDateBasic(fromSeconds(example_time)), "20150830");
    EXPECT_EQ(AWS::formatISO8601(fromSeconds(example_time)), "2015-08-30T12:36:00Z");

    EXPECT_EQ(AWS::formatISO8601Basic(fromSeconds(0)), "19700101T000000Z");
    EXPECT_EQ(AWS::formatISO8601Basic(fromSeconds(1369353600)), "20130524T000000Z");
    EXPECT_EQ(AWS::formatISO8601(fromSeconds(1255369830)), "2009-10-12T17:50:30Z");

    /// The fraction of a second is dropped, not rounded.
    EXPECT_EQ(AWS::formatISO8601Basic(fromMilliseconds(example_time * 1000 + 999)), "20150830T123600Z");

    /// The last second of a day and the first one of the next day: the date of the credential scope changes.
    EXPECT_EQ(AWS::formatISO8601Basic(fromSeconds(1369353600 - 1)), "20130523T235959Z");
    EXPECT_EQ(AWS::formatDateBasic(fromSeconds(1369353600 - 1)), "20130523");
    EXPECT_EQ(AWS::formatDateBasic(fromSeconds(1369353600)), "20130524");

    /// After the year 2038, and before the epoch.
    EXPECT_EQ(AWS::formatISO8601(fromSeconds(2147483648)), "2038-01-19T03:14:08Z");
    EXPECT_EQ(AWS::formatISO8601(fromSeconds(-1)), "1969-12-31T23:59:59Z");
}

TEST(AWSDateTime, ParseISO8601)
{
    /// As in the XML and JSON documents: `LastModified` of S3, `Expiration` of the credentials.
    EXPECT_EQ(AWS::tryParseDateTime("2015-08-30T12:36:00Z"), fromSeconds(example_time));
    EXPECT_EQ(AWS::tryParseDateTime("2015-08-30T12:36:00.000Z"), fromSeconds(example_time));
    EXPECT_EQ(AWS::tryParseDateTime("2015-08-30T12:36:00.123Z"), fromMilliseconds(example_time * 1000 + 123));
    EXPECT_EQ(AWS::tryParseDateTime("2009-10-12T17:50:30.000Z"), fromSeconds(1255369830));
    EXPECT_EQ(AWS::tryParseDateTime("2023-01-01T00:00:00Z"), fromSeconds(1672531200));
    EXPECT_EQ(AWS::tryParseDateTime("2038-01-19T03:14:08Z"), fromSeconds(2147483648));

    /// With an offset from UTC.
    EXPECT_EQ(AWS::tryParseDateTime("2015-08-30T12:36:00+02:00"), fromSeconds(1440930960));
    EXPECT_EQ(AWS::tryParseDateTime("2015-08-30T12:36:00+00:00"), fromSeconds(example_time));
}

TEST(AWSDateTime, ParseRFC1123)
{
    /// As in the HTTP headers: `Last-Modified`.
    EXPECT_EQ(AWS::tryParseDateTime("Sun, 30 Aug 2015 12:36:00 GMT"), fromSeconds(example_time));
    EXPECT_EQ(AWS::tryParseDateTime("Mon, 12 Oct 2009 17:50:00 GMT"), fromSeconds(1255369800));
}

TEST(AWSDateTime, ParseFailure)
{
    EXPECT_EQ(AWS::tryParseDateTime(""), std::nullopt);
    EXPECT_EQ(AWS::tryParseDateTime("not a date"), std::nullopt);
    EXPECT_EQ(AWS::tryParseDateTime("Z"), std::nullopt);
}

TEST(AWSDateTime, RoundTrip)
{
    for (Int64 seconds : {Int64(0), Int64(951782400), example_time, Int64(1709164800), Int64(2147483648)})
    {
        auto time = fromSeconds(seconds);
        EXPECT_EQ(AWS::tryParseDateTime(AWS::formatISO8601(time)), time) << seconds;
    }
}

TEST(AWSDateTime, EpochSeconds)
{
    /// The JSON protocol sends timestamps as numbers.
    EXPECT_EQ(AWS::fromEpochSeconds(1440938160), fromSeconds(example_time));
    EXPECT_EQ(AWS::fromEpochSeconds(1440938160.5), fromMilliseconds(example_time * 1000 + 500));
    EXPECT_EQ(AWS::fromEpochSeconds(0), fromSeconds(0));
}

#endif
