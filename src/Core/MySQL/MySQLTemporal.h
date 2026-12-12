#pragma once

#include <base/types.h>


namespace DB
{

namespace MySQLReplication
{

/** The ranges of the parts of the temporal values of MySQL and MariaDB.
  *
  * The binary forms of these values (in the binary log and inside of `JSON` values) have more bits than the ranges
  * need: six bits for the minutes, 24 bits for the microseconds, and so on. The servers write only the values
  * of the ranges, so the other ones are of a damaged value or of a form which is not known here, and such a value
  * must not be taken as if it were a value of the table.
  *
  * A date can have a zero month and a zero day, and a day which the month does not have (`ALLOW_INVALID_DATES`):
  * these are values which the servers store. The hours of `TIME` are up to 838.
  */

/// Returns what is out of its range, or nullptr if every part is in its range.
inline const char * findInvalidPartOfDateTime(
    UInt64 year, UInt64 month, UInt64 day, UInt64 hour, UInt64 minute, UInt64 second, UInt64 microsecond)
{
    if (year > 9999)
        return "the year is greater than 9999";
    if (month > 12)
        return "the month is greater than 12";
    if (day > 31)
        return "the day is greater than 31";
    if (hour > 23)
        return "the hour is greater than 23";
    if (minute > 59)
        return "the minute is greater than 59";
    if (second > 59)
        return "the second is greater than 59";
    if (microsecond > 999999)
        return "the fraction of a second is greater than 999999 microseconds";
    return nullptr;
}

inline const char * findInvalidPartOfTime(UInt64 hour, UInt64 minute, UInt64 second, UInt64 microsecond)
{
    if (hour > 838)
        return "the hour is greater than 838";
    if (minute > 59)
        return "the minute is greater than 59";
    if (second > 59)
        return "the second is greater than 59";
    if (microsecond > 999999)
        return "the fraction of a second is greater than 999999 microseconds";
    return nullptr;
}

}

}
