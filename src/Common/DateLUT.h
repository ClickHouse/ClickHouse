#pragma once

#include <base/DayNum.h>
#include <base/defines.h>
#include <base/types.h>

#include <boost/noncopyable.hpp>

#include <atomic>
#include <memory>
#include <mutex>
#include <unordered_map>

class DateLUTImpl;


/// This class provides lazy initialization and lookup of singleton DateLUTImpl objects for a given timezone.
class DateLUT : private boost::noncopyable
{
public:
    /// Return DateLUTImpl instance for session timezone.
    /// session_timezone is a session-level setting.
    /// If setting is not set, returns the server timezone.
    static const DateLUTImpl & instance();

    static ALWAYS_INLINE const DateLUTImpl & instance(std::string_view time_zone)
    {
        if (time_zone.empty())
            return instance();

        const auto & date_lut = getInstance();
        /// Without the lock of `getImplementation`: many callers ask for UTC once per row.
        if (time_zone == "UTC")
            return *date_lut.utc_impl;
        return date_lut.getImplementation(time_zone);
    }

    /// Same as `instance(time_zone)`, but returns nullptr instead of throwing for a time zone that is not supported.
    static const DateLUTImpl * tryInstance(std::string_view time_zone);

    /// Return DateLUTImpl instance for a time zone whose name is read from, or written to, the metadata
    /// of a file, where a program other than ClickHouse reads or writes it too. Only a canonical name
    /// is accepted there, see `DateLUTImpl::isCanonicalTimeZoneName`. The abbreviations and offsets that
    /// `instance` takes as aliases are a convention of ClickHouse, and another program can mean another
    /// time zone by the same text: for Java, which writes most ORC files, `PST` is the zone of Los
    /// Angeles with its daylight saving time, and `AST` is the zone of Alaska.
    static const DateLUTImpl & instanceByCanonicalName(std::string_view time_zone);

    /// Return singleton DateLUTImpl for the server time zone.
    /// It may be set using 'timezone' server setting.
    static ALWAYS_INLINE const DateLUTImpl & serverTimezoneInstance()
    {
        const auto & date_lut = getInstance();
        return *date_lut.default_impl.load(std::memory_order_acquire);
    }

    static void setDefaultTimezone(std::string_view time_zone)
    {
        auto & date_lut = getInstance();
        const auto & impl = date_lut.getImplementation(time_zone);
        date_lut.default_impl.store(&impl, std::memory_order_release);
    }

protected:
    DateLUT();

private:
    static DateLUT & getInstance();

    const DateLUTImpl & getImplementation(std::string_view time_zone) const;
    const DateLUTImpl * tryGetImplementation(std::string_view time_zone) const;

    using DateLUTImplPtr = std::unique_ptr<DateLUTImpl>;

    /// Time zone name -> implementation.
    mutable std::unordered_map<std::string, DateLUTImplPtr> impls;
    mutable std::mutex mutex;

    std::atomic<const DateLUTImpl *> default_impl;
    const DateLUTImpl * utc_impl;
};

inline UInt64 timeInMilliseconds(std::chrono::time_point<std::chrono::system_clock> timepoint)
{
    return std::chrono::duration_cast<std::chrono::milliseconds>(timepoint.time_since_epoch()).count();
}

inline UInt64 timeInMicroseconds(std::chrono::time_point<std::chrono::system_clock> timepoint)
{
    return std::chrono::duration_cast<std::chrono::microseconds>(timepoint.time_since_epoch()).count();
}

inline UInt64 timeInSeconds(std::chrono::time_point<std::chrono::system_clock> timepoint)
{
    return std::chrono::duration_cast<std::chrono::seconds>(timepoint.time_since_epoch()).count();
}

inline UInt64 timeInNanoseconds(std::chrono::time_point<std::chrono::system_clock> timepoint)
{
    return std::chrono::duration_cast<std::chrono::nanoseconds>(timepoint.time_since_epoch()).count();
}

/// A few helper functions to avoid having to include DateLUTImpl.h in some heavy headers

ExtendedDayNum makeDayNum(const DateLUTImpl & date_lut, Int16 year, UInt8 month, UInt8 day_of_month, Int32 default_error_day_num = 0);
std::optional<ExtendedDayNum> tryToMakeDayNum(const DateLUTImpl & date_lut, Int16 year, UInt8 month, UInt8 day_of_month);

Int64 makeDate(const DateLUTImpl & date_lut, Int16 year, UInt8 month, UInt8 day_of_month);
Int64 makeDateTime(const DateLUTImpl & date_lut, Int16 year, UInt8 month, UInt8 day_of_month, UInt8 hour, UInt8 minute, UInt8 second);
std::optional<Int64> tryToMakeDateTime(const DateLUTImpl & date_lut, Int16 year, UInt8 month, UInt8 day_of_month, UInt8 hour, UInt8 minute, UInt8 second);
Int64 makeTime(const DateLUTImpl & date_lut, Int64 hour, UInt8 minute, UInt8 second);

const std::string & getDateLUTTimeZone(const DateLUTImpl & date_lut);
UInt32 getDayNumOffsetEpoch();
