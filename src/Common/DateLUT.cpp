#include <Common/DateLUT.h>
#include <Common/ServerOwnedMemory.h>

#include <Interpreters/Context.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Common/DateLUTImpl.h>
#include <Common/Exception.h>
#include <Common/filesystemHelpers.h>
#include <Common/SipHash.h>
#include <Core/Settings.h>
#include <IO/ReadBufferFromFile.h>

#include <Poco/Exception.h>

#include <filesystem>

namespace DB
{
namespace Setting
{
    extern const SettingsTimezone session_timezone;
}
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}
}

/// Embedded timezones.
std::string_view getTimeZone(const char * name);  /// NOLINT(misc-use-internal-linkage)

namespace
{

/// A fingerprint of the contents of a file, to find the file with the same contents in the time zone database.
UInt128 calcFileHash(const std::string & path)
{
    DB::ReadBufferFromFile in(path);
    SipHash hash;
    while (!in.eof())
    {
        hash.update(in.position(), in.available());
        in.position() = in.buffer().end();
    }
    return hash.get128();
}


/// Some time zone databases keep alternate copies of the zones next to the canonical ones:
/// `posix/` holds copies of the top-level files, and `right/` holds the same zones counting
/// leap seconds. Neither directory name is part of a zone name - the zone is what follows it,
/// and ClickHouse does not model leap seconds, so `right/Europe/Berlin` is `Europe/Berlin` here.
/// The content-scan below already skips both directories; the relative-path fast paths above it
/// see the host-selected name verbatim, so they have to strip the prefix themselves.
std::string canonicalTimeZoneName(std::string name)
{
    for (std::string_view prefix : {"posix/", "right/"})
        if (name.starts_with(prefix))
            return name.substr(prefix.size());
    return name;
}


/// The host selects its time zone by a path, and the same zone has many path spellings that the
/// filesystem accepts but a zone name does not: `Europe/./Amsterdam`, `Europe//Amsterdam`, and any
/// repetition of `./` and `/`. The raw spelling is preferred only because resolving symlinks can
/// rename a zone (`UTC` -> `UCT`), so keep it when the time zone database knows it, and otherwise
/// use the name that resolving the path produced.
std::string preferredTimeZoneName(const std::string & tz_name, const std::filesystem::path & relative_path)
{
    if (!tz_name.empty())
    {
        std::string candidate = canonicalTimeZoneName(tz_name);
        if (DateLUTImpl::isSupportedTimeZoneName(candidate))
            return candidate;
    }

    return canonicalTimeZoneName(relative_path.lexically_normal().string());
}


std::string determineDefaultTimeZone()
{
    namespace fs = std::filesystem;

    const char * tzdir_env_var = std::getenv("TZDIR"); // NOLINT(concurrency-mt-unsafe) // ok, because it does not run concurrently with other getenv calls
    fs::path tz_database_path = tzdir_env_var ? tzdir_env_var : "/usr/share/zoneinfo/";

    fs::path tz_file_path;
    std::string error_prefix;
    const char * tz_env_var = std::getenv("TZ"); // NOLINT(concurrency-mt-unsafe) // ok, because it does not run concurrently with other getenv calls

    /// In recent tzdata packages some files now are symlinks and canonical path resolution
    /// may give wrong timezone names - store the name as it is, if possible.
    std::string tz_name;

    if (tz_env_var)
    {
        error_prefix = std::string("Could not determine time zone from TZ variable value: '") + tz_env_var + "'"
            " and tz database path: '" + tz_database_path.string() + "': ";

        if (*tz_env_var == ':')
            ++tz_env_var;

        /// An empty TZ value (including a bare ":") means UTC, the same as in glibc.
        /// Without this, the empty path resolves to the time zone database directory itself,
        /// and reading it as a file fails with "Is a directory". See #68920.
        if (*tz_env_var == '\0')
            return "UTC";

        tz_file_path = tz_env_var;

        /// If TZ points to a file path (e.g. TZ=:/etc/localtime per POSIX),
        /// don't use the path as the timezone name — let it be resolved from
        /// the file's location relative to the timezone database. See #86495.
        if (tz_env_var[0] != '/')
            tz_name = tz_env_var;
    }
    else
    {
        error_prefix = "Could not determine local time zone and tz database path: '" + tz_database_path.string() + "' : ";
        tz_file_path = "/etc/localtime";

        /// No TZ variable and no tzdata installed (e.g. Docker)
        if (!fs::exists(tz_file_path))
            return "UTC";

        /// Read symlink but not transitive.
        /// Example:
        ///  /etc/localtime -> /usr/share/zoneinfo//UTC
        ///  /usr/share/zoneinfo//UTC -> UCT
        /// But the preferred time zone name is pointed by the first link (UTC), and the second link is just an internal detail.
        if (FS::isSymlink(tz_file_path))
        {
            tz_file_path = FS::readSymlink(tz_file_path);
            /// If it's relative - make it absolute.
            if (tz_file_path.is_relative())
                tz_file_path = (fs::path("/etc/") / tz_file_path).lexically_normal();
        }
    }

    try
    {
        tz_database_path = fs::weakly_canonical(tz_database_path);

        /// The tzdata file exists. If it is inside the tz_database_dir,
        /// then the relative path is the time zone id.
        {
            fs::path relative_path = tz_file_path.lexically_relative(tz_database_path);

            if (!relative_path.empty() && *relative_path.begin() != ".." && *relative_path.begin() != ".")
                return preferredTimeZoneName(tz_name, relative_path);
        }

        const bool tz_file_path_was_absolute = tz_file_path.is_absolute();
        /// Try the same with full symlinks resolution
        {
            if (!tz_file_path.is_absolute())
                tz_file_path = tz_database_path / tz_file_path;

            tz_file_path = fs::weakly_canonical(tz_file_path);

            fs::path relative_path = tz_file_path.lexically_relative(tz_database_path);
            if (!relative_path.empty() && *relative_path.begin() != ".." && *relative_path.begin() != ".")
                return preferredTimeZoneName(tz_name, relative_path);
        }

        /// Try to find the timezone by name in the embedded tz database.
        /// Try only if tz_file_path was an absolute path set by TZ or TZ was not set.
        /// tz_file_path is fully symlink resolved by this step.
        if (tz_file_path_was_absolute)
        {
            fs::path suffix_path = tz_file_path.relative_path();
            bool parent_dir_is_right = false;
            while (!suffix_path.empty() && suffix_path != ".")
            {
                if (auto tz = getTimeZone(suffix_path.c_str()); !tz.empty())
                {
                    /// Consider the .../right/<tz_id> file as a file with leap seconds, which are not supported.
                    /// This check is stricter than necessary, e.g. it'll reject the `/home/right/UTC` path, even
                    /// if UTC tzdata hold no info about the leap seconds. Though it's arguably better than
                    /// silently using the tzdata without leap seconds, while user explicitly requested the file with
                    /// leap seconds.
                    if (parent_dir_is_right)
                    {
                        throw Poco::Exception("tzdata files with leap seconds are not supported");
                    }
                    /// We do this check only if the initial tz_file_path was absolute, so tz_name
                    /// should not be populated.
                    return suffix_path.string();
                }

                parent_dir_is_right = *suffix_path.begin() == "right";

                suffix_path = suffix_path.lexically_relative(*suffix_path.begin());
            }
        }

        /// The file is not inside the tz_database_dir, so we hope that it was copied (not symlinked)
        /// and try to find the file with exact same contents in the database.

        size_t tzfile_size = fs::file_size(tz_file_path);
        const UInt128 tzfile_hash = calcFileHash(tz_file_path.string());

        fs::recursive_directory_iterator begin(tz_database_path);
        fs::recursive_directory_iterator end;
        for (auto candidate_it = begin; candidate_it != end; ++candidate_it)
        {
            const auto & path = candidate_it->path();
            if (path.filename() == "posix" || path.filename() == "right")
            {
                /// Some timezone databases contain copies of toplevel tzdata files in the posix/ directory
                /// and tzdata files with leap seconds in the right/ directory. Skip them.
                candidate_it.disable_recursion_pending();
                continue;
            }

            if (!fs::is_regular_file(*candidate_it) || path.filename() == "localtime")
                continue;

            if (fs::file_size(path) == tzfile_size && calcFileHash(path.string()) == tzfile_hash)
                return path.lexically_relative(tz_database_path).string();
        }
    }
    catch (const Poco::Exception & ex)
    {
        throw Poco::Exception(error_prefix + ex.message(), ex);
    }
    catch (const std::exception & ex)
    {
        throw Poco::Exception(error_prefix + ex.what());
    }

    throw Poco::Exception(error_prefix + "custom time zone file used.");
}

}

const DateLUTImpl & DateLUT::instance()
{
    std::optional<std::string> timezone_from_context;
    if (DB::CurrentThread::isInitialized())
    {
        const DB::ContextPtr query_context = DB::CurrentThread::get().tryGetQueryContext();
        if (query_context)
            timezone_from_context.emplace(query_context->getSettingsRef()[DB::Setting::session_timezone]);
    }

    if (!timezone_from_context.has_value())
    {
        /// On the server side, timezone is passed in query_context,
        /// but on CH-client side we have no query context,
        /// and each time we modify client's global context
        const DB::ContextPtr global_context = DB::Context::getGlobalContextInstance();
        if (global_context)
            timezone_from_context.emplace(global_context->getSettingsRef()[DB::Setting::session_timezone]);
    }

    if (timezone_from_context.has_value() && !timezone_from_context->empty())
        return instance(*timezone_from_context);

    return serverTimezoneInstance();
}

DateLUT::DateLUT()
{
    /// Initialize the pointer to the default DateLUTImpl.
    std::string default_time_zone = determineDefaultTimeZone();

    /// The name comes from the host's time zone database, while the zones ClickHouse can load come
    /// from the database linked into the binary. Report the mismatch here, where the name and where
    /// it came from are both known, instead of letting `DateLUTImpl` report an unsupported name with
    /// no hint that the host, and not the query, chose it.
    if (!DateLUTImpl::isSupportedTimeZoneName(default_time_zone))
        throw Poco::Exception(
            "The local time zone is '" + default_time_zone
            + "', which ClickHouse does not know. Set the TZ environment variable, or the `timezone` "
              "server setting, to a name from `system.time_zones`, or to a fixed offset spelled "
              "`Fixed/UTC±HH:MM:SS`.");

    default_impl.store(&getImplementation(default_time_zone), std::memory_order_release);
    utc_impl = &getImplementation("UTC");
}


const DateLUTImpl & DateLUT::getImplementation(std::string_view time_zone) const
{
    std::string name(time_zone);
    {
        std::lock_guard lock(mutex);
        if (auto it = impls.find(name); it != impls.end())
            return *it->second;
    }

    if (!DateLUTImpl::isSupportedTimeZoneName(time_zone))
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS,
            "Time zone {} is not supported. Use a name from `system.time_zones`, or a fixed UTC offset "
            "spelled `Fixed/UTC±HH:MM:SS`, which has to be a whole number of quarters of an hour, no "
            "further from UTC than 14 hours",
            time_zone);

    /// Lives as long as the process, not the query that first named this time zone.
    ServerOwnedMemoryScope not_charged_to_the_query;
    /// Built without `mutex`, so that lookups of other time zones do not wait for it.
    DateLUTImplPtr impl(new DateLUTImpl(time_zone));

    std::lock_guard lock(mutex);
    /// If another thread has built the same time zone meanwhile, its table is kept and `impl` is freed.
    return *impls.try_emplace(std::move(name), std::move(impl)).first->second;
}

DateLUT & DateLUT::getInstance()
{
    /// Intentionally leaked: must outlive the asynchronous logger threads that may still
    /// be formatting `LocalDateTime` values when other static destructors run.
    static DateLUT * ret = new DateLUT;
    return *ret;
}

ExtendedDayNum makeDayNum(const DateLUTImpl & date_lut, Int16 year, UInt8 month, UInt8 day_of_month, Int32 default_error_day_num)
{
    return date_lut.makeDayNum(year, month, day_of_month, default_error_day_num);
}

std::optional<ExtendedDayNum> tryToMakeDayNum(const DateLUTImpl & date_lut, Int16 year, UInt8 month, UInt8 day_of_month)
{
    return date_lut.tryToMakeDayNum(year, month, day_of_month);
}

Int64 makeDate(const DateLUTImpl & date_lut, Int16 year, UInt8 month, UInt8 day_of_month)
{
    static_assert(std::same_as<Int64, DateLUTImpl::Time>);
    return date_lut.makeDate(year, month, day_of_month);
}

Int64 makeDateTime(const DateLUTImpl & date_lut, Int16 year, UInt8 month, UInt8 day_of_month, UInt8 hour, UInt8 minute, UInt8 second)
{
    static_assert(std::same_as<Int64, DateLUTImpl::Time>);
    return date_lut.makeDateTime(year, month, day_of_month, hour, minute, second);
}

std::optional<Int64> tryToMakeDateTime(const DateLUTImpl & date_lut, Int16 year, UInt8 month, UInt8 day_of_month, UInt8 hour, UInt8 minute, UInt8 second)
{
    static_assert(std::same_as<Int64, DateLUTImpl::Time>);
    return date_lut.tryToMakeDateTime(year, month, day_of_month, hour, minute, second);
}

const std::string & getDateLUTTimeZone(const DateLUTImpl & date_lut)
{
    return date_lut.getTimeZone();
}

UInt32 getDayNumOffsetEpoch()
{
    return DateLUTImpl::getDayNumOffsetEpoch();
}
