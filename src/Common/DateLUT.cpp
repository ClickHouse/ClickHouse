#include <Common/DateLUT.h>
#include <Common/ScopedDateLUTOverride.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/SessionTimezoneBlockerInThread.h>
#include <base/clickhouseGetEnv.h>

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

#if defined(OS_WINDOWS)
namespace cctz
{
/// Defined in `contrib/cctz/src/time_zone_name_win.cc`, which is built on Windows only; its header
/// is not among the public ones of the library. Returns the IANA name of the zone the host is
/// configured for, or an empty string if it cannot tell.
std::string GetWindowsLocalTimeZone();
}

#include <Poco/UnWindows.h>
#include <string_view>
#endif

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

namespace
{

#if defined(OS_WINDOWS)
/// The IANA name of the zone the host is configured for, by the name Windows gives it.
///
/// `cctz::GetWindowsLocalTimeZone` asks the system `icu.dll`, which Windows has only since 10 1903,
/// so on older systems (our baseline is 10 1607) it returns nothing. Then the Windows name of the
/// zone is mapped through the table of CLDR (`windowsZones`, the `001` territory: the zone that
/// represents the Windows zone as a whole), the same one ICU uses for it.
std::string windowsHostTimeZone()
{
    std::string from_icu = cctz::GetWindowsLocalTimeZone();
    if (!from_icu.empty())
        return from_icu;

    DYNAMIC_TIME_ZONE_INFORMATION info{};
    if (GetDynamicTimeZoneInformation(&info) == TIME_ZONE_ID_INVALID)
        return {};

    /// The key names are ASCII.
    std::string key_name;
    for (const wchar_t * c = info.TimeZoneKeyName; *c; ++c)
    {
        if (*c > 0x7F)
            return {};
        key_name += static_cast<char>(*c);
    }

    /// Generated from `contrib/icu/icu4c/source/data/misc/windowsZones.txt`.
    static constexpr std::pair<std::string_view, std::string_view> windows_to_iana[] =
    {
        {"AUS Central Standard Time", "Australia/Darwin"},
        {"AUS Eastern Standard Time", "Australia/Sydney"},
        {"Afghanistan Standard Time", "Asia/Kabul"},
        {"Alaskan Standard Time", "America/Anchorage"},
        {"Aleutian Standard Time", "America/Adak"},
        {"Altai Standard Time", "Asia/Barnaul"},
        {"Arab Standard Time", "Asia/Riyadh"},
        {"Arabian Standard Time", "Asia/Dubai"},
        {"Arabic Standard Time", "Asia/Baghdad"},
        {"Argentina Standard Time", "America/Buenos_Aires"},
        {"Astrakhan Standard Time", "Europe/Astrakhan"},
        {"Atlantic Standard Time", "America/Halifax"},
        {"Aus Central W. Standard Time", "Australia/Eucla"},
        {"Azerbaijan Standard Time", "Asia/Baku"},
        {"Azores Standard Time", "Atlantic/Azores"},
        {"Bahia Standard Time", "America/Bahia"},
        {"Bangladesh Standard Time", "Asia/Dhaka"},
        {"Belarus Standard Time", "Europe/Minsk"},
        {"Bougainville Standard Time", "Pacific/Bougainville"},
        {"Canada Central Standard Time", "America/Regina"},
        {"Cape Verde Standard Time", "Atlantic/Cape_Verde"},
        {"Caucasus Standard Time", "Asia/Yerevan"},
        {"Cen. Australia Standard Time", "Australia/Adelaide"},
        {"Central America Standard Time", "America/Guatemala"},
        {"Central Asia Standard Time", "Asia/Bishkek"},
        {"Central Brazilian Standard Time", "America/Cuiaba"},
        {"Central Europe Standard Time", "Europe/Budapest"},
        {"Central European Standard Time", "Europe/Warsaw"},
        {"Central Pacific Standard Time", "Pacific/Guadalcanal"},
        {"Central Standard Time (Mexico)", "America/Mexico_City"},
        {"Central Standard Time", "America/Chicago"},
        {"Chatham Islands Standard Time", "Pacific/Chatham"},
        {"China Standard Time", "Asia/Shanghai"},
        {"Cuba Standard Time", "America/Havana"},
        {"Dateline Standard Time", "Etc/GMT+12"},
        {"E. Africa Standard Time", "Africa/Nairobi"},
        {"E. Australia Standard Time", "Australia/Brisbane"},
        {"E. Europe Standard Time", "Europe/Chisinau"},
        {"E. South America Standard Time", "America/Sao_Paulo"},
        {"Easter Island Standard Time", "Pacific/Easter"},
        {"Eastern Standard Time (Mexico)", "America/Cancun"},
        {"Eastern Standard Time", "America/New_York"},
        {"Egypt Standard Time", "Africa/Cairo"},
        {"Ekaterinburg Standard Time", "Asia/Yekaterinburg"},
        {"FLE Standard Time", "Europe/Kiev"},
        {"Fiji Standard Time", "Pacific/Fiji"},
        {"GMT Standard Time", "Europe/London"},
        {"GTB Standard Time", "Europe/Bucharest"},
        {"Georgian Standard Time", "Asia/Tbilisi"},
        {"Greenland Standard Time", "America/Godthab"},
        {"Greenwich Standard Time", "Atlantic/Reykjavik"},
        {"Haiti Standard Time", "America/Port-au-Prince"},
        {"Hawaiian Standard Time", "Pacific/Honolulu"},
        {"India Standard Time", "Asia/Calcutta"},
        {"Iran Standard Time", "Asia/Tehran"},
        {"Israel Standard Time", "Asia/Jerusalem"},
        {"Jordan Standard Time", "Asia/Amman"},
        {"Kaliningrad Standard Time", "Europe/Kaliningrad"},
        {"Korea Standard Time", "Asia/Seoul"},
        {"Libya Standard Time", "Africa/Tripoli"},
        {"Line Islands Standard Time", "Pacific/Kiritimati"},
        {"Lord Howe Standard Time", "Australia/Lord_Howe"},
        {"Magadan Standard Time", "Asia/Magadan"},
        {"Magallanes Standard Time", "America/Punta_Arenas"},
        {"Marquesas Standard Time", "Pacific/Marquesas"},
        {"Mauritius Standard Time", "Indian/Mauritius"},
        {"Middle East Standard Time", "Asia/Beirut"},
        {"Montevideo Standard Time", "America/Montevideo"},
        {"Morocco Standard Time", "Africa/Casablanca"},
        {"Mountain Standard Time (Mexico)", "America/Mazatlan"},
        {"Mountain Standard Time", "America/Denver"},
        {"Myanmar Standard Time", "Asia/Rangoon"},
        {"N. Central Asia Standard Time", "Asia/Novosibirsk"},
        {"Namibia Standard Time", "Africa/Windhoek"},
        {"Nepal Standard Time", "Asia/Katmandu"},
        {"New Zealand Standard Time", "Pacific/Auckland"},
        {"Newfoundland Standard Time", "America/St_Johns"},
        {"Norfolk Standard Time", "Pacific/Norfolk"},
        {"North Asia East Standard Time", "Asia/Irkutsk"},
        {"North Asia Standard Time", "Asia/Krasnoyarsk"},
        {"North Korea Standard Time", "Asia/Pyongyang"},
        {"Omsk Standard Time", "Asia/Omsk"},
        {"Pacific SA Standard Time", "America/Santiago"},
        {"Pacific Standard Time (Mexico)", "America/Tijuana"},
        {"Pacific Standard Time", "America/Los_Angeles"},
        {"Pakistan Standard Time", "Asia/Karachi"},
        {"Paraguay Standard Time", "America/Asuncion"},
        {"Qyzylorda Standard Time", "Asia/Qyzylorda"},
        {"Romance Standard Time", "Europe/Paris"},
        {"Russia Time Zone 10", "Asia/Srednekolymsk"},
        {"Russia Time Zone 11", "Asia/Kamchatka"},
        {"Russia Time Zone 3", "Europe/Samara"},
        {"Russian Standard Time", "Europe/Moscow"},
        {"SA Eastern Standard Time", "America/Cayenne"},
        {"SA Pacific Standard Time", "America/Bogota"},
        {"SA Western Standard Time", "America/La_Paz"},
        {"SE Asia Standard Time", "Asia/Bangkok"},
        {"Saint Pierre Standard Time", "America/Miquelon"},
        {"Sakhalin Standard Time", "Asia/Sakhalin"},
        {"Samoa Standard Time", "Pacific/Apia"},
        {"Sao Tome Standard Time", "Africa/Sao_Tome"},
        {"Saratov Standard Time", "Europe/Saratov"},
        {"Singapore Standard Time", "Asia/Singapore"},
        {"South Africa Standard Time", "Africa/Johannesburg"},
        {"South Sudan Standard Time", "Africa/Juba"},
        {"Sri Lanka Standard Time", "Asia/Colombo"},
        {"Sudan Standard Time", "Africa/Khartoum"},
        {"Syria Standard Time", "Asia/Damascus"},
        {"Taipei Standard Time", "Asia/Taipei"},
        {"Tasmania Standard Time", "Australia/Hobart"},
        {"Tocantins Standard Time", "America/Araguaina"},
        {"Tokyo Standard Time", "Asia/Tokyo"},
        {"Tomsk Standard Time", "Asia/Tomsk"},
        {"Tonga Standard Time", "Pacific/Tongatapu"},
        {"Transbaikal Standard Time", "Asia/Chita"},
        {"Turkey Standard Time", "Europe/Istanbul"},
        {"Turks And Caicos Standard Time", "America/Grand_Turk"},
        {"US Eastern Standard Time", "America/Indianapolis"},
        {"US Mountain Standard Time", "America/Phoenix"},
        {"UTC", "Etc/UTC"},
        {"UTC+12", "Etc/GMT-12"},
        {"UTC+13", "Etc/GMT-13"},
        {"UTC-02", "Etc/GMT+2"},
        {"UTC-08", "Etc/GMT+8"},
        {"UTC-09", "Etc/GMT+9"},
        {"UTC-11", "Etc/GMT+11"},
        {"Ulaanbaatar Standard Time", "Asia/Ulaanbaatar"},
        {"Venezuela Standard Time", "America/Caracas"},
        {"Vladivostok Standard Time", "Asia/Vladivostok"},
        {"Volgograd Standard Time", "Europe/Volgograd"},
        {"W. Australia Standard Time", "Australia/Perth"},
        {"W. Central Africa Standard Time", "Africa/Lagos"},
        {"W. Europe Standard Time", "Europe/Berlin"},
        {"W. Mongolia Standard Time", "Asia/Hovd"},
        {"West Asia Standard Time", "Asia/Tashkent"},
        {"West Bank Standard Time", "Asia/Hebron"},
        {"West Pacific Standard Time", "Pacific/Port_Moresby"},
        {"Yakutsk Standard Time", "Asia/Yakutsk"},
        {"Yukon Standard Time", "America/Whitehorse"},
    };

    for (const auto & [windows_name, iana_name] : windows_to_iana)
        if (windows_name == key_name)
            return std::string(iana_name);
    return {};
}
#endif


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
        /// Only a name of the time zone database, and not one of the aliases that
        /// `DateLUTImpl::normalizeTimeZoneName` accepts: in the `TZ` variable a text like `UTC+3`
        /// is a POSIX specification, which counts the offset in the opposite direction.
        if (DateLUTImpl::isCanonicalTimeZoneName(candidate))
            return candidate;
    }

    /// `generic_string`: a zone name is separated by `/`, while the native separator of Windows is `\`.
    return canonicalTimeZoneName(relative_path.lexically_normal().generic_string());
}


std::string determineDefaultTimeZone()
{
    namespace fs = std::filesystem;

    const char * tzdir_env_var = clickhouseGetEnv("TZDIR");
    fs::path tz_database_path = tzdir_env_var ? tzdir_env_var : "/usr/share/zoneinfo/";

    fs::path tz_file_path;
    std::string error_prefix;
    const char * tz_env_var = clickhouseGetEnv("TZ");

    /// In recent tzdata packages some files now are symlinks and canonical path resolution
    /// may give wrong timezone names - store the name as it is, if possible.
    std::string tz_name;

    if (tz_env_var)
    {
        error_prefix = std::string("Could not determine time zone from TZ variable value: '") + tz_env_var + "': ";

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
#if defined(OS_WINDOWS)
        /// There is no `/etc/localtime`: the host zone is a setting of the system, which is mapped
        /// to its IANA name. Unknown to the time zone database (or not determinable) means UTC,
        /// the same as a Linux host without `/etc/localtime`.
        const std::string windows_zone = windowsHostTimeZone();
        if (!windows_zone.empty() && DateLUTImpl::isCanonicalTimeZoneName(windows_zone))
            return windows_zone;
        return "UTC";
#else
        error_prefix = "Could not determine local time zone: ";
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
#endif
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

        /// Try the same with full symlinks resolution
        {
            if (!tz_file_path.is_absolute())
                tz_file_path = tz_database_path / tz_file_path;

            tz_file_path = fs::weakly_canonical(tz_file_path);

            fs::path relative_path = tz_file_path.lexically_relative(tz_database_path);
            if (!relative_path.empty() && *relative_path.begin() != ".." && *relative_path.begin() != ".")
                return preferredTimeZoneName(tz_name, relative_path);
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
                return path.lexically_relative(tz_database_path).generic_string();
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

namespace
{
thread_local const DateLUTImpl * thread_override_date_lut = nullptr;
}

namespace DB
{
ScopedDateLUTOverride::ScopedDateLUTOverride(std::string_view time_zone)
    : prev_override(thread_override_date_lut)
{
    if (!time_zone.empty())
        thread_override_date_lut = &DateLUT::instance(time_zone);
}

ScopedDateLUTOverride::~ScopedDateLUTOverride()
{
    thread_override_date_lut = prev_override;
}
}

const DateLUTImpl & DateLUT::instance()
{
    if (thread_override_date_lut)
        return *thread_override_date_lut;

    std::optional<std::string> timezone_from_context;
    if (DB::CurrentThread::isInitialized() && !SessionTimezoneBlockerInThread::isBlocked())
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
        /// Background merges take their settings from the background profile.
        if (global_context && SessionTimezoneBlockerInThread::isBlocked() && global_context->hasBackgroundContext())
            timezone_from_context.emplace(global_context->getBackgroundContext()->getSettingsRef()[DB::Setting::session_timezone]);
        else if (global_context)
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
    if (!DateLUTImpl::isCanonicalTimeZoneName(default_time_zone))
        throw Poco::Exception(
            "The local time zone is '" + default_time_zone
            + "', which ClickHouse does not know. Set the TZ environment variable, or the `timezone` "
              "server setting, to a name from `system.time_zones`, or to a fixed offset spelled "
              "`Fixed/UTC±HH:MM:SS`. The `timezone` server setting also takes an offset from UTC like "
              "`+03:00` and an abbreviation like `PST`.");

    default_impl.store(&getImplementation(default_time_zone), std::memory_order_release);
    utc_impl = &getImplementation("UTC");
}


const DateLUTImpl * DateLUT::tryInstance(std::string_view time_zone)
{
    if (time_zone.empty() || time_zone == "UTC")
        return &instance(time_zone);
    return getInstance().tryGetImplementation(time_zone);
}


const DateLUTImpl & DateLUT::getImplementation(std::string_view time_zone) const
{
    if (const auto * impl = tryGetImplementation(time_zone))
        return *impl;

    throw DB::Exception(
        DB::ErrorCodes::BAD_ARGUMENTS,
        "Time zone {} is not supported. Use a name from `system.time_zones`, an offset from UTC "
        "like `+03:00` or `UTC-5`, which has to be a whole number of quarters of an hour, no "
        "further from UTC than 14 hours, or one of the supported abbreviations like `PST`",
        time_zone);
}


const DateLUTImpl * DateLUT::tryGetImplementation(std::string_view time_zone) const
{
    std::string name(time_zone);
    {
        std::lock_guard lock(mutex);
        if (auto it = impls.find(name); it != impls.end())
            return it->second.get();
    }

    /// The name is either one that is not loaded yet, or an alias - an abbreviation or an offset.
    /// The cache is keyed by canonical names only, so all the aliases of a zone share its table, and
    /// an alias cannot add an entry that its canonical name would not add.
    std::string canonical_name = DateLUTImpl::normalizeTimeZoneName(time_zone);
    if (canonical_name.empty())
        return nullptr;

    if (canonical_name != name)
    {
        std::lock_guard lock(mutex);
        if (auto it = impls.find(canonical_name); it != impls.end())
            return it->second.get();
    }

    /// Lives as long as the process, not the query that first named this time zone.
    ServerOwnedMemoryScope not_charged_to_the_query;
    /// Built without `mutex`, so that lookups of other time zones do not wait for it.
    DateLUTImplPtr impl(new DateLUTImpl(canonical_name));

    std::lock_guard lock(mutex);
    /// If another thread has built the same time zone meanwhile, its table is kept and `impl` is freed.
    return impls.try_emplace(std::move(canonical_name), std::move(impl)).first->second.get();
}

const DateLUTImpl & DateLUT::instanceByCanonicalName(std::string_view time_zone)
{
    if (!time_zone.empty() && !DateLUTImpl::isCanonicalTimeZoneName(time_zone))
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS,
            "Time zone {} is not supported. Use a name from `system.time_zones`, or a fixed UTC offset "
            "spelled `Fixed/UTC±HH:MM:SS`, which has to be a whole number of quarters of an hour, no "
            "further from UTC than 14 hours",
            time_zone);

    return instance(time_zone);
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

Int64 makeTime(const DateLUTImpl & date_lut, Int64 hour, UInt8 minute, UInt8 second)
{
    static_assert(std::same_as<Int64, DateLUTImpl::Time>);
    return date_lut.makeTime(hour, minute, second);
}

const std::string & getDateLUTTimeZone(const DateLUTImpl & date_lut)
{
    return date_lut.getTimeZone();
}

UInt32 getDayNumOffsetEpoch()
{
    return DateLUTImpl::getDayNumOffsetEpoch();
}
