#include <unistd.h>
#include <base/time.h>
#include <base/pathToString.h>
#include <base/unit.h>
#include <Loggers/Loggers.h>

#include <Common/IO.h>
#include <Core/Types.h>
#include <Loggers/OwnFormattingChannel.h>
#include <Loggers/OwnJSONPatternFormatter.h>
#include <Loggers/OwnPatternFormatter.h>
#include <Loggers/OwnSplitChannel.h>

#include <algorithm>
#include <sstream>

#include <Poco/ConsoleChannel.h>
#include <Poco/Logger.h>
#include <Poco/Net/RemoteSyslogChannel.h>
#include <Poco/RegularExpression.h>
#include <Poco/SyslogChannel.h>
#include <Poco/Util/AbstractConfiguration.h>

#include <Interpreters/TextLog.h>
#include <Interpreters/SystemLogSettingsFromConfig.h>

#include <filesystem>

namespace fs = std::filesystem;

namespace ProfileEvents
{
extern const Event AsyncLoggingConsoleDroppedMessages;
extern const Event AsyncLoggingConsoleTotalMessages;

extern const Event AsyncLoggingFileLogDroppedMessages;
extern const Event AsyncLoggingFileLogTotalMessages;

extern const Event AsyncLoggingErrorFileLogDroppedMessages;
extern const Event AsyncLoggingErrorFileLogTotalMessages;

extern const Event AsyncLoggingSyslogDroppedMessages;
extern const Event AsyncLoggingSyslogTotalMessages;
}

namespace DB
{
class SensitiveDataMasker;

namespace ErrorCodes
{
extern const int NOT_IMPLEMENTED;
extern const int BAD_ARGUMENTS;
}
}


/// Both take and return `fs::path` rather than a string: the configured log path is converted
/// once by the caller with `pathFromString`, and it stays a path through templating, directory
/// creation and canonicalization, so no step re-enters `std::filesystem` through the narrow
/// constructor - which on Windows would decode the UTF-8 path through the active code page.
// TODO: move to libcommon
static void createDirectory(const fs::path & file)
{
    const auto path = file.parent_path();
    if (path.empty())
        return;
    fs::create_directories(path);
}

static fs::path renderFileNameTemplate(time_t now, const fs::path & file_path)
{
    fs::path path = file_path;
    std::tm buf{};
    localtime_r(&now, &buf); /// NOLINT(cert-err33-c)
    std::ostringstream ss; // STYLE_CHECK_ALLOW_STD_STRING_STREAM
    ss << std::put_time(&buf, pathToGenericString(path.filename()).c_str());
    return path.replace_filename(pathFromString(ss.str()));
}

/// RFC 5424 APP-NAME: 1-48 printable ASCII characters, no spaces.
static void validateSyslogProgramName(const std::string & program_name)
{
    if (program_name.empty()
        || program_name.size() > 48
        || std::any_of(program_name.begin(), program_name.end(), [](char c) { return c < '!' || c > '~'; }))
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS,
            "logger.syslog.programname must be 1 to 48 printable ASCII characters without spaces, got '{}'",
            program_name);
}

Poco::AutoPtr<OwnPatternFormatter> getFormatForChannel(Poco::Util::AbstractConfiguration & config, const std::string & channel, bool color)
{
    Poco::Util::AbstractConfiguration::Keys keys;
    config.keys("logger", keys);

    std::string config_prefix_for_channel;
    std::string config_prefix_global;
    for (const auto & key : keys)
    {
        if (key != "formatting" && !key.starts_with("formatting["))
            continue;

        if (config.getString(fmt::format("logger.{}.channel", key), "") == channel)
        {
            config_prefix_for_channel = "logger." + key;
            break;
        }
        if (config.getString(fmt::format("logger.{}.channel", key), "").empty())
        {
            config_prefix_global = "logger." + key;
            break;
        }
    }

    const auto & config_prefix = config_prefix_for_channel.empty() ? config_prefix_global : config_prefix_for_channel;
    if (config.getString(config_prefix + ".type", "") == "json")
        return new OwnJSONPatternFormatter(config, config_prefix);
    else
        return new OwnPatternFormatter(color);
}

namespace
{
/// Counts capturing groups in a PCRE pattern. A conservative count is fine: over-counting only
/// rejects a rare exotic pattern up front, whereas under-counting would let a pattern through that
/// later fails open at runtime. `(` opens a capturing group unless it is escaped, inside a
/// character class, or part of a non-capturing `(?...)` construct; `(?<name>` and `(?P<name>` are
/// named capturing groups and DO count.
size_t countCaptureGroups(const std::string & pattern)
{
    size_t count = 0;
    bool in_class = false;
    for (size_t i = 0; i < pattern.size(); ++i)
    {
        const char c = pattern[i];
        if (c == '\\')
        {
            ++i; /// skip the escaped character
            continue;
        }
        if (in_class)
        {
            if (c == ']')
                in_class = false;
            continue;
        }
        if (c == '[')
        {
            in_class = true;
            continue;
        }
        if (c == '(')
        {
            if (i + 1 < pattern.size() && pattern[i + 1] == '?')
            {
                /// `(?...)` is usually non-capturing, except named groups `(?<name>...)`, `(?'name'...)` and `(?P<name>...)`.
                if (i + 2 < pattern.size() && pattern[i + 2] == '<')
                {
                    /// `(?<=...` and `(?<!...` are lookbehind (non-capturing); otherwise it is a named group.
                    if (i + 3 < pattern.size() && (pattern[i + 3] == '=' || pattern[i + 3] == '!'))
                        continue;
                    ++count;
                }
                else if (i + 2 < pattern.size() && pattern[i + 2] == 'P')
                {
                    ++count;
                }
                else if (i + 2 < pattern.size() && pattern[i + 2] == '\'')
                {
                    /// `(?'name'...)` is a named capturing group. The `(?('name')...)` conditional shares
                    /// this prefix; counting it too is conservative and safe.
                    ++count;
                }
                continue;
            }
            ++count;
        }
    }
    return count;
}
}

std::shared_ptr<const DB::RegexpFilterRules> Loggers::buildFilterRules(const Poco::Util::AbstractConfiguration & config)
{
    const std::string global_pos = config.getString("logger.log_line_regexp", "");
    const std::string global_neg = config.getString("logger.log_line_regexp_exclude", "");

    auto compile = [](const std::string & pattern) -> std::shared_ptr<const Poco::RegularExpression>
    {
        if (pattern.empty())
            return nullptr;
        /// Poco's `RegularExpression::Match` has a fixed 63-int ovector, which fits at most 20
        /// capturing groups (`3 * (20 + 1) == 63`). A larger pattern would fail at match time and
        /// silently disable the filter, so reject it up front.
        if (countCaptureGroups(pattern) > 20)
            throw DB::Exception(
                DB::ErrorCodes::BAD_ARGUMENTS,
                "Regexp log filter pattern has more than 20 capturing groups: {}",
                pattern);
        return std::make_shared<const Poco::RegularExpression>(pattern, /*options=*/0, /*study=*/true);
    };

    auto rules = std::make_shared<DB::RegexpFilterRules>();
    rules->global_rule.positive = compile(global_pos);
    rules->global_rule.negative = compile(global_neg);

    bool has_any_rule = rules->global_rule.positive || rules->global_rule.negative;

    Poco::Util::AbstractConfiguration::Keys keys;
    config.keys("logger.log_line_regexps", keys);
    rules->by_logger.reserve(keys.size());
    for (const auto & key : keys)
    {
        if (key != "logger" && !key.starts_with("logger["))
            continue;

        const std::string name = config.getString("logger.log_line_regexps." + key + ".name");
        DB::RegexpFilterRule rule;
        rule.positive = compile(config.getString("logger.log_line_regexps." + key + ".log_line_regexp", global_pos));
        rule.negative = compile(config.getString("logger.log_line_regexps." + key + ".log_line_regexp_exclude", global_neg));

        has_any_rule = has_any_rule || rule.positive || rule.negative;

        auto [it, inserted] = rules->by_logger.try_emplace(name, std::move(rule));
        if (!inserted)
            it->second = std::move(rule);
    }

    return has_any_rule ? rules : nullptr;
}

/// NOLINTBEGIN(readability-static-accessed-through-instance)

void Loggers::buildLoggers(
    Poco::Util::AbstractConfiguration & config,
    Poco::Logger & logger /*_root*/,
    const std::string & cmd_name,
    const DB::Strings & keep_loggers)
{
    /// Applies on config reload as well, regardless of the other logger settings changing.
    DB::setMaxLogMessageSize(config.getUInt64("logger.max_message_size", 1_MiB));

    auto current_logger = config.getString("logger", "");
    if (config_logger.has_value() && *config_logger == current_logger)
        return;

    config_logger = current_logger;

    bool is_daemon = config.getBool("application.runAsDaemon", false);

    /// Split logs to ordinary log, error log, syslog and console.
    /// Use extended interface of Channel for more comprehensive logging.
    if (config.getBool("logger.async", true))
    {
        auto async_queue_size = config.getUInt("logger.async_queue_max_size", 65536);
        split = new DB::OwnAsyncSplitChannel(static_cast<size_t>(async_queue_size));
    }
    else
        split = new DB::OwnSplitChannel();

    auto log_level_string = config.getString("logger.level", "trace");

    /// different channels (log, console, syslog) may have different loglevels configured
    /// The maximum (the most verbose) of those will be used as default for Poco loggers
    int max_log_level = 0;

    time_t now = std::time({});

    const auto log_path_prop = config.getString("logger.log", "");
    if (!log_path_prop.empty())
    {
        const auto log_path = renderFileNameTemplate(now, pathFromString(log_path_prop));
        createDirectory(log_path);

        std::string ext;
        if (config.getString("logger.stream_compress", "false") == "true")
            ext = ".lz4";

        /// A failure to write is ignored: the server must start when its stderr is closed or full, too.
        const auto message = fmt::format("Logging {} to {}{}\n", log_level_string, pathToGenericString(log_path), ext);
        writeRetry(STDERR_FILENO, message.data(), message.size());

        auto log_level = Poco::Logger::parseLevel(log_level_string);
        max_log_level = std::max(log_level, max_log_level);

        // Set up two channel chains.
        log_file = new Poco::FileChannel;
        log_file->setProperty(Poco::FileChannel::PROP_PATH, pathToGenericString(fs::weakly_canonical(log_path)));
        log_file->setProperty(Poco::FileChannel::PROP_ROTATION, config.getString("logger.rotation", config.getString("logger.size", "100M")));
        log_file->setProperty(Poco::FileChannel::PROP_ARCHIVE, "number");
        log_file->setProperty(Poco::FileChannel::PROP_COMPRESS, config.getString("logger.compress", "true"));
        log_file->setProperty(Poco::FileChannel::PROP_STREAMCOMPRESS, config.getString("logger.stream_compress", "false"));
        log_file->setProperty(Poco::FileChannel::PROP_PURGECOUNT, config.getString("logger.count", "1"));
        log_file->setProperty(Poco::FileChannel::PROP_FLUSH, config.getString("logger.flush", "true"));
        log_file->setProperty(Poco::FileChannel::PROP_ROTATEONOPEN, config.getString("logger.rotateOnOpen", "false"));
        log_file->open();

        Poco::AutoPtr<OwnPatternFormatter> pf = getFormatForChannel(config, "log");
        auto log = std::make_shared<DB::OwnFormattingChannel>(pf, log_file);
        split->addChannel(
            log, "FileLog", log_level, ProfileEvents::AsyncLoggingFileLogTotalMessages, ProfileEvents::AsyncLoggingFileLogDroppedMessages);
    }

    const auto errorlog_path_prop = config.getString("logger.errorlog", "");
    if (!errorlog_path_prop.empty())
    {
        const auto errorlog_path = renderFileNameTemplate(now, pathFromString(errorlog_path_prop));
        createDirectory(errorlog_path);

        // NOTE: we don't use notice & critical in the code, so in practice error log collects fatal & error & warning.
        // (!) Warnings are important, they require attention and should never be silenced / ignored.
        auto errorlog_level = Poco::Logger::parseLevel(config.getString("logger.errorlog_level", "notice"));
        max_log_level = std::max(errorlog_level, max_log_level);

        std::string ext;
        if (config.getString("logger.stream_compress", "false") == "true")
            ext = ".lz4";

        const auto message = fmt::format("Logging errors to {}{}\n", pathToGenericString(errorlog_path), ext);
        writeRetry(STDERR_FILENO, message.data(), message.size());

        error_log_file = new Poco::FileChannel;
        error_log_file->setProperty(Poco::FileChannel::PROP_PATH, pathToGenericString(fs::weakly_canonical(errorlog_path)));
        error_log_file->setProperty(Poco::FileChannel::PROP_ROTATION, config.getString("logger.rotation", config.getString("logger.size", "100M")));
        error_log_file->setProperty(Poco::FileChannel::PROP_ARCHIVE, "number");
        error_log_file->setProperty(Poco::FileChannel::PROP_COMPRESS, config.getString("logger.compress", "true"));
        error_log_file->setProperty(Poco::FileChannel::PROP_STREAMCOMPRESS, config.getString("logger.stream_compress", "false"));
        error_log_file->setProperty(Poco::FileChannel::PROP_PURGECOUNT, config.getString("logger.count", "1"));
        error_log_file->setProperty(Poco::FileChannel::PROP_FLUSH, config.getString("logger.flush", "true"));
        error_log_file->setProperty(Poco::FileChannel::PROP_ROTATEONOPEN, config.getString("logger.rotateOnOpen", "false"));

        Poco::AutoPtr<OwnPatternFormatter> pf = getFormatForChannel(config, "errorlog");
        auto errorlog = std::make_shared<DB::OwnFormattingChannel>(pf, error_log_file);
        errorlog->open();
        split->addChannel(
            errorlog,
            "ErrorFileLog",
            errorlog_level,
            ProfileEvents::AsyncLoggingErrorFileLogTotalMessages,
            ProfileEvents::AsyncLoggingErrorFileLogDroppedMessages);
    }

    if (config.getBool("logger.use_syslog", false))
    {
        auto syslog_level = Poco::Logger::parseLevel(config.getString("logger.syslog_level", log_level_string));
        max_log_level = std::max(syslog_level, max_log_level);

        std::string syslog_program_name = cmd_name;
        const bool has_program_name = config.has("logger.syslog.programname");
        if (has_program_name)
        {
            syslog_program_name = config.getString("logger.syslog.programname");
            validateSyslogProgramName(syslog_program_name);
        }

        if (config.has("logger.syslog.address"))
        {
            syslog_channel = new Poco::Net::RemoteSyslogChannel();
            // syslog address
            syslog_channel->setProperty(Poco::Net::RemoteSyslogChannel::PROP_LOGHOST, config.getString("logger.syslog.address"));
            if (config.has("logger.syslog.hostname"))
            {
                syslog_channel->setProperty(Poco::Net::RemoteSyslogChannel::PROP_HOST, config.getString("logger.syslog.hostname"));
            }
            if (has_program_name)
                syslog_channel->setProperty(Poco::Net::RemoteSyslogChannel::PROP_NAME, syslog_program_name);
            syslog_channel->setProperty(Poco::Net::RemoteSyslogChannel::PROP_FORMAT, config.getString("logger.syslog.format", "syslog"));
            syslog_channel->setProperty(
                Poco::Net::RemoteSyslogChannel::PROP_FACILITY, config.getString("logger.syslog.facility", "LOG_USER"));
        }
        else
        {
#if defined(OS_WINDOWS)
            UNUSED(cmd_name);
            /// The local syslog. Windows has no such thing - its counterpart is the Event Log,
            /// reached through `ReportEvent` rather than through `openlog`, and Poco builds
            /// `SyslogChannel` only where there is a syslog to talk to. Remote syslog, above,
            /// works everywhere because it is just UDP.
            throw DB::Exception(
                DB::ErrorCodes::NOT_IMPLEMENTED,
                "Logging to the local syslog is not supported on Windows; set logger.syslog.address to use a remote one");
#else
            syslog_channel = new Poco::SyslogChannel();
            syslog_channel->setProperty(Poco::SyslogChannel::PROP_NAME, syslog_program_name);
            syslog_channel->setProperty(Poco::SyslogChannel::PROP_OPTIONS, config.getString("logger.syslog.options", "LOG_CONS|LOG_PID"));
            syslog_channel->setProperty(Poco::SyslogChannel::PROP_FACILITY, config.getString("logger.syslog.facility", "LOG_DAEMON"));
#endif
        }
        syslog_channel->open();

        Poco::AutoPtr<OwnPatternFormatter> pf = getFormatForChannel(config, "syslog");
        auto log = std::make_shared<DB::OwnFormattingChannel>(pf, syslog_channel);
        split->addChannel(
            log, "Syslog", syslog_level, ProfileEvents::AsyncLoggingSyslogTotalMessages, ProfileEvents::AsyncLoggingSyslogDroppedMessages);
    }

    bool should_log_to_console = isatty(STDIN_FILENO) || isatty(STDERR_FILENO);
    bool color_logs_by_default = isatty(STDERR_FILENO);

    if (config.getBool("logger.console", false)
        || (!config.hasProperty("logger.console") && !is_daemon && should_log_to_console))
    {
        bool color_enabled = config.getBool("logger.color_terminal", color_logs_by_default);

        auto console_log_level_string = config.getString("logger.console_log_level", log_level_string);
        auto console_log_level = Poco::Logger::parseLevel(console_log_level_string);
        max_log_level = std::max(console_log_level, max_log_level);

        Poco::AutoPtr<OwnPatternFormatter> pf = getFormatForChannel(config, "console", color_enabled);
        auto log = std::make_shared<DB::OwnFormattingChannel>(pf, new Poco::ConsoleChannel);
        split->addChannel(
            log,
            "Console",
            console_log_level,
            ProfileEvents::AsyncLoggingConsoleTotalMessages,
            ProfileEvents::AsyncLoggingConsoleDroppedMessages);
    }

    if (allowTextLog() && config.has("text_log"))
    {
        String text_log_level_str = config.getString("text_log.level", "trace");
        int text_log_level = Poco::Logger::parseLevel(text_log_level_str);

        if (config.has("text_log.level"))
            max_log_level = std::max(text_log_level, max_log_level);

        DB::SystemLogQueueSettings log_settings;
        DB::readSystemLogQueueSettingsFromConfig<DB::TextLog>(log_settings, config, "text_log");
        log_settings.turn_off_logger = DB::TextLog::shouldTurnOffLogger();

        log_settings.database = config.getString("text_log.database", "system");
        log_settings.table = config.getString("text_log.table", "text_log");

        split->addTextLog(DB::TextLog::getLogQueue(log_settings), text_log_level);
    }

    split->open();

    /// Plain formatter, never JSON: the match must not depend on `logger.formatting.type`.
    Poco::AutoPtr<OwnPatternFormatter> filter_formatter = new OwnPatternFormatter(/*color_=*/false);

    std::shared_ptr<const DB::RegexpFilterRules> filter_rules = buildFilterRules(config);

    split->setFilterFormatter(filter_formatter);
    split->setFilterRules(std::move(filter_rules));

    logger.close();

    logger.setChannel(split);
    logger.setLevel(max_log_level);

    // Global logging level and channel (it can be overridden for specific loggers).
    logger.root().setLevel(max_log_level);
    logger.root().setChannel(logger.getChannel());

    // Set level and channel to all already created loggers
    DB::Strings names;
    logger.names(names);

    for (const auto & name : names)
    {
        if (std::ranges::contains(keep_loggers, name))
            continue;
        logger.get(name).setLevel(max_log_level);
        logger.get(name).setChannel(split);
    }

    // Explicitly specified log levels for specific loggers.
    {
        Poco::Util::AbstractConfiguration::Keys loggers_level;
        config.keys("logger.levels", loggers_level);

        if (!loggers_level.empty())
        {
            for (const auto & key : loggers_level)
            {
                if (key == "logger" || key.starts_with("logger["))
                {
                    const std::string name(config.getString("logger.levels." + key + ".name"));
                    const std::string level(config.getString("logger.levels." + key + ".level"));
                    logger.root().get(name).setLevel(level);
                }
                else
                {
                    // Legacy syntax
                    const std::string level(config.getString("logger.levels." + key, "trace"));
                    logger.root().get(key).setLevel(level);
                }
            }
        }
    }
}

void Loggers::updateLevels(Poco::Util::AbstractConfiguration & config, Poco::Logger & logger)
{
    DB::setMaxLogMessageSize(config.getUInt64("logger.max_message_size", 1_MiB));

    int max_log_level = 0;

    const auto log_level_string = config.getString("logger.level", "trace");
    int log_level = Poco::Logger::parseLevel(log_level_string);
    max_log_level = std::max(log_level, max_log_level);

    if (log_file)
        split->setLevel("FileLog", log_level);

    // Set level to console
    bool is_daemon = config.getBool("application.runAsDaemon", false);
    bool should_log_to_console = isatty(STDIN_FILENO) || isatty(STDERR_FILENO);
    if (config.getBool("logger.console", false)
        || (!config.hasProperty("logger.console") && !is_daemon && should_log_to_console))
    {
        auto console_log_level_string = config.getString("logger.console_log_level", log_level_string);
        auto console_log_level = Poco::Logger::parseLevel(console_log_level_string);
        max_log_level = std::max(console_log_level, max_log_level);
        split->setLevel("Console", console_log_level);
    }
    else
        split->setLevel("Console", 0);

    // Set level to errorlog
    if (error_log_file)
    {
        int errorlog_level = Poco::Logger::parseLevel(config.getString("logger.errorlog_level", "notice"));
        max_log_level = std::max(errorlog_level, max_log_level);
        split->setLevel("ErrorFileLog", errorlog_level);
    }

    // Set level to syslog
    int syslog_level = 0;
    if (config.getBool("logger.use_syslog", false))
    {
        syslog_level = Poco::Logger::parseLevel(config.getString("logger.syslog_level", log_level_string));
        max_log_level = std::max(syslog_level, max_log_level);
    }
    split->setLevel("Syslog", syslog_level);

    // text_log is a sink like the others: the root logger must stay at least as verbose as an
    // explicitly configured text_log.level, otherwise those messages never reach the text_log channel.
    // An unset text_log.level keeps the previous behaviour (text_log capped by the other sinks),
    // but the sink itself goes back to the default `trace` threshold, as after a restart.
    if (allowTextLog() && config.has("text_log"))
    {
        int text_log_level = Poco::Logger::parseLevel(config.getString("text_log.level", "trace"));
        if (config.has("text_log.level"))
            max_log_level = std::max(text_log_level, max_log_level);
        split->setTextLogLevel(text_log_level);
    }

    // Global logging level (it can be overridden for specific loggers).
    logger.setLevel(max_log_level);

    // Set level to all already created loggers, in one pass under the mutex of the logger registry.
    // Not `Poco::Logger::get` for each of them: it makes a logger owned by shared pointers permanent,
    // so the loggers of dropped tables and finished sessions would never leave the registry.
    Poco::Logger::setLevel(Poco::Logger::ROOT, max_log_level);

    logger.root().setLevel(max_log_level);

    // Explicitly specified log levels for specific loggers.
    {
        Poco::Util::AbstractConfiguration::Keys loggers_level;
        config.keys("logger.levels", loggers_level);

        if (!loggers_level.empty())
        {
            for (const auto & key : loggers_level)
            {
                if (key == "logger" || key.starts_with("logger["))
                {
                    const std::string name(config.getString("logger.levels." + key + ".name"));
                    const std::string level(config.getString("logger.levels." + key + ".level"));
                    logger.root().get(name).setLevel(level);
                }
                else
                {
                    // Legacy syntax
                    const std::string level(config.getString("logger.levels." + key, "trace"));
                    logger.root().get(key).setLevel(level);
                }
            }
        }
    }

    /// Validated before `config().replace` on reload (Server.cpp / Keeper.cpp) and already compiled
    /// at startup by `buildLoggers`, so this does not throw for current callers.
    split->setFilterRules(buildFilterRules(config));
}

/// NOLINTEND(readability-static-accessed-through-instance)

void Loggers::closeLogs(Poco::Logger & logger)
{
    if (log_file)
        log_file->close();
    if (error_log_file)
        error_log_file->close();
    // Shouldn't syslog_channel be closed here too?

    if (!log_file)
        logger.warning("Logging to console but received signal to close log file (ignoring).");
}

void Loggers::flushTextLogs()
{
    if (auto * async = dynamic_cast<DB::OwnAsyncSplitChannel *>(split.get()))
        async->flushTextLogs();
}

DB::AsyncLogQueueSizes Loggers::getAsynchronousMetricsFromAsyncLogs()
{
    if (auto * async = dynamic_cast<DB::OwnAsyncSplitChannel *>(split.get()))
        return async->getAsynchronousMetrics();
    return {};
}

void Loggers::stopAsyncLoggingThreads()
{
    /// Fail closed: the caller quiesces the process around `remapExecutable`, so a thread that could not
    /// be joined must abort the remap rather than be left running while the text segment is rewritten.
    if (auto * async = dynamic_cast<DB::OwnAsyncSplitChannel *>(split.get()))
        async->closeAndJoinThreads();
}

void Loggers::startAsyncLoggingThreads()
{
    if (auto * async = dynamic_cast<DB::OwnAsyncSplitChannel *>(split.get()))
        async->open();
}

void Loggers::closeAsyncLogging()
{
    if (auto * async = dynamic_cast<DB::OwnAsyncSplitChannel *>(split.get()))
        async->close();
}

void Loggers::stopLogging()
{
    if (split)
        split->close();
    split.reset();
}
