#include <algorithm>
#include <base/pathToString.h>
#include <filesystem>
#include <iostream>
#include <optional>
#include <string>
#include <vector>
#include <memory>
#include <queue>

#include <boost/program_options.hpp>
#include <boost/algorithm/string.hpp>
#include <Poco/Logger.h>
#include <Poco/ConsoleChannel.h>
#include <Poco/FormattingChannel.h>
#include <Poco/PatternFormatter.h>
#include <Poco/AutoPtr.h>
#include <Poco/Util/XMLConfiguration.h>

#include <Access/Authentication.h>
#include <Access/AuthenticationData.h>
#include <Access/UsersConfigParser.h>
#include <Common/ZooKeeper/ZooKeeperNodeCache.h>
#include <Common/Config/ConfigProcessor.h>
#include <Common/EventNotifier.h>
#include <Common/Exception.h>
#include <Common/parseGlobs.h>
#include <Common/re2.h>

namespace DB
{
    namespace ErrorCodes
    {
        extern const int BAD_ARGUMENTS;
        extern const int CANNOT_LOAD_CONFIG;
    }
}

namespace fs = std::filesystem;

static void setupLogging(const std::string & log_level)
{
    Poco::AutoPtr<Poco::ConsoleChannel> channel(new Poco::ConsoleChannel);
    Poco::AutoPtr<Poco::PatternFormatter> formatter(new Poco::PatternFormatter);
    formatter->setProperty("pattern", "%L%Y-%m-%d %H:%M:%S.%i <%p> %s: %t");
    Poco::AutoPtr<Poco::FormattingChannel> formatting_channel(new Poco::FormattingChannel(formatter, channel));
    Poco::Logger::root().setChannel(formatting_channel);
    Poco::Logger::root().setLevel(log_level);
}


static std::vector<std::string> extactFromConfigAccordingToGlobs(DB::ConfigurationPtr configuration, const std::string & pattern, bool ignore_errors)
{
    auto pattern_prefix = pattern.substr(0, pattern.find_first_of("*?{"));
    boost::algorithm::trim_if(pattern_prefix, [](char s){ return s == '.'; });

    auto matcher = std::make_unique<re2::RE2>(DB::makeRegexpPatternFromGlobs(pattern));

    std::vector<std::string> result;
    std::queue<std::string> working_queue;
    working_queue.emplace(pattern_prefix);

    while (!working_queue.empty())
    {
        auto node = working_queue.front();
        working_queue.pop();

        /// Disclose one more layer
        Poco::Util::AbstractConfiguration::Keys keys;
        configuration->keys(node, keys);

        /// This is a leave
        if (keys.empty())
        {
            if (!re2::RE2::FullMatch(node, *matcher))
                continue;


            if (ignore_errors)
            {
                auto value = configuration->getString(node, "");
                if (!value.empty())
                    result.emplace_back(value);
            }
            else
            {
                result.emplace_back(configuration->getString(node));
            }
            continue;
        }

        /// Add new nodes to working queue
        for (const auto & key : keys)
            working_queue.emplace(fmt::format("{}.{}", node, key));
    }

    return result;
}


/// With `decrypt`, the elements with the `encrypted_by` attribute are decrypted, as the server does when it loads a
/// configuration: with the keys of this configuration, if it has them, or with the keys of a configuration loaded
/// before. With `skip_zk_encryption_keys`, a configuration whose keys are to be taken from ZooKeeper is left as is.
static DB::ConfigurationPtr get_configuration(
    const std::string & config_path, bool process_zk_includes, bool throw_on_bad_include_from,
    bool decrypt = false, bool skip_zk_encryption_keys = false)
{
    DB::ConfigProcessor processor(config_path,
        /* throw_on_bad_incl = */ false,
        /* log_to_console = */ false,
        /* substitutions= */ {},
        /* throw_on_bad_include_from= */ throw_on_bad_include_from);
    bool has_zk_includes = {};
    DB::XMLDocumentPtr config_xml = processor.processConfig(&has_zk_includes);
    if (has_zk_includes && process_zk_includes)
    {
        DB::ConfigurationPtr bootstrap_configuration(new Poco::Util::XMLConfiguration(config_xml));

        zkutil::validateZooKeeperConfig(*bootstrap_configuration);

        zkutil::ZooKeeperArgs args(*bootstrap_configuration, bootstrap_configuration->has("zookeeper") ? "zookeeper" : "keeper");
        zkutil::ZooKeeperPtr zookeeper = zkutil::ZooKeeper::createWithoutKillingPreviousSessions(std::move(args));

        zkutil::ZooKeeperNodeCache zk_node_cache([&] { return zookeeper; });
        config_xml = processor.processConfig(&has_zk_includes, &zk_node_cache);
    }
    DB::ConfigurationPtr configuration(new Poco::Util::XMLConfiguration(config_xml));
    if (decrypt)
    {
        DB::ConfigProcessor::LoadedConfig loaded_config{configuration, has_zk_includes, /* loaded_from_preprocessed = */ false, config_xml, config_path};
        DB::ConfigProcessor::decryptConfig(loaded_config, skip_zk_encryption_keys);
        configuration = loaded_config.configuration;
    }
    return configuration;
}


static std::vector<std::string> extractFromConfig(
    const std::string & config_path, const std::string & key, bool process_zk_includes, bool ignore_errors, bool get_users, bool list_subkeys,
    const std::optional<std::string> & user_to_check)
{
    /// The check of a user reads the users configuration as the server does, with the encrypted elements decrypted.
    /// The keys are usually in the main configuration. If they are to be taken from ZooKeeper and it is not read,
    /// they are not loaded, and an encrypted element of the users configuration is an error: it is never taken
    /// for a value.
    const bool decrypt = user_to_check.has_value();
    DB::ConfigurationPtr configuration = get_configuration(
        config_path, process_zk_includes, !ignore_errors, decrypt, /* skip_zk_encryption_keys = */ !process_zk_includes);

    if (get_users || user_to_check)
    {
        bool has_user_directories = configuration->has("user_directories");
        if (!has_user_directories && !ignore_errors)
            throw DB::Exception(DB::ErrorCodes::CANNOT_LOAD_CONFIG, "Can't load config for users");

        std::string users_config_path = configuration->getString("user_directories.users_xml.path");
        const auto config_dir = pathFromString(config_path).remove_filename();
        const auto users_config_file = pathFromString(users_config_path);
        if (users_config_file.is_relative() && fs::exists(config_dir / users_config_file))
            users_config_path = pathToGenericString(config_dir / users_config_file);
        configuration = get_configuration(users_config_path, process_zk_includes, !ignore_errors, decrypt);
    }

    /// Whether the server lets the user in with an empty password. It is answered by the code of the server: the
    /// parser of the users configuration and the check of the credentials, so that a script that asks does not have
    /// to know the authentication methods. A user that does not exist is not let in.
    if (user_to_check)
    {
        const auto methods = DB::UsersConfigParser::parseUserAuthenticationMethods(*configuration, *user_to_check);
        return {std::ranges::any_of(methods, DB::Authentication::acceptsEmptyPassword) ? "1" : "0"};
    }

    /// The names of the elements directly under the key, e.g. the names of the protocols for `protocols`.
    /// A repeated element is listed with its index, as it is addressed: `name`, `name[1]`, ...
    /// Nothing is printed for a key that is missing or has no elements under it.
    if (list_subkeys)
    {
        Poco::Util::AbstractConfiguration::Keys subkeys;
        configuration->keys(key, subkeys);
        return subkeys;
    }

    /// Check if a key has globs.
    if (key.find_first_of("*?{") != std::string::npos)
        return extactFromConfigAccordingToGlobs(configuration, key, ignore_errors);

    /// Do not throw exception if not found.
    if (ignore_errors)
        return {configuration->getString(key, "")};
    return {configuration->getString(key)};
}

int mainEntryClickHouseExtractFromConfig(int argc, char ** argv);

int mainEntryClickHouseExtractFromConfig(int argc, char ** argv)
{
    bool print_stacktrace = false;
    bool process_zk_includes = false;
    bool ignore_errors = false;
    bool get_users = false;
    bool list_subkeys = false;
    std::string log_level;
    std::string config_path;
    std::string key;
    std::string user_to_check;

    namespace po = boost::program_options;

    po::options_description options_desc("Allowed options");
    options_desc.add_options()
        ("help", "produce this help message")
        ("stacktrace", po::bool_switch(&print_stacktrace), "print stack traces of exceptions")
        ("process-zk-includes", po::bool_switch(&process_zk_includes),
         "if there are from_zk elements in config, connect to ZooKeeper and process them")
        ("try", po::bool_switch(&ignore_errors), "Do not warn about missing keys, missing users configurations or non existing file from include_from tag")
        ("users", po::bool_switch(&get_users), "Return values from users.xml config")
        ("subkeys", po::bool_switch(&list_subkeys), "print the names of the elements directly under the key instead of its value")
        ("log-level", po::value<std::string>(&log_level)->default_value("error"), "log level")
        ("config-file,c", po::value<std::string>(&config_path)->required(), "path to config file")
        ("user-accepts-empty-password", po::value<std::string>(&user_to_check),
         "instead of the value of a key, print 1 if the user with this name in users.xml config can log in with an empty password, "
         "and 0 if it cannot or if there is no such user")
        ("key,k", po::value<std::string>(&key), "key to get value for");

    po::positional_options_description positional_desc;
    positional_desc.add("config-file", 1);
    positional_desc.add("key", 1);

    try
    {
        po::variables_map options;
        po::store(po::command_line_parser(argc, argv).options(options_desc).positional(positional_desc).run(), options);

        if (options.contains("help"))
        {
            std::cout << "Preprocess config file and extract value of the given key." << std::endl
                << std::endl;
            std::cout << "Usage: clickhouse extract-from-config [options]" << std::endl
                << std::endl;
            std::cout << options_desc << std::endl;
            return 0;
        }

        po::notify(options);

        const bool check_user = options.contains("user-accepts-empty-password");
        if (!check_user && !options.contains("key"))
            throw po::required_option("--key");

        setupLogging(log_level);
        if (process_zk_includes)
            DB::EventNotifier::init();
        for (const auto & value : extractFromConfig(
                 config_path, key, process_zk_includes, ignore_errors, get_users, list_subkeys,
                 check_user ? std::make_optional(user_to_check) : std::nullopt))
            std::cout << value << std::endl;
    }
    catch (const po::error & e)
    {
        /// A wrong command line is not a logical error, although `po::error` is a `std::logic_error`,
        /// which `getCurrentExceptionMessage` takes for a failed assertion in debug and sanitizer builds.
        std::cerr << "Bad arguments: " << e.what() << std::endl;
        return DB::ErrorCodes::BAD_ARGUMENTS;
    }
    catch (...)
    {
        std::cerr << DB::getCurrentExceptionMessage(print_stacktrace, true) << std::endl;
        return DB::getCurrentExceptionCode();
    }

    return 0;
}
