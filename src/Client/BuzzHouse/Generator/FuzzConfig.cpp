#include <Client/BuzzHouse/Generator/FuzzConfig.h>
#include <Client/BuzzHouse/Generator/RandomGenerator.h>
#include <Client/BuzzHouse/Generator/RestorePlan.h>
#include <Client/BuzzHouse/Generator/SQLCatalog.h>

#include <charconv>
#include <ranges>
#include <Core/Settings.h>
#include <IO/copyData.h>
#include <fmt/ranges.h>
#include <Common/Base64.h>
#include <Common/Exception.h>
#include <Common/FieldVisitorToString.h>
#include <Common/formatReadable.h>
#include <Common/quoteString.h>

namespace DB
{
namespace ErrorCodes
{
extern const int BUZZHOUSE;
extern const int BUZZHOUSE_ORACLE;
extern const int NETWORK_ERROR;
}
}

namespace BuzzHouse
{

const DB::Strings compressionMethods
    = {"auto", "none", "gz", "gzip", "deflate", "brotli", "br", "xz", "zst", "zstd", "lzma", "lz4", "bz2", "snappy"};

const DB::Strings codecs
    = {"LZ4",
       "LZ4HC",
       "ZSTD",
       "ZXC",
       "GDeflate",
       "MinLZ",
       "MISA77",
       "Delta",
       "DoubleDelta",
       "Gorilla",
       "T64",
       "FPC",
       "GCD",
       "ALP",
       "PCO",
       "Wallaby",
       "AES_128_GCM_SIV",
       "AES_256_GCM_SIV",
       "NONE"};

String escapeSQLString(const String & s, const char escape_char, const bool escape_backslash)
{
    String out;
    out.reserve(s.size());
    for (const char c : s)
    {
        /// Both the quote and the backslash are escaped by doubling them
        if (c == escape_char || (escape_backslash && c == '\\'))
            out += c;
        out += c;
    }
    return out;
}

String urlEncodeQueryParam(const String & s)
{
    String out;
    out.reserve(s.size() * 3);
    for (const unsigned char c : s)
    {
        if ((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' || c == '~')
        {
            out += static_cast<char>(c);
        }
        else if (c == ' ')
        {
            out += '+';
        }
        else
        {
            static constexpr const char hex[] = "0123456789ABCDEF";
            out += '%';
            out += hex[c >> 4];
            out += hex[c & 0xF];
        }
    }
    return out;
}

void SystemTable::setName(ExprSchemaTable * est) const
{
    est->mutable_database()->set_value(schema_name);
    est->mutable_table()->set_value(table_name);
}

/// A configuration value with its key, read with type and range checks instead of as 0, false or "" when mistyped
struct JSONValue
{
    const String & key;
    const JSONObjectType & value;

    [[noreturn]] void throwBadValue(const String & expected) const
    {
        throw DB::Exception(DB::ErrorCodes::BUZZHOUSE, "BuzzHouse option {} must be {}", key, expected);
    }

    [[nodiscard]] uint64_t getUInt(const uint64_t max = std::numeric_limits<uint64_t>::max()) const
    {
        /// Integers that fit an Int64 are parsed as one, only larger ones are UInt64
        if (value.isInt64() && value.getInt64() >= 0 && static_cast<uint64_t>(value.getInt64()) <= max)
        {
            return static_cast<uint64_t>(value.getInt64());
        }
        if (value.isUInt64() && value.getUInt64() <= max)
        {
            return value.getUInt64();
        }
        throwBadValue(fmt::format("an unsigned integer up to {}", max));
    }

    [[nodiscard]] uint32_t getUInt32(const uint32_t max = std::numeric_limits<uint32_t>::max()) const { return static_cast<uint32_t>(getUInt(max)); }

    [[nodiscard]] uint32_t getPort() const { return getUInt32(65535); }

    [[nodiscard]] bool getBool() const
    {
        if (!value.isBool())
        {
            throwBadValue("a boolean");
        }
        return value.getBool();
    }

    [[nodiscard]] String getString() const
    {
        if (!value.isString())
        {
            throwBadValue("a string");
        }
        return String(value.getString());
    }

    [[nodiscard]] const JSONObjectType & getObject() const
    {
        if (!value.isObject())
        {
            throwBadValue("an object");
        }
        return value;
    }

    [[nodiscard]] DB::Strings getStrings() const
    {
        DB::Strings res;

        if (!value.isArray())
        {
            throwBadValue("an array of strings");
        }
        for (const auto entry : value.getArray())
        {
            res.emplace_back(JSONValue{key, entry}.getString());
        }
        return res;
    }
};

using SettingEntries = std::unordered_map<String, std::function<void(const JSONValue &)>>;

static std::optional<Catalog> loadCatalog(const JSONParserImpl::Element & jobj, const String & default_region, const uint32_t default_port)
{
    String client_hostname = "localhost";
    String server_hostname = "localhost";
    String path;
    String region = default_region;
    String warehouse = "data";
    uint32_t port = default_port;

    const SettingEntries configEntries
        = {{"client_hostname", [&](const JSONValue & v) { client_hostname = v.getString(); }},
           {"server_hostname", [&](const JSONValue & v) { server_hostname = v.getString(); }},
           {"path", [&](const JSONValue & v) { path = v.getString(); }},
           {"region", [&](const JSONValue & v) { region = v.getString(); }},
           {"warehouse", [&](const JSONValue & v) { warehouse = v.getString(); }},
           {"port", [&](const JSONValue & v) { port = v.getPort(); }}};

    for (const auto [key, value] : jobj.getObject())
    {
        const String & nkey = String(key);

        if (!configEntries.contains(nkey))
        {
            throw DB::Exception(DB::ErrorCodes::BUZZHOUSE, "Unknown catalog option: {}", nkey);
        }
        configEntries.at(nkey)(JSONValue{nkey, value});
    }

    return std::optional<Catalog>(Catalog(client_hostname, server_hostname, path, region, warehouse, port));
}

static std::optional<ServerCredentials> loadServerCredentials(
    const JSONParserImpl::Element & jobj, const String & sname, const uint32_t default_port, const uint32_t default_mysql_port = 0)
{
    uint32_t port = default_port;
    uint32_t mysql_port = default_mysql_port;
    String client_hostname = "localhost";
    String server_hostname = "localhost";
    String container;
    String unix_socket;
    String user = "test";
    String password;
    String secret;
    String database = "test";
    String named_collection;
    std::filesystem::path user_files_dir = std::filesystem::temp_directory_path();
    std::filesystem::path query_log_file = std::filesystem::temp_directory_path() / (sname + ".sql");
    std::optional<Catalog> glue_catalog;
    std::optional<Catalog> hive_catalog;
    std::optional<Catalog> rest_catalog;
    std::optional<Catalog> unity_catalog;

    const SettingEntries configEntries
        = {{"client_hostname", [&](const JSONValue & v) { client_hostname = v.getString(); }},
           {"server_hostname", [&](const JSONValue & v) { server_hostname = v.getString(); }},
           {"container", [&](const JSONValue & v) { container = v.getString(); }},
           {"port", [&](const JSONValue & v) { port = v.getPort(); }},
           {"mysql_port", [&](const JSONValue & v) { mysql_port = v.getPort(); }},
           {"unix_socket", [&](const JSONValue & v) { unix_socket = v.getString(); }},
           {"user", [&](const JSONValue & v) { user = v.getString(); }},
           {"password", [&](const JSONValue & v) { password = v.getString(); }},
           {"secret", [&](const JSONValue & v) { secret = v.getString(); }},
           {"database", [&](const JSONValue & v) { database = v.getString(); }},
           {"named_collection", [&](const JSONValue & v) { named_collection = v.getString(); }},
           {"user_files_dir", [&](const JSONValue & v) { user_files_dir = std::filesystem::path(v.getString()); }},
           {"query_log_file", [&](const JSONValue & v) { query_log_file = std::filesystem::path(v.getString()); }},
           {"glue", [&](const JSONValue & v) { glue_catalog = loadCatalog(v.getObject(), "us-east-1", 3000); }},
           {"hive", [&](const JSONValue & v) { hive_catalog = loadCatalog(v.getObject(), "", 9083); }},
           {"rest", [&](const JSONValue & v) { rest_catalog = loadCatalog(v.getObject(), "", 8181); }},
           {"unity", [&](const JSONValue & v) { unity_catalog = loadCatalog(v.getObject(), "", 8181); }}};

    for (const auto [key, value] : jobj.getObject())
    {
        const String & nkey = String(key);

        if (!configEntries.contains(nkey))
            throw DB::Exception(DB::ErrorCodes::BUZZHOUSE, "Unknown server option: {}", nkey);

        configEntries.at(nkey)(JSONValue{nkey, value});
    }

    return std::optional<ServerCredentials>(ServerCredentials(
        client_hostname,
        server_hostname,
        container,
        port,
        mysql_port,
        unix_socket,
        user,
        password,
        secret,
        database,
        named_collection,
        user_files_dir,
        query_log_file,
        glue_catalog,
        hive_catalog,
        rest_catalog,
        unity_catalog));
}

static PerformanceMetric
loadPerformanceMetric(const JSONParserImpl::Element & jobj, const uint32_t default_threshold, const uint32_t default_minimum)
{
    bool enabled = false;
    uint32_t threshold = default_threshold;
    uint32_t minimum = default_minimum;

    const SettingEntries metricEntries
        = {{"enabled", [&](const JSONValue & v) { enabled = v.getBool(); }},
           {"threshold", [&](const JSONValue & v) { threshold = v.getUInt32(); }},
           {"minimum", [&](const JSONValue & v) { minimum = v.getUInt32(); }}};

    for (const auto [key, value] : jobj.getObject())
    {
        const String & nkey = String(key);

        if (!metricEntries.contains(nkey))
            throw DB::Exception(DB::ErrorCodes::BUZZHOUSE, "Unknown metric option: {}", nkey);

        metricEntries.at(nkey)(JSONValue{nkey, value});
    }

    return PerformanceMetric(std::move(enabled), std::move(threshold), std::move(minimum));
}

/// Names the option from the value, capturing nothing that could dangle
static std::function<void(const JSONValue &)>
parseDisabledOptions(uint64_t & res, const std::unordered_map<std::string_view, uint64_t> & entries)
{
    return [&res, &entries](const JSONValue & v)
    {
        using std::operator""sv;
        constexpr auto delim{","sv};
        String input = v.getString();
        std::transform(input.begin(), input.end(), input.begin(), ::tolower);

        for (auto word : std::views::split(input, delim))
        {
            const std::string_view entry(word.begin(), word.end());

            if (!entries.contains(entry))
            {
                throw DB::Exception(DB::ErrorCodes::BUZZHOUSE, "Unknown type option for {}: {}", v.key, String(entry));
            }
            res &= (~entries.at(entry));
        }
    };
}

static std::function<void(const JSONValue &)> parseErrorCodes(std::unordered_set<uint32_t> & res)
{
    return [&res](const JSONValue & v)
    {
        using std::operator""sv;
        constexpr auto delim{","sv};
        const String input = v.getString();

        for (auto word : std::views::split(input, delim))
        {
            uint32_t result = {};
            const std::string_view sv(word.begin(), word.end());
            const auto [ptr, ec] = std::from_chars(sv.data(), sv.data() + sv.size(), result);

            if (ec == std::errc::invalid_argument)
            {
                throw std::invalid_argument("Not a valid number for an error code");
            }
            else if (ec == std::errc::result_out_of_range)
            {
                throw std::out_of_range("Number out of range for uint32_t");
            }
            else if (ptr != sv.data() + sv.size())
            {
                throw std::invalid_argument("Invalid characters in input");
            }
            res.insert(result);
        }
    };
}

FuzzConfig::FuzzConfig(DB::ClientBase * c, const String & path)
    : cb(c)
    , log(getLogger("BuzzHouse"))
{
    JSONParserImpl parser;
    JSONObjectType object;
    DB::ReadBufferFromFile in(path);
    DB::WriteBufferFromOwnString out;

    DB::copyData(in, out);
    if (!parser.parse(out.str(), object))
    {
        throw DB::Exception(DB::ErrorCodes::BUZZHOUSE, "Could not parse BuzzHouse JSON configuration file");
    }
    else if (!object.isObject())
    {
        throw DB::Exception(DB::ErrorCodes::BUZZHOUSE, "Parsed BuzzHouse JSON configuration file is not an object");
    }

    static const std::unordered_map<std::string_view, uint64_t> type_entries
        = {{"bool", allow_bool},
           {"uint", allow_unsigned_int},
           {"int8", allow_int8},
           {"int16", allow_int16},
           {"int64", allow_int64},
           {"int128", allow_int128},
           {"bfloat16", allow_bfloat16},
           {"float32", allow_float32},
           {"float64", allow_float64},
           {"date", allow_dates},
           {"date32", allow_date32},
           {"time", allow_time},
           {"time64", allow_time64},
           {"datetime", allow_datetimes},
           {"datetime64", allow_datetime64},
           {"string", allow_strings},
           {"decimal", allow_decimals},
           {"uuid", allow_uuid},
           {"enum", allow_enum},
           {"dynamic", allow_dynamic},
           {"json", allow_JSON},
           {"nullable", allow_nullable},
           {"lcard", allow_low_cardinality},
           {"array", allow_array},
           {"map", allow_map},
           {"tuple", allow_tuple},
           {"variant", allow_variant},
           {"nested", allow_nested},
           {"ipv4", allow_ipv4},
           {"ipv6", allow_ipv6},
           {"geo", allow_geo},
           {"fixedstring", allow_fixed_strings},
           {"qbit", allow_qbit},
           {"aggregate", allow_aggregate},
           {"simpleaggregate", allow_simple_aggregate}};

    static const std::unordered_map<std::string_view, uint64_t> engine_entries
        = {{"replacingmergetree", allow_replacing_mergetree},
           {"coalescingmergetree", allow_coalescing_mergetree},
           {"summingmergetree", allow_summing_mergetree},
           {"aggregatingmergetree", allow_aggregating_mergetree},
           {"collapsingmergetree", allow_collapsing_mergetree},
           {"versionedcollapsingmergetree", allow_versioned_collapsing_mergetree},
           {"file", allow_file},
           {"null", allow_null},
           {"set", allow_setengine},
           {"join", allow_join},
           {"memory", allow_memory},
           {"stripelog", allow_stripelog},
           {"log", allow_log},
           {"tinylog", allow_tinylog},
           {"embeddedrocksdb", allow_embedded_rocksdb},
           {"buffer", allow_buffer},
           {"mysql", allow_mysql},
           {"postgresql", allow_postgresql},
           {"sqlite", allow_sqlite},
           {"mongodb", allow_mongodb},
           {"redis", allow_redis},
           {"s3", allow_S3},
           {"s3queue", allow_S3queue},
           {"hudi", allow_hudi},
           {"deltalakes3", allow_deltalakeS3},
           {"deltalakeazure", allow_deltalakeAzure},
           {"deltalakelocal", allow_deltalakelocal},
           {"icebergs3", allow_icebergS3},
           {"icebergazure", allow_icebergAzure},
           {"iceberglocal", allow_icebergLocal},
           {"paimon", allow_paimon},
           {"paimons3", allow_paimonS3},
           {"paimonazure", allow_paimonAzure},
           {"paimonlocal", allow_paimonLocal},
           {"merge", allow_merge},
           {"distributed", allow_distributed},
           {"remote", allow_remote},
           {"dictionary", allow_dictionary},
           {"generaterandom", allow_generaterandom},
           {"azureblobstorage", allow_AzureBlobStorage},
           {"azurequeue", allow_AzureQueue},
           {"url", allow_URL},
           {"keepermap", allow_keepermap},
           {"externaldistributed", allow_external_distributed},
           {"materializedpostgresql", allow_materialized_postgresql},
           {"replicated", allow_replicated},
           {"shared", allow_shared},
           {"datalakecatalog", allow_datalakecatalog},
           {"arrowflight", allow_arrowflight},
           {"alias", allow_alias},
           {"kafka", allow_kafka},
           {"backup", allow_backup},
           {"clusterdatabase", allow_cluster_database},
           {"remotedatabase", allow_remote_database},
           {"overlay", allow_overlay_database},
           {"timeseries", allow_time_series},
           {"filelog", allow_filelog},
           {"nats", allow_nats},
           {"rabbitmq", allow_rabbitmq}};

    const SettingEntries configEntries = {
        {"client_file_path", [&](const JSONValue & v) { client_file_path = std::filesystem::path(v.getString()); }},
        {"server_file_path", [&](const JSONValue & v) { server_file_path = std::filesystem::path(v.getString()); }},
        {"fuzzer_out_file", [&](const JSONValue & v) { fuzzer_out_file = std::filesystem::path(v.getString()); }},
        {"lakes_path", [&](const JSONValue & v) { lakes_path = std::filesystem::path(v.getString()); }},
        {"log_path", [&](const JSONValue & v) { log_path = std::filesystem::path(v.getString()); }},
        {"read_log", [&](const JSONValue & v) { read_log = v.getBool(); }},
        {"seed", [&](const JSONValue & v) { seed = v.getUInt(); }},
        {"host", [&](const JSONValue & v) { host = v.getString(); }},
        {"keeper_map_path_prefix", [&](const JSONValue & v) { keeper_map_path_prefix = v.getString(); }},
        {"port", [&](const JSONValue & v) { port = v.getPort(); }},
        {"secure_port", [&](const JSONValue & v) { secure_port = v.getPort(); }},
        {"http_port", [&](const JSONValue & v) { http_port = v.getPort(); }},
        {"http_secure_port", [&](const JSONValue & v) { http_secure_port = v.getPort(); }},
        {"min_insert_rows", [&](const JSONValue & v) { min_insert_rows = std::max(UINT64_C(1), v.getUInt()); }},
        {"max_insert_rows", [&](const JSONValue & v) { max_insert_rows = std::max(UINT64_C(1), v.getUInt()); }},
        {"min_nested_rows", [&](const JSONValue & v) { min_nested_rows = v.getUInt(); }},
        {"max_nested_rows", [&](const JSONValue & v) { max_nested_rows = v.getUInt(); }},
        {"min_string_length", [&](const JSONValue & v) { min_string_length = v.getUInt32(); }},
        {"max_string_length", [&](const JSONValue & v) { max_string_length = v.getUInt32(); }},
        {"max_depth", [&](const JSONValue & v) { max_depth = std::max(UINT32_C(1), v.getUInt32()); }},
        {"max_width", [&](const JSONValue & v) { max_width = std::max(UINT32_C(1), v.getUInt32()); }},
        {"max_columns",
         [&](const JSONValue & v) { max_columns = std::max(UINT32_C(1), v.getUInt32()); }},
        {"max_databases", [&](const JSONValue & v) { max_databases = v.getUInt32(); }},
        {"max_functions", [&](const JSONValue & v) { max_functions = v.getUInt32(); }},
        {"max_policies", [&](const JSONValue & v) { max_policies = v.getUInt32(); }},
        {"max_hypothetical_indexes",
         [&](const JSONValue & v) { max_hypothetical_indexes = v.getUInt32(); }},
        {"max_hypothetical_projections",
         [&](const JSONValue & v) { max_hypothetical_projections = v.getUInt32(); }},
        {"max_tables", [&](const JSONValue & v) { max_tables = v.getUInt32(); }},
        {"max_views", [&](const JSONValue & v) { max_views = v.getUInt32(); }},
        {"max_dictionaries", [&](const JSONValue & v) { max_dictionaries = v.getUInt32(); }},
        {"max_parallel_queries",
         [&](const JSONValue & v) { max_parallel_queries = std::max(UINT32_C(1), v.getUInt32()); }},
        {"max_number_alters",
         [&](const JSONValue & v) { max_number_alters = std::max(UINT32_C(1), v.getUInt32()); }},
        {"deterministic_prob", [&](const JSONValue & v) { deterministic_prob = v.getUInt32(); }},
        {"query_time", [&](const JSONValue & v) { metrics.insert({{"query_time", loadPerformanceMetric(v.getObject(), 10, 2000)}}); }},
        {"query_memory", [&](const JSONValue & v) { metrics.insert({{"query_memory", loadPerformanceMetric(v.getObject(), 10, 2000)}}); }},
        {"query_bytes_read",
         [&](const JSONValue & v) { metrics.insert({{"query_bytes_read", loadPerformanceMetric(v.getObject(), 10, 2000)}}); }},
        {"flush_log_wait_time", [&](const JSONValue & v) { flush_log_wait_time = v.getUInt(); }},
        {"time_to_run", [&](const JSONValue & v) { time_to_run = v.getUInt32(); }},
        {"fuzz_floating_points", [&](const JSONValue & v) { fuzz_floating_points = v.getBool(); }},
        {"test_with_fill", [&](const JSONValue & v) { test_with_fill = v.getBool(); }},
        {"use_dump_table_oracle", [&](const JSONValue & v) { use_dump_table_oracle = v.getUInt32(); }},
        {"compare_success_results", [&](const JSONValue & v) { compare_success_results = v.getBool(); }},
        {"allow_infinite_tables", [&](const JSONValue & v) { allow_infinite_tables = v.getBool(); }},
        {"compare_explains", [&](const JSONValue & v) { compare_explains = v.getBool(); }},
        {"allow_hardcoded_inserts", [&](const JSONValue & v) { allow_hardcoded_inserts = v.getBool(); }},
        {"allow_async_requests", [&](const JSONValue & v) { allow_async_requests = v.getBool(); }},
        {"allow_memory_tables", [&](const JSONValue & v) { allow_memory_tables = v.getBool(); }},
        {"allow_client_restarts", [&](const JSONValue & v) { allow_client_restarts = v.getBool(); }},
        {"set_smt_disk", [&](const JSONValue & v) { set_smt_disk = v.getBool(); }},
        {"has_distributed_cache", [&](const JSONValue & v) { has_distributed_cache = v.getBool(); }},
        {"emit_restore_plans", [&](const JSONValue & v) { emit_restore_plans = v.getBool(); }},
        {"allow_query_oracles", [&](const JSONValue & v) { allow_query_oracles = v.getBool(); }},
        {"allow_health_check", [&](const JSONValue & v) { allow_health_check = v.getBool(); }},
        {"enable_compatibility_settings", [&](const JSONValue & v) { enable_compatibility_settings = v.getBool(); }},
        {"max_reconnection_attempts",
         [&](const JSONValue & v)
         { max_reconnection_attempts = std::max(UINT32_C(1), v.getUInt32()); }},
        {"time_to_sleep_between_reconnects",
         [&](const JSONValue & v)
         { time_to_sleep_between_reconnects = std::max(UINT32_C(1000), v.getUInt32()); }},
        {"enable_fault_injection_settings", [&](const JSONValue & v) { enable_fault_injection_settings = v.getBool(); }},
        {"enable_force_settings", [&](const JSONValue & v) { enable_force_settings = v.getBool(); }},
        {"enable_time_settings", [&](const JSONValue & v) { enable_time_settings = v.getBool(); }},
        {"enable_overflow_settings", [&](const JSONValue & v) { enable_overflow_settings = v.getBool(); }},
        {"enable_memory_settings", [&](const JSONValue & v) { enable_memory_settings = v.getBool(); }},
        {"enable_sync_settings", [&](const JSONValue & v) { enable_sync_settings = v.getBool(); }},
        {"enable_backups", [&](const JSONValue & v) { enable_backups = v.getBool(); }},
        {"enable_renames", [&](const JSONValue & v) { enable_renames = v.getBool(); }},
        {"enable_failpoints", [&](const JSONValue & v) { enable_failpoints = v.getBool(); }},
        {"enable_http_client", [&](const JSONValue & v) { enable_http_client = v.getBool(); }},
        {"dolor_spark_tables", [&](const JSONValue & v) { dolor_spark_tables = v.getBool(); }},
        {"allow_nasty_identifiers", [&](const JSONValue & v) { allow_nasty_identifiers = v.getBool(); }},
        {"random_limited_values", [&](const JSONValue & v) { random_limited_values = v.getBool(); }},
        {"truncate_output", [&](const JSONValue & v) { truncate_output = v.getBool(); }},
        {"allow_transactions", [&](const JSONValue & v) { allow_transactions = v.getBool(); }},
        {"clickhouse", [&](const JSONValue & v) { clickhouse_server = loadServerCredentials(v.getObject(), "clickhouse", 9004, 9005); }},
        {"mysql", [&](const JSONValue & v) { mysql_server = loadServerCredentials(v.getObject(), "mysql", 3306, 3306); }},
        {"postgresql", [&](const JSONValue & v) { postgresql_server = loadServerCredentials(v.getObject(), "postgresql", 5432); }},
        {"sqlite", [&](const JSONValue & v) { sqlite_server = loadServerCredentials(v.getObject(), "sqlite", 0); }},
        {"mongodb", [&](const JSONValue & v) { mongodb_server = loadServerCredentials(v.getObject(), "mongodb", 27017); }},
        {"redis", [&](const JSONValue & v) { redis_server = loadServerCredentials(v.getObject(), "redis", 6379); }},
        {"minio", [&](const JSONValue & v) { minio_server = loadServerCredentials(v.getObject(), "minio", 9000); }},
        {"http", [&](const JSONValue & v) { http_server = loadServerCredentials(v.getObject(), "http", 80); }},
        {"azurite", [&](const JSONValue & v) { azurite_server = loadServerCredentials(v.getObject(), "azurite", 0); }},
        {"kafka", [&](const JSONValue & v) { kafka_server = loadServerCredentials(v.getObject(), "kafka", 19092); }},
        {"nats", [&](const JSONValue & v) { nats_server = loadServerCredentials(v.getObject(), "nats", 4444); }},
        {"rabbitmq", [&](const JSONValue & v) { rabbitmq_server = loadServerCredentials(v.getObject(), "rabbitmq", 5672); }},
        {"dolor", [&](const JSONValue & v) { dolor_server = loadServerCredentials(v.getObject(), "dolor", 8080); }},
        {"remote_servers", [&](const JSONValue & v) { remote_servers = v.getStrings(); }},
        {"remote_secure_servers", [&](const JSONValue & v) { remote_secure_servers = v.getStrings(); }},
        {"http_servers", [&](const JSONValue & v) { http_servers = v.getStrings(); }},
        {"https_servers", [&](const JSONValue & v) { https_servers = v.getStrings(); }},
        {"arrow_flight_servers", [&](const JSONValue & v) { arrow_flight_servers = v.getStrings(); }},
        {"hot_settings", [&](const JSONValue & v) { hot_settings = v.getStrings(); }},
        {"disallowed_settings", [&](const JSONValue & v) { disallowed_settings = v.getStrings(); }},
        {"hot_table_settings", [&](const JSONValue & v) { hot_table_settings = v.getStrings(); }},
        {"hot_formats", [&](const JSONValue & v) { hot_formats = v.getStrings(); }},
        {"disabled_types", parseDisabledOptions(type_mask, type_entries)},
        {"disabled_engines", parseDisabledOptions(engine_mask, engine_entries)},
        {"disallowed_error_codes", parseErrorCodes(disallowed_error_codes)},
        {"oracle_ignore_error_codes", parseErrorCodes(oracle_ignore_error_codes)}};

    for (const auto [key, value] : object.getObject())
    {
        const String & nkey = String(key);

        if (!configEntries.contains(nkey))
        {
            throw DB::Exception(DB::ErrorCodes::BUZZHOUSE, "Unknown BuzzHouse option: {}", nkey);
        }
        configEntries.at(nkey)(JSONValue{nkey, value});
    }
    if (min_insert_rows > max_insert_rows)
    {
        throw DB::Exception(
            DB::ErrorCodes::BUZZHOUSE,
            "min_insert_rows value ({}) is higher than max_insert_rows value ({})",
            min_insert_rows,
            max_insert_rows);
    }
    if (min_nested_rows > max_nested_rows)
    {
        throw DB::Exception(
            DB::ErrorCodes::BUZZHOUSE,
            "min_nested_rows value ({}) is higher than max_nested_rows value ({})",
            min_nested_rows,
            max_nested_rows);
    }
    if (min_string_length > max_string_length)
    {
        throw DB::Exception(
            DB::ErrorCodes::BUZZHOUSE,
            "min_string_length value ({}) is higher than max_string_length value ({})",
            min_string_length,
            max_string_length);
    }
    if (max_columns == 0)
    {
        throw DB::Exception(DB::ErrorCodes::BUZZHOUSE, "max_columns must be at least 1");
    }
    if (deterministic_prob > 100)
    {
        throw DB::Exception(DB::ErrorCodes::BUZZHOUSE, "Deterministic table probability must be 100 at most");
    }
    for (const auto & entry : std::views::values(metrics))
    {
        measure_performance |= entry.enabled;
    }
    if (!read_log)
    {
        outf = std::ofstream(log_path, std::ios::out | std::ios::trunc);
        if (emit_restore_plans)
        {
            restore_plan_log.open(log_path.string() + ".restore.jsonl", std::ios::out | std::ios::trunc);
            if (!restore_plan_log)
                throw DB::Exception(DB::ErrorCodes::BUZZHOUSE, "Cannot open the restore plan log next to {}", log_path.string());
        }
    }
}

void FuzzConfig::logRestorePlan(const RandomGenerator & rg, const SQLBase & obj, SQLObject sobject)
{
    if (!restore_plan_log.is_open() || sobject != SQLObject::TABLE || !obj.isMergeTreeFamily())
        return;

    /// Read the original seed without advancing the query generator.
    const uint64_t current_restore_plan_index = restore_plan_index;
    ++restore_plan_index;
    writeRestorePlan(restore_plan_log, rg.getSeed() + current_restore_plan_index);
    restore_plan_log.flush();
    if (!restore_plan_log)
        throw DB::Exception(DB::ErrorCodes::BUZZHOUSE_ORACLE, "Cannot write restore plan");
}

bool FuzzConfig::processServerQuery(const bool outlog, const String & query)
{
    bool res = true;
    bool caught_exception = false;

    try
    {
        if (outlog)
        {
            outf << query << std::endl;
        }
        res &= this->cb->processTextAsSingleQuery(query);
    }
    catch (const std::exception &)
    {
        LOG_ERROR(log, "Error on processing query '{}': {}\n", query, DB::getCurrentExceptionMessage(false));
        res = false;
        caught_exception = true;
    }
    if (!res)
    {
        if (!caught_exception)
            LOG_ERROR(log, "Unknown error on processing query '{}'\n", query);
        if (!this->cb->tryToReconnect(max_reconnection_attempts, time_to_sleep_between_reconnects))
            throw DB::Exception(DB::ErrorCodes::NETWORK_ERROR, "Couldn't not reconnect to the server");
    }
    return res;
}

/// Session settings that make the helper query fail, e.g. `make_distributed_plan` with `extremes`, or change its rows,
/// e.g. a stale query cache entry, a timeout that stops quietly, or no row for `count` over an empty set.
/// `ast_fuzzer_runs` keeps the server-side AST fuzzer from learning the health check markers and planting them in fuzzed queries
const std::vector<std::pair<String, String>> FuzzConfig::helper_query_settings
    = {{"ast_fuzzer_runs", "0"},
       {"extremes", "0"},
       {"limit", "0"},
       {"make_distributed_plan", "0"},
       {"enable_parallel_replicas", "0"},
       {"rewrite_in_to_join", "0"},
       {"use_query_cache", "0"},
       {"discard_query_data", "0"},
       {"empty_result_for_aggregation_by_empty_set", "0"},
       {"timeout_overflow_mode", "'throw'"},
       {"timeout_overflow_mode_leaf", "'throw'"},
       {"max_estimated_execution_time", "0"},
       {"max_execution_time", "10"}, /// The most the CI profile allows
       {"max_execution_time_leaf", "0"},
       {"force_optimize_skip_unused_shards", "0"},
       {"format_tsv_null_representation", "'\\\\N'"},
       {"output_format_tsv_crlf_end_of_line", "0"},
       {"output_format_write_utf8_bom", "0"}};

String FuzzConfig::helperQuery(const String & query, const String & format, const String & settings) const
{
    String res = fmt::format("{} INTO OUTFILE '{}' TRUNCATE FORMAT {} SETTINGS ", query, fuzzer_out_file.generic_string(), format);

    for (size_t i = 0; i < helper_query_settings.size(); i++)
    {
        res += fmt::format("{}{} = {}", i == 0 ? "" : ", ", helper_query_settings[i].first, helper_query_settings[i].second);
    }
    res += fmt::format("{}{};", settings.empty() ? "" : ", ", settings);
    return res;
}

std::vector<std::pair<String, String>> FuzzConfig::changedHelperQuerySettings() const
{
    std::vector<std::pair<String, String>> res;
    const auto & session_settings = cb->getClientSettings();

    for (const auto & [nname, _] : helper_query_settings)
    {
        if (session_settings.isChanged(nname))
        {
            res.emplace_back(nname, DB::convertFieldToString(session_settings.get(nname)));
        }
    }
    return res;
}

std::optional<DB::Strings> FuzzConfig::queryLines(const String & query, const bool outlog, const String & format)
{
    String buf;
    DB::Strings res;

    if (!processServerQuery(outlog, helperQuery(query, format)))
    {
        return std::nullopt;
    }
    std::ifstream infile(fuzzer_out_file, std::ios::in);
    while (std::getline(infile, buf))
    {
        if (!buf.empty() && buf.back() == '\r')
        {
            buf.pop_back();
        }
        if (buf.empty())
        {
            break;
        }
        res.emplace_back(std::move(buf));
        buf.clear();
    }
    return res;
}

String FuzzConfig::queryFirstLine(const String & query, const bool outlog, const String & format)
{
    const std::optional<DB::Strings> lines = queryLines(query, outlog, format);

    return lines.has_value() && !lines->empty() ? lines->front() : "";
}

/// The `"database" = '<database>' AND ` filter of a system table query, nothing for an empty name
static String dbClause(const String & database)
{
    return database.empty() ? "" : (R"("database" = ')" + escapeSQLString(database) + "' AND ");
}

/// Splits a TabSeparated row into `n` fields, the last one takes the rest of the row. Empty when the row has fewer
static DB::Strings splitTabs(const String & row, const size_t n)
{
    DB::Strings res;
    size_t start = 0;

    for (size_t i = 1; i < n; i++)
    {
        const size_t tab = row.find('\t', start);

        if (tab == String::npos)
        {
            return {};
        }
        res.emplace_back(row.substr(start, tab - start));
        start = tab + 1;
    }
    res.emplace_back(row.substr(start));
    return res;
}

template <typename T, typename ParseFunc>
void FuzzConfig::loadServerSettings(std::vector<T> & out, const String & desc, const String & query, ParseFunc parse)
{
    const std::optional<DB::Strings> lines = queryLines(query, false);

    if (lines.has_value())
    {
        out.clear();
        for (const auto & line : lines.value())
        {
            out.push_back(parse(line));
        }
    }
    LOG_INFO(log, "Found {} entries for {}", lines.has_value() ? lines->size() : 0, desc);
}

void FuzzConfig::loadFunctions()
{
    static const String query = R"sql(WITH
args_by_function AS
(
    SELECT
        name,
        min(args_min) AS min_arguments,
        if (max(args_variadic) = 1, NULL, max(args_max)) AS max_arguments,
        max(lambda_syntax) AS lambda_syntax
    FROM
    (
        SELECT
            name,
            syntax_line,
            replaceRegexpOne(syntax_line, '^[^\\(]*\\((.*)\\)[^)]*$', '\\1') AS args_raw,
            match(args_raw, '(\\.\\.\\.|…)') AS args_variadic,
            multiIf(match(trim(args_raw), '^(func|λ)'), 2, 0) AS lambda_syntax,
            replaceRegexpAll(args_raw, '\\[[^\\]]*\\]', '') AS args_required_raw,
            replaceRegexpAll(args_raw, '[\\[\\]]', '') AS args_all_raw,
            if (
                trim(args_required_raw) = '',
                0,
                length(arrayFilter(
                    x -> trim(x) != '' AND NOT match(trim(x), '^(\\.\\.\\.|…)$') AND position(x, '->') = 0,
                    splitByChar(',', args_required_raw)))
            ) AS args_min,
            if (
                args_variadic, NULL,
                if (
                    trim(args_all_raw) = '',
                    0,
                    length(arrayFilter(
                        x -> trim(x) != '' AND NOT match(trim(x), '^(\\.\\.\\.|…)$') AND position(x, '->') = 0,
                        splitByChar(',', args_all_raw)))
                )
            ) AS args_max
        FROM system.functions
        ARRAY JOIN splitByRegexp('\\n+', syntax) AS syntax_line
        WHERE syntax != '' AND match(syntax_line, '\\(.*\\)')
    )
    GROUP BY name
),
params_by_function AS
(
    SELECT
        name,
        min(params_min) AS min_parameters,
        if (max(params_variadic) = 1, NULL, max(params_max)) AS max_parameters
    FROM
    (
        SELECT
            name,
            parameter_line,
            match(parameter_line, '(\\.\\.\\.|…)') AS params_variadic,
            replaceRegexpAll(parameter_line, '\\[[^\\]]*\\]', '') AS params_required_raw,
            replaceRegexpAll(parameter_line, '[\\[\\]]', '') AS params_all_raw,
            if (
                trim(params_required_raw) = '',
                0,
                length(arrayFilter(
                    x -> trim(x) != '' AND NOT match(trim(x), '^(\\.\\.\\.|…)$'),
                    splitByChar(',', params_required_raw)))
            ) AS params_min,
            if (
                params_variadic, NULL,
                if (
                    trim(params_all_raw) = '',
                    0,
                    length(arrayFilter(
                        x -> trim(x) != '' AND NOT match(trim(x), '^(\\.\\.\\.|…)$'),
                        splitByChar(',', params_all_raw)))
                )
            ) AS params_max
        FROM system.functions
        ARRAY JOIN if (parameters = '', [''], splitByRegexp('\\n+', parameters)) AS parameter_line
    )
    GROUP BY name
)
SELECT
    f.name,
    f.is_aggregate,
    f.deterministic,
    multiIf(
        coalesce(a.lambda_syntax, pa.lambda_syntax, 0) = 2, 2,
        coalesce(a.lambda_syntax, pa.lambda_syntax, 0) = 1, 1,
        f.higher_order = 1, 1,
        0) AS lambda_kind,
    coalesce(a.min_arguments, pa.min_arguments, 0),
    coalesce(a.max_arguments, pa.max_arguments),
    coalesce(p.min_parameters, pp.min_parameters, 0),
    coalesce(p.max_parameters, pp.max_parameters)
FROM system.functions AS f
LEFT JOIN args_by_function AS a ON f.name = a.name
LEFT JOIN args_by_function AS pa ON f.alias_to != '' AND f.alias_to = pa.name
LEFT JOIN params_by_function AS p ON f.name = p.name
LEFT JOIN params_by_function AS pp ON f.alias_to != '' AND f.alias_to = pp.name
ORDER BY f.name)sql";

    static const std::unordered_set<String> nulls_clause_funcs = {"any", "anyLast", "first_value", "last_value"};
    static const std::unordered_set<String> common_func_names = {"if", "materialize", "toNullable", "toLowCardinality"};
    static const std::unordered_set<String> two_arg_aggrs
        = {"analysisOfVariance",
           "approx_top_count",
           "approx_top_k",
           "approx_top_sum",
           "argMax",
           "argMin",
           "avgWeighted",
           "boundingRatio",
           "contingency",
           "corr",
           "corrStable",
           "covarPop",
           "covarPopStable",
           "covarSamp",
           "covarSampStable",
           "cramersV",
           "cramersVBiasCorrected",
           "deltaSumTimestamp",
           "exponentialMovingAverage",
           "exponentialTimeDecayedAvg",
           "exponentialTimeDecayedMax",
           "exponentialTimeDecayedSum",
           "groupArrayInsertAt",
           "intervalLengthSum",
           "kolmogorovSmirnovTest",
           "largestTriangleThreeBuckets",
           "mannWhitneyUTest",
           "maxIntersections",
           "maxIntersectionsPosition",
           "meanZTest",
           "medianDeterministic",
           "medianExactWeighted",
           "medianTDigestWeighted",
           "medianTimingWeighted",
           "quantileDeterministic",
           "quantileExactWeighted",
           "quantileExactWeightedInterpolated",
           "quantileInterpolatedWeighted",
           "quantileTDigestWeighted",
           "quantileTimingWeighted",
           "quantilesDeterministic",
           "quantilesExactWeighted",
           "quantilesExactWeightedInterpolated",
           "quantilesInterpolatedWeighted",
           "rankCorr",
           "regr_avgx",
           "regr_avgy",
           "regr_count",
           "regr_intercept",
           "regr_r2",
           "regr_slope",
           "regr_sxx",
           "regr_sxy",
           "regr_syy",
           "sequenceNextNode",
           "simpleLinearRegression",
           "sparkBar",
           "studentTTest",
           "sumMapFiltered",
           "sumMapFilteredWithOverflow",
           "theilsU",
           "topKWeighted",
           "welchTTest"};

    if (const std::optional<DB::Strings> lines = queryLines(query, false))
    {
        uint64_t found = 0;

        det_funcs.clear();
        nondet_funcs.clear();
        common_funcs.clear();
        det_aggrs.clear();
        simple_det_aggrs.clear();
        nondet_aggrs.clear();
        for (const auto & line : lines.value())
        {
            /// Fields: name, is_aggregate, deterministic, lambda_kind, min_args, max_args, min_params, max_params
            const DB::Strings fields = splitTabs(line, 8);

            if (fields.empty())
            {
                continue;
            }
            const String & name = fields[0];
            const bool is_aggregate = fields[1] == "1";
            const String & det_str = fields[2];
            const String & ho_str = fields[3];
            const String & min_args_str = fields[4];
            const String & max_args_str = fields[5];
            const String & min_params_str = fields[6];
            const String & max_params_str = fields[7];

            found++;

            const bool is_deterministic = (det_str != "0");
            const uint8_t lk_val = (ho_str != "\\N") ? static_cast<uint8_t>(std::stoul(ho_str)) : 0;
            const LambdaKind lambda_kind = lk_val <= 2 ? static_cast<LambdaKind>(lk_val) : LambdaKind::None;
            const uint32_t min_args = min_args_str == "\\N" ? 0 : static_cast<uint32_t>(std::stoul(min_args_str));
            const uint32_t max_args = max_args_str == "\\N" ? ulimited_params : static_cast<uint32_t>(std::stoul(max_args_str));
            const uint32_t min_params = min_params_str == "\\N" ? 0 : static_cast<uint32_t>(std::stoul(min_params_str));
            const uint32_t max_params = max_params_str == "\\N" ? ulimited_params : static_cast<uint32_t>(std::stoul(max_params_str));

            if (is_aggregate)
            {
                const bool snc = nulls_clause_funcs.contains(name);
                uint32_t aggr_min_args = 1;
                uint32_t aggr_max_args = 1;
                if (name == "count")
                {
                    aggr_min_args = 0;
                }
                else if (two_arg_aggrs.contains(name))
                {
                    aggr_min_args = 2;
                    aggr_max_args = 2;
                }
                CHAggregate agg(name, min_params, max_params, aggr_min_args, aggr_max_args, snc);
                if (is_deterministic)
                    det_aggrs.push_back(agg);
                else
                    nondet_aggrs.push_back(agg);
            }
            else
            {
                CHFunction func(name, lambda_kind, min_args, max_args);
                if (common_func_names.contains(name))
                    common_funcs.push_back(func);
                if (is_deterministic)
                    det_funcs.push_back(func);
                else
                    nondet_funcs.push_back(func);
            }
        }

        if (found > 0)
        {
            LOG_INFO(
                log,
                "Loaded {} functions from system.functions: {} det funcs, {} nondet funcs, {} common funcs, {} det aggrs, {} nondet aggrs",
                found,
                det_funcs.size(),
                nondet_funcs.size(),
                common_funcs.size(),
                det_aggrs.size(),
                nondet_aggrs.size());
        }
        else
        {
            LOG_WARNING(log, "No functions loaded from system.functions out of {} found", found);
        }
    }
    else
    {
        LOG_WARNING(log, "Failed to load functions from system.functions, keeping previous catalog");
    }
    static const std::unordered_set<String> simple_aggregate_allowlist = {
        "any",
        "any_respect_nulls",
        "anyLast",
        "anyLast_respect_nulls",
        "min",
        "max",
        "sum",
        "sumWithOverflow",
        "groupBitAnd",
        "groupBitOr",
        "groupBitXor",
        "sumMap",
        "minMap",
        "maxMap",
        "groupArrayArray",
        "groupArrayLastArray",
        "groupUniqArrayArray",
        "groupUniqArrayArrayMap",
        "sumMappedArrays",
        "minMappedArrays",
        "maxMappedArrays",
    };
    simple_det_aggrs.clear();
    for (const auto & agg : det_aggrs)
    {
        if (simple_aggregate_allowlist.contains(agg.fname))
            simple_det_aggrs.push_back(agg);
    }

    if (det_funcs.empty())
    {
        det_funcs.emplace_back("abs", LambdaKind::None, 1, 1);
        det_funcs.emplace_back("plus", LambdaKind::None, 2, 2);
    }
    if (det_aggrs.empty())
        det_aggrs.emplace_back("count", 0, 0, 0, 1, false);
    if (simple_det_aggrs.empty())
        simple_det_aggrs.emplace_back("any", 0, 0, 1, 1, false);
}

void FuzzConfig::loadServerConfigurations(RandomGenerator & rg)
{
    loadServerSettings<String>(this->collations, "collations", R"(SELECT "name" FROM "system"."collations")");
    loadServerSettings<String>(this->in_formats, "input formats", R"(SELECT "name" FROM "system"."formats" WHERE "is_input" = 1)");
    loadServerSettings<String>(this->out_formats, "output formats", R"(SELECT "name" FROM "system"."formats" WHERE "is_output" = 1)");
    loadServerSettings<String>(
        this->in_out_formats,
        "input and output formats",
        R"(SELECT "name" FROM "system"."formats" WHERE "is_input" = 1 AND "is_output" = 1)");
    if (this->in_formats.empty() || this->out_formats.empty() || this->in_out_formats.empty())
    {
        throw DB::Exception(
            DB::ErrorCodes::BUZZHOUSE,
            "No {} formats were loaded from the server; cannot continue fuzzing",
            this->in_formats.empty() ? "input" : (this->out_formats.empty() ? "output" : "input and output"));
    }
    for (const auto & entry : this->hot_formats)
    {
        if (std::ranges::find(this->in_formats, entry) == this->in_formats.end()
            && std::ranges::find(this->out_formats, entry) == this->out_formats.end())
        {
            throw DB::Exception(DB::ErrorCodes::BUZZHOUSE, "Unknown format: {}", entry);
        }
    }
    loadServerSettings<String>(
        this->storage_policies, "storage policies", R"(SELECT DISTINCT "policy_name" FROM "system"."storage_policies")");
    loadServerSettings<String>(this->volumes, "volumes", R"(SELECT DISTINCT "volume_name" FROM "system"."storage_policies")");
    loadServerSettings<String>(
        this->keeper_disks, "keeper disks", R"(SELECT DISTINCT "name" FROM "system"."disks" WHERE metadata_type = 'Keeper')");
    loadServerSettings<DiskInfo>(
        this->disks,
        "disks",
        R"(SELECT "name", "type", "path", "object_storage_type", "metadata_type", "is_encrypted", "cache_path" != '' FROM "system"."disks")",
        [](const String & row) -> DiskInfo
        {
            const DB::Strings f = splitTabs(row, 7);

            if (f.empty())
            {
                throw DB::Exception(DB::ErrorCodes::BUZZHOUSE, "Unexpected system.disks row: {}", row);
            }
            return {f[0], f[1], f[2], f[3], f[4], f[5] == "1", f[6] == "1"};
        });
    loadServerSettings<String>(this->timezones, "timezones", R"(SELECT "time_zone" FROM "system"."time_zones")");
    loadServerSettings<String>(this->clusters, "clusters", R"(SELECT DISTINCT "cluster" FROM "system"."clusters")");
    loadServerSettings<String>(this->caches, "caches", "SHOW FILESYSTEM CACHES");
    if (enable_failpoints)
    {
        /// Only fail points that throw an exception, or fail an operation once, in background work and writes.
        /// Others sleep, pause, abort, wedge a queue entry, change results, or fail every merge with an ordinary code.
        static const DB::Strings allowed_failpoints
            = {"azure_inject_auth_failure_on_request_once",
               "azure_inject_poco_network_error_once",
               "azure_inject_poco_timeout_once",
               "backup_coordination_fail_reading_file_infos",
               "backup_fail_before_removing_lock_file",
               "backup_fail_before_writing_metadata",
               "backup_fail_lock_file_check_after_creation",
               "backup_fail_lock_file_write_after_commit",
               "backup_fail_lock_file_write_after_open",
               "backup_fail_reading_archive_size",
               "backup_fail_while_finalizing_archive",
               "backup_fail_writing_file",
               "backup_metadata_finder_fail_to_track_task",
               "check_table_inject_retryable_zk_error",
               "compact_part_writer_fail_in_add_streams",
               "deduplication_log_fail_durable_drop_sync",
               "delta_lake_commit_fail_before_log_write",
               "delta_lake_write_throw_before_commit",
               "disk_object_storage_fail_precommit_metadata_transaction",
               "drop_table_fail_after_metadata_drop",
               "drop_table_fail_before_metadata_drop",
               "file_cache_slru_downgrade_fail_before_finalize",
               "iceberg_mutation_lose_metadata_commit_request",
               "iceberg_mutation_lose_metadata_commit_response",
               "iceberg_writes_cleanup",
               "iceberg_writes_lose_statistics_write_response",
               "keepermap_fail_drop_data",
               "local_directory_sync_fail",
               "local_object_storage_network_error_during_remove",
               "merge_task_throw_while_preparing_next_column",
               "merge_tree_load_part_io_error",
               "merge_tree_refresh_parts_throw_once",
               "merge_tree_sequential_source_throw_in_constructor",
               "mt_alter_readonly_throw_in_start_background_workers",
               "mt_alter_settings_throw_before_metadata_commit",
               "mt_alter_throw_after_mutation_registered",
               "mt_alter_throw_in_durable_rollback",
               "mt_alter_throw_in_start_mutation",
               "mt_background_jobs_assignee_throw_after_task_created",
               "mt_drop_selected_ttl_merge_once",
               "mt_fail_selected_merge_before_start_once",
               "mt_skip_scheduling_merge_once",
               "mt_throw_after_mutation_commit",
               "mt_throw_after_renaming_empty_parts",
               "object_storage_queue_fail_commit_after_success",
               "object_storage_queue_fail_commit_once",
               "object_storage_queue_fail_delete",
               "object_storage_queue_fail_in_the_middle_of_file",
               "object_storage_queue_fail_register_once",
               "object_storage_queue_fail_tags_fetch",
               "plain_object_storage_copy_fail_on_file_move",
               "plain_object_storage_copy_temp_source_file_fail_on_file_move",
               "plain_object_storage_copy_temp_target_file_fail_on_file_move",
               "plain_object_storage_fail_after_copy_on_file_move",
               "plain_object_storage_fail_on_finalize",
               "plain_object_storage_write_fail_on_directory_create",
               "plain_object_storage_write_fail_on_directory_move",
               "refresh_mv_fail_znodes_read",
               "replicated_merge_tree_commit_zk_fail_after_op",
               "replicated_merge_tree_commit_zk_fail_when_recovering_from_hw_fault",
               "replicated_merge_tree_insert_quorum_fail_0",
               "rest_catalog_lose_request_response",
               "restore_part_inject_no_space_error",
               "rocksdb_rename_throw_filesystem_error",
               "s3_read_buffer_throw_expired_token",
               "s3_send_request_throw_expired_token",
               "serialization_spill_reserve_more_refused",
               "smt_insert_fake_hardware_error",
               "stripe_log_sink_write_fallpoint",
               "unique_key_merge_throw_before_publish",
               "wide_part_writer_fail_in_add_streams",
               "write_through_cache_fail"};
        /// A build without one of them rejects its `SYSTEM ENABLE FAILPOINT`, which is harmless
        DB::Strings shuffled = allowed_failpoints;

        std::shuffle(shuffled.begin(), shuffled.end(), rg.generator);
        shuffled.resize(rg.randomInt<size_t>(1, 6));
        this->failpoints = std::move(shuffled);
    }
    loadServerSettings<String>(this->tokenizers, "tokenizers", R"(SELECT "name" FROM "system"."tokenizers")");
    /// `system.tokenizers` lists `japanese` also when the server has no dictionary for it, and then every use of it fails
    if (std::ranges::find(this->tokenizers, "japanese") != this->tokenizers.end()
        && !processServerQuery(false, helperQuery(R"(SELECT tokens('日本語', 'japanese'))")))
    {
        std::erase(this->tokenizers, "japanese");
        LOG_INFO(log, "Not using the japanese tokenizer: the server cannot load its dictionary");
    }
    loadFunctions();
}

String FuzzConfig::getConnectionHostAndPort(const bool secure) const
{
    return fmt::format("{}:{}", this->host, secure ? this->secure_port : this->port);
}

String FuzzConfig::getHTTPURL(const bool secure) const
{
    return fmt::format("http{}://{}:{}", secure ? "s" : "", this->host, secure ? this->http_secure_port : this->http_port);
}

void FuzzConfig::loadSystemTables(std::vector<SystemTable> & tables)
{
    String current_schema;
    String current_table;
    DB::Strings next_cols;
    static constexpr std::array<std::string_view, 3> infinite_prefixes{"numbers", "zeros", "primes"};
    const auto flush_table = [&]()
    {
        if (!next_cols.empty() && current_table != "stack_trace"
            && (allow_infinite_tables
                || std::ranges::none_of(infinite_prefixes, [&](std::string_view p) { return current_table.starts_with(p); })))
        {
            tables.emplace_back(SystemTable(current_schema, current_table, next_cols));
        }
        next_cols.clear();
    };

    tables.clear();
    if (const std::optional<DB::Strings> lines = queryLines(
            "SELECT c.database, c.table, c.name from system.columns c WHERE c.database IN ('system', 'INFORMATION_SCHEMA', "
            "'information_schema')",
            false))
    {
        for (const auto & line : lines.value())
        {
            const DB::Strings fields = splitTabs(line, 3);

            if (fields.empty())
            {
                throw DB::Exception(DB::ErrorCodes::BUZZHOUSE, "Unexpected system.columns row: {}", line);
            }
            if (fields[0] != current_schema || fields[1] != current_table)
            {
                flush_table();
                current_schema = fields[0];
                current_table = fields[1];
            }
            next_cols.emplace_back(fields[2]);
        }
        /// Emit the last table group that was never flushed by the loop
        flush_table();
    }
}

bool FuzzConfig::tableHasPartitions(const bool detached, const String & database, const String & table)
{
    const String res = queryFirstLine(
        fmt::format(
            R"(SELECT count() FROM "system"."{}" WHERE {}"table" = '{}' AND "partition_id" != 'all')",
            detached ? "detached_parts" : "parts",
            dbClause(database),
            escapeSQLString(table)),
        true);

    return !res.empty() && res[0] != '0';
}

bool FuzzConfig::systemTableHasRow(const String & table, const std::vector<std::pair<String, String>> & filters)
{
    String where;

    for (const auto & [column, value] : filters)
    {
        where += fmt::format(R"({}"{}" = '{}')", where.empty() ? " WHERE " : " AND ", column, escapeSQLString(value));
    }
    return queryFirstLine(fmt::format(R"(SELECT count() FROM "system"."{}"{})", table, where), true) != "0";
}

String FuzzConfig::getRandomMutation(const uint64_t rand_val)
{
    /// The system.mutations table doesn't support sampling, so pick up a random part with a window function
    return queryFirstLine(
        fmt::format(
            "SELECT z.y FROM (SELECT (row_number() OVER () - 1) AS x, \"mutation_id\" AS y FROM \"system\".\"mutations\") as z "
            "WHERE z.x = (SELECT {} % max2(count(), 1) FROM \"system\".\"mutations\")",
            rand_val),
        false);
}

String FuzzConfig::getRandomIcebergHistoryValue(const String & property)
{
    /// Can't use sampling here either
    const String res
        = queryFirstLine(fmt::format(R"(SELECT {} FROM "system"."iceberg_history" ORDER BY rand() LIMIT 1)", property), false);

    /// Empty history (e.g. a table with no snapshots yet). Return the DEFAULT keyword so a
    /// `SET iceberg_snapshot_id/iceberg_timestamp_ms = DEFAULT` resets the pin and clears its
    /// `changed` flag, instead of pinning the never-valid -1 snapshot and poisoning the session.
    return res.empty() ? "DEFAULT" : res;
}

String FuzzConfig::getRandomFileSystemCacheValue()
{
    /// Can't use sampling here either. Only the distributed cache servers' caches, which require an overcommit policy:
    /// a disk cache keeps no owners across restarts (FILECACHE_ACCESS_DENIED), and may be too small for temporary data
    return queryFirstLine(
        R"(SELECT "cache_name" FROM "system"."filesystem_cache_settings" WHERE "cache_policy" ILIKE '%OVERCOMMIT%' ORDER BY rand() LIMIT 1)",
        false);
}

String FuzzConfig::getRandomFuzzedPartName(const uint64_t rand_val)
{
    static const DB::Strings fuzzedPartNames = {"all_1_1_0", "all_0_0_0", "20000101_1_1_0", "invalid_part"};

    return fuzzedPartNames[rand_val % fuzzedPartNames.size()];
}

String FuzzConfig::getRandomFuzzedPartitionValue(const uint64_t rand_val)
{
    static const DB::Strings fuzzedPartitionValues
        = {"tuple()", "0", "-1", "202101", "20000101", "'x'", "(202101, 'x')", "(0, 'a', NULL)"};

    return fuzzedPartitionValues[rand_val % fuzzedPartitionValues.size()];
}

String FuzzConfig::getRandomFuzzedPartitionId(const uint64_t rand_val)
{
    static const DB::Strings fuzzedPartitionIds
        = {"all", "0", "202101", "20000101", "5-7", "8a4f3b2c1d0e9f8a7b6c5d4e3f2a1b0c", "invalid partition", ""};

    return fuzzedPartitionIds[rand_val % fuzzedPartitionIds.size()];
}

String FuzzConfig::tableGetRandomPartitionOrPart(
    const uint64_t rand_val, const bool detached, const bool partition, const String & database, const String & table)
{
    const String & detached_tbl = detached ? "detached_parts" : "parts";
    const String db_clause = dbClause(database);

    /// The system.parts table doesn't support sampling, so pick up a random part with a window function
    return queryFirstLine(
        fmt::format(
            "SELECT z.y FROM (SELECT (row_number() OVER () - 1) AS x, \"{}\" AS y FROM \"system\".\"{}\" WHERE {}\"table\" = '{}' AND "
            "\"partition_id\" != 'all') AS z WHERE z.x = (SELECT {} % max2(count(), 1) FROM \"system\".\"{}\" WHERE "
            "{}\"table\" = '{}')",
            partition ? "partition_id" : "name",
            detached_tbl,
            db_clause,
            escapeSQLString(table),
            rand_val,
            detached_tbl,
            db_clause,
            escapeSQLString(table)),
        true);
}

/// The value of `key` in a random row of the table, as a literal for `PARTITION <expr>`
String FuzzConfig::tableGetRandomKeyValue(const String & database, const String & table, const String & key)
{
    /// The Values format writes the row as a parenthesized tuple of SQL literals
    return queryFirstLine(
        fmt::format("SELECT {} FROM {}.{} ORDER BY rand() LIMIT 1", key, DB::backQuote(database), DB::backQuote(table)), true, "Values");
}

String FuzzConfig::tableGetRandomPartitionValue(const uint64_t rand_val, const String & database, const String & table)
{
    const String db_clause = dbClause(database);
    /// base64-encode the partition value so raw bytes survive the TabSeparated OUTFILE unescaped.
    const String encoded = queryFirstLine(
        fmt::format(
            "SELECT base64Encode(z.y) FROM (SELECT (row_number() OVER () - 1) AS x, \"partition\" AS y FROM \"system\".\"parts\" "
            "WHERE {}\"table\" = '{}' AND \"partition_id\" != 'all') AS z WHERE z.x = (SELECT {} % max2(count(), 1) FROM "
            "\"system\".\"parts\" WHERE {}\"table\" = '{}' AND \"partition_id\" != 'all')",
            db_clause,
            escapeSQLString(table),
            rand_val,
            db_clause,
            escapeSQLString(table)),
        true);
    String res = encoded.empty() ? "" : DB::base64Decode(encoded);

    /// Only emit values re-parseable as a bare `PARTITION <expr>`: the quoted tuple form
    /// `(202101, 'x')` or a bare integer. Unquoted single-column string keys fall back to PARTITION ID.
    const bool is_tuple = res.size() > 1 && res.front() == '(' && res.back() == ')';
    bool is_integer = !res.empty();
    for (size_t i = (!res.empty() && res.front() == '-') ? 1 : 0; is_integer && i < res.size(); i++)
    {
        is_integer &= res[i] >= '0' && res[i] <= '9';
    }
    is_integer &= !(res.size() == 1 && res.front() == '-'); /// reject a lone "-"
    if (!is_tuple && !is_integer)
    {
        res.clear();
    }
    return res;
}

uint32_t FuzzConfig::tableCountSystemRows(const String & system_table, const String & database, const String & table)
{
    const String res = queryFirstLine(
        fmt::format(
            R"(SELECT count() FROM "system"."{}" WHERE {}"table" = '{}')", system_table, dbClause(database), escapeSQLString(table)),
        false);

    return res.empty() ? 0 : static_cast<uint32_t>(std::stoul(res));
}

String
FuzzConfig::tableGetRandomSystemName(const uint64_t rand_val, const String & system_table, const String & database, const String & table)
{
    const String db_clause = dbClause(database);

    /// These system tables don't support sampling, so pick a random row with a window function
    return queryFirstLine(
        fmt::format(
            "SELECT z.y FROM (SELECT (row_number() OVER () - 1) AS x, \"name\" AS y FROM \"system\".\"{}\" WHERE "
            "{} \"table\" = '{}') AS z WHERE z.x = (SELECT {} % max2(count(), 1) FROM \"system\".\"{}\" WHERE "
            "{} \"table\" = '{}')",
            system_table,
            db_clause,
            escapeSQLString(table),
            rand_val,
            system_table,
            db_clause,
            escapeSQLString(table)),
        false);
}

uint32_t FuzzConfig::tableCountIndexes(const String & database, const String & table)
{
    return tableCountSystemRows("data_skipping_indices", database, table);
}

String FuzzConfig::tableGetRandomIndex(const uint64_t rand_val, const String & database, const String & table)
{
    return tableGetRandomSystemName(rand_val, "data_skipping_indices", database, table);
}

uint32_t FuzzConfig::tableCountProjections(const String & database, const String & table)
{
    return tableCountSystemRows("projections", database, table);
}

String FuzzConfig::tableGetRandomProjection(const uint64_t rand_val, const String & database, const String & table)
{
    return tableGetRandomSystemName(rand_val, "projections", database, table);
}

uint32_t FuzzConfig::tableCountConstraints(const String & database, const String & table)
{
    return tableCountSystemRows("constraints", database, table);
}

String FuzzConfig::tableGetRandomConstraint(const uint64_t rand_val, const String & database, const String & table)
{
    return tableGetRandomSystemName(rand_val, "constraints", database, table);
}

String FuzzConfig::pickFormat(RandomGenerator & rg, const DB::Strings & formats) const
{
    if (!this->hot_formats.empty() && rg.nextSmallNumber() < 4)
    {
        DB::Strings hot;

        std::ranges::copy_if(
            this->hot_formats, std::back_inserter(hot), [&](const String & f) { return std::ranges::find(formats, f) != formats.end(); });
        if (!hot.empty())
        {
            return rg.pickRandomly(hot);
        }
    }
    return rg.pickRandomly(formats);
}

String FuzzConfig::getRandomDistributedCacheServer(const uint64_t rand_val)
{
    return queryFirstLine(
        fmt::format(
            "SELECT \"distributed_cache_server\" FROM \"system\".\"distributed_cache_registry\" ORDER BY "
            "\"distributed_cache_server\" LIMIT 1 OFFSET {} % max2((SELECT count() FROM \"system\".\"distributed_cache_registry\"), 1)",
            rand_val),
        false);
}

void FuzzConfig::validateClickHouseHealth()
{
    /// A replica with `always_fetch_merged_part` never merges and fails each assigned merge with `NO_REPLICA_HAS_PART` until another
    /// replica has the merged part, forever when it is the only one. Only the last clause, `SETTINGS`, sets it; the last assignment wins.
    /// Quoted strings and names are removed first, since their text can look like that clause or an assignment
    static const String always_fetch_merged_part_on
        = R"(arrayElement(extractAll(extract(replaceRegexpAll("engine_full", '\'(?:[^\'\\\\]|\\\\.)*\'|`(?:[^`\\\\]|\\\\.)*`', ''), )"
          R"('.* SETTINGS (.*)'), '(?:^|, )(always_fetch_merged_part = [^ ,]+)'), -1) )"
          R"(IN ('always_fetch_merged_part = 1', 'always_fetch_merged_part = true'))";
    static const String always_fetch_merged_part_table
        = R"(("database", "table") IN (SELECT "database", "name" FROM "system"."tables" WHERE )" + always_fetch_merged_part_on + ")";
    /// `part_log` keeps the name a table had at the time of the event, so a table with a UUID is matched by it, which `RENAME` and
    /// `EXCHANGE` keep
    static const String always_fetch_merged_part_logged_table = R"(if(empty("table_uuid"), )" + always_fetch_merged_part_table
        + R"(, "table_uuid" IN (SELECT "uuid" FROM "system"."tables" WHERE )" + always_fetch_merged_part_on + "))";
    /// Errors caused by the data, not the server, e.g. a mutation stuck on `MODIFY COLUMN` to a non-Nullable type
    /// over NULLs retries forever. `CANNOT_PARSE_*`, `CANNOT_CONVERT_TYPE`, out of range, `CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN`,
    /// `CANNOT_READ_ARRAY_FROM_TEXT` (`MODIFY COLUMN` from `String` to `Array`), `NO_COMMON_TYPE`,
    /// which a comparison of a number with a non-constant `String` throws only when it runs, and `ILLEGAL_DIVISION`:
    /// an index not built on insert (`materialize_skip_indexes_on_insert`, `exclude_materialize_skip_indexes_on_insert`)
    /// is built by the merges, which fail on every retry when its expression divides by a value of the part,
    /// e.g. `modulo(365, c1)` over a row with `c1 = 0`, and `TABLE_SIZE_LIMIT_EXCEEDED`: while a table is over a
    /// `max_table_size_*` limit, it refuses every merge or mutation whose new part is larger than the parts it replaces.
    /// A function in such an expression fails the same way on a value of the part: `CANNOT_COMPILE_REGEXP` (a non-constant pattern),
    /// `UNKNOWN_ELEMENT_OF_ENUM` (`MODIFY COLUMN` to an `Enum` without the value) and `throwIf`
    static const String data_conversion_errors
        = "(6, 25, 26, 27, 38, 41, 70, 72, 130, 153, 321, 349, 376, 386, 395, 407, 427, 441, 467, 675, 676, 691, 1016)";
    /// `TYPE_MISMATCH` thrown by a cast to `JSON`, `Array`, `Map`, `Tuple` or `QBit`, in any function: a value in a `Variant` or `Dynamic`
    /// column has a type that cannot be cast to it. Other functions throw it for a mutation that should have been refused, e.g. `equals`
    /// of a `Nullable(Int8)` column and `'2024-01-01'`
    static const String cast_type_mismatch
        = R"('^Code: 53[.] DB::Exception: )"
          R"((CAST AS|Unsupported types to CAST AS|Cast to .+ can be performed only from) .*while executing.*FUNCTION')";
    /// Data errors only when a function throws them, because reading a truncated or corrupted part throws them too:
    /// `ATTEMPT_TO_READ_AFTER_EOF` (`MODIFY COLUMN` from `String` to a number over ''), `ARGUMENT_OUT_OF_BOUND` (`range`, a seek),
    /// `INCORRECT_DATA` (to `JSON`, `base64Decode`), `TOO_LARGE_ARRAY_SIZE` (`arrayResize`, array offsets),
    /// `TOO_LARGE_STRING_SIZE` (`repeat`, `MODIFY COLUMN` to a shorter `FixedString`, string sizes)
    /// and `SIZES_OF_ARRAYS_DONT_MATCH` (`arrayMap`, `arrayZip`, `Nested` offsets).
    /// Also `ILLEGAL_TYPE_OF_ARGUMENT`: a value in a `Variant` or `Dynamic` column has a type that the function does not take
    static const String data_function_errors = "(32, 43, 69, 117, 128, 131, 190)";
    /// A codec in `TTL ... RECOMPRESS`, in `default_compression_codec` or on a `Dynamic` or `JSON` column meets the data types only when a
    /// part is written. With `allow_suspicious_codecs`, one that does not fit them, or `SZ3` later in a chain, fails every merge and mutation
    static const String codec_type_mismatch
        = R"('^Code: (36|270|431)[.] DB::Exception: ()"
          R"(Codec [^ ]+ (is not applicable for|is only applicable for|cannot be applied to column|is lossy and can only be applied to) |)"
          R"(The SZ3 codec compresses whole [0-9]+-byte floating-point values|)"
          R"(T64 codec (is not supported for specified type|doesn.t support compression without information about column type)|)"
          R"(Cannot compress with ALP codec, data size [0-9]+ is not aligned to)')";
    /// The same errors in a replicated mutation or merge, which records them in its queue entry too. The code is only in the text.
    /// `FAULT_INJECTED` comes from the fail points BuzzHouse enables, and `MEMORY_LIMIT_EXCEEDED` with `fault injected`
    /// from `memory_tracker_fault_probability`, which the task retries
    static const String unexpected_queue_error = "\"last_exception\" != '' AND NOT startsWith(\"last_exception\", 'Code: 710.') AND "
                                                 "NOT (startsWith(\"last_exception\", 'Code: 241.') AND \"last_exception\" LIKE '%fault injected%') AND "
                                                 "NOT (\"type\" IN ('MUTATE_PART', 'MERGE_PARTS') AND "
                                                 "toUInt32OrZero(extract(\"last_exception\", '^Code: ([0-9]+)[.]')) IN "
        + data_conversion_errors + ") "
        + R"(AND NOT ("type" IN ('MUTATE_PART', 'MERGE_PARTS') AND toUInt32OrZero(extract("last_exception", '^Code: ([0-9]+)[.]')) IN )"
        + data_function_errors + " AND \"last_exception\" LIKE '%while executing%FUNCTION%') "
        + R"(AND NOT match("last_exception", )" + cast_type_mismatch + ") "
        /// A replicated CLEANUP merge assigned while `allow_experimental_replacing_merge_with_cleanup` was on
        /// fails on every retry once the setting is turned off, which BuzzHouse does with `ALTER ... MODIFY SETTING`
        + R"(AND NOT (startsWith("last_exception", 'Code: 344.') AND "last_exception" LIKE '%merges with CLEANUP are not allowed%'))"
        /// A Keeper interruption fails the tasks until the session is back, and a replica that never reconnects fails check 6.
        /// `fault_probability_before_part_commit` and `fault_probability_after_part_commit` inject one into each part commit
        + R"( AND NOT (startsWith("last_exception", 'Code: 999.') AND )"
          R"(match("last_exception", 'Coordination error: (Connection loss|Session expired|Operation timeout)|)"
          R"(Fault injected [(](before|after) part commit[)]')))"
        + R"( AND NOT ("type" = 'MERGE_PARTS' AND startsWith("last_exception", 'Code: 234.') AND )" + always_fetch_merged_part_table + ")"
        + R"( AND NOT match("last_exception", )" + codec_type_mismatch + ")"
        /// Temporary data only in a filesystem cache fails the tasks while the cache has no space for the temporary file
        + R"( AND NOT (startsWith("last_exception", 'Code: 243.') AND )"
          R"("last_exception" LIKE '%Failed to reserve % bytes for temporary file: reason cannot evict enough space %'))";
    /// Temporary data only in the distributed cache fails merges while no cache server is registered, e.g. after a restart,
    /// and temporary data only in a filesystem cache (`temporary_data_in_cache` without `tmp_policy`) fails them while the cache
    /// has no space for the temporary file.
    /// A merge or mutation cancelled by `SYSTEM STOP MERGES`, `KILL MUTATION`, `TRUNCATE` or a partition operation is retried, not failed
    static const String unexpected_part_error = "exception != '' AND error NOT IN (236, 710) AND error NOT IN " + data_conversion_errors
        + " AND NOT (error IN " + data_function_errors + " AND exception LIKE '%while executing%FUNCTION%')"
        + " AND NOT match(exception, " + cast_type_mismatch + ")"
        + " AND NOT (error = 241 AND exception LIKE '%fault injected%')"
        /// A merge or mutation that fetches its result logs the Keeper faults injected into its part commit
        + " AND NOT (error = 999 AND match(exception, 'Fault injected [(](before|after) part commit[)]'))"
        + " AND NOT (error = 900 AND exception LIKE '%no server is available%')"
        + " AND NOT (error = 243 AND exception LIKE '%Failed to reserve % bytes for temporary file: reason cannot evict enough space %')"
        + " AND NOT (error = 234 AND event_type = 'MergeParts' AND " + always_fetch_merged_part_logged_table + ")"
        + " AND NOT match(exception, " + codec_type_mismatch + ")"
        + " AND NOT (error = 344 AND exception LIKE '%merges with CLEANUP are not allowed%')";
    /// `SYSTEM RESTORE DATABASE REPLICA` on a healthy database with tables fails on its replica's `digest` node, which is expected.
    /// So does the refresh of a view without APPEND into a replicated table whose Keeper path has no `{uuid}`: it creates a copy
    /// of the target at the same path. `SharedMergeTree` reports the path of the table instead of the replica.
    /// In a `Replicated` database, the `CREATE OR REPLACE TABLE` of the copy logs the error too.
    /// `SYSTEM WAIT VIEW` repeats that error as `REFRESH_FAILED`.
    /// So does a `RESTORE` that creates a replicated database or table at the Keeper path stored in its backup while the
    /// original still holds it, e.g. after a `RENAME`. In a `Replicated` database, the internal `CREATE` logs the error first, without
    /// the `RESTORE` context, so it is matched by the query id, which it shares with the `RESTORE`.
    /// So does an `ATTACH TABLE` after a Keeper interruption: Keeper keeps the `is_active` node of the old session until it times out.
    /// `SYSTEM RESTART REPLICA` retries this, and only its final failure counts, since that leaves the table detached
    static const String expected_replica_already_exists
        = "msg NOT ILIKE '%/digest%already exists and contains unexpected value%'"
          " AND NOT ((msg ILIKE '%Replica /%/replicas/% already exists.%'"
          " OR msg ILIKE '%Table with ZooKeeper path % already exists%') AND ("
          "(msg ILIKE '%(comment: refresh of %' AND (message ILIKE '%(in query: (create target table))%'"
          " OR message ILIKE '%(in query: %CREATE OR REPLACE TABLE %'))"
          " OR (msg ILIKE '%Refresh failed%' AND position(msg, '(REFRESH_FAILED)') > 0)))"
          " AND NOT (msg ILIKE '%already exists%: While creating database %' OR msg ILIKE '%already exists: While creating table %')"
          " AND NOT (message ILIKE '%(in query: /* ddl_entry=%' AND \"query_id\" IN (SELECT \"query_id\" FROM \"system\".\"text_log\""
          " WHERE event_time >= now() - toIntervalSecond(60) AND level <= 'Information'"
          " AND splitByString('(in query: ', message)[1] ILIKE '%already exists: While creating table %'))"
          " AND NOT (msg ILIKE '%There already is an active replica with this replica path %'"
          " AND message NOT ILIKE '%(in query: %SYSTEM RESTART REPLICA%')";

    if (processServerQuery(
            false,
            helperQuery(fmt::format(
                "SELECT x FROM ("
                "(SELECT count() x, 1 y FROM \"system\".\"detached_parts\" WHERE startsWith(\"name\", 'broken'))"
                " UNION ALL "
                "(SELECT ifNull(sum(\"lost_part_count\"), 0) x, 2 y FROM \"system\".\"replicas\")"
                " UNION ALL "
                /// One pass over text_log for all pattern-based checks (3, 8, 10, 11, 12, 13): arrayZip + arrayJoin emits one row per pattern.
                /// Check 8 reads text_log a second time, to find the query ids of `RESTORE`
                "(SELECT t.1 x, t.2 y FROM ("
                "SELECT arrayJoin(arrayZip("
                /// The code names only: words such as "logical error" also appear in ProfileEvent descriptions and other messages
                "[countIf(position(msg, concat('POTENTIALLY','_BROKEN','_DATA','_PART')) > 0),"
                " countIf(position(msg, concat('REPLICA','_ALREADY','_EXISTS')) > 0 AND {}),"
                /// Also the server's own words for a bug under another code or none: "logical error" with a capital L (the descriptions
                /// have it in lowercase), `INSECURE_PATH` in a part fetch between our replicas and `UNEXPECTED_ZOOKEEPER_ERROR` in an insert commit
                " countIf(multiSearchAny(msg, [concat('LOGICAL','_ERROR'), concat('Logical',' error'),"
                " concat('malicious replica',' or logical error'), concat('Unexpected logical error',' while adding block')])),"
                /// A corrupted compressed block header is reported as `TOO_LARGE_SIZE_COMPRESSED`, but so is a block too large to write,
                /// which is not corruption, so match the text of the former
                " countIf(multiSearchAny(msg, [concat('CORRUPTED','_DATA'), concat('Most likely',' corrupted data')])),"
                " countIf(position(msg, concat('CHECKSUM','_DOESNT','_MATCH')) > 0),"
                /// A merge or mutation result that differs from another replica. Its code is `CHECKSUM_DOESNT_MATCH`, or, when Keeper has the full
                /// checksums of an old server, `BAD_SIZE_OF_FILE_IN_DATA_PART`, `NO_FILE_IN_DATA_PART` or `UNEXPECTED_FILE_IN_DATA_PART`.
                /// The descriptions of the ProfileEvents have the same words, but with "data" in lowercase
                " countIf(multiSearchAny(msg, [concat('Data after merge',' is not byte-identical'),"
                " concat('Data after mutation',' is not byte-identical')]))],"
                "[toUInt64(3),toUInt64(8),toUInt64(10),toUInt64(11),toUInt64(12),toUInt64(13)])) AS t"
                /// Match the server's own words: it echoes the statement at Debug/Trace and quotes it after `(in query:`.
                " FROM (SELECT splitByString(' in scope ', splitByString('(query: ', splitByString('(in query: ', message)[1])[1])[1] AS msg, message, \"query_id\""
                " FROM \"system\".\"text_log\""
                " WHERE event_time >= now() - toIntervalSecond(60) AND level <= 'Information')) tlog)"
                " UNION ALL "
                "(SELECT count() x, 4 y FROM clusterAllReplicas(default, \"system\".\"clusters\")"
                " WHERE is_shared_catalog_cluster = true AND is_local = true AND recovery_time > 10000)"
                " UNION ALL "
                /// Aggregated like every other check: unaggregated it emits one row per replica and shifts all later checks.
                "(SELECT greatest(sum(\"value\"), 0)::UInt64 x, 5 y FROM clusterAllReplicas(default, \"system\".\"metrics\") WHERE \"name\" = "
                "'SharedCatalogDropDetachLocalTablesErrors')"
                " UNION ALL "
                /// A Keeper outage or `SYSTEM RECONNECT ZOOKEEPER` makes replicas readonly until they reconnect, which they
                /// retry at least every 10 seconds, so only a replica readonly for minutes is stuck
                "(SELECT count() x, 6 y FROM clusterAllReplicas(default, \"system\".\"replicas\")"
                " WHERE readonly_start_time < now() - toIntervalSecond(180))"
                " UNION ALL "
                "(SELECT count() x, 7 y FROM (SELECT part_name FROM clusterAllReplicas(default, \"system\".\"part_log\")"
                " WHERE {} AND event_time > (now() - toIntervalSecond(60))"
                " GROUP BY part_name HAVING count() > 10) tx)"
                " UNION ALL "
                "(SELECT count() x, 9 y FROM \"system\".\"replication_queue\" WHERE {})"
                " UNION ALL "
                "(SELECT count() x, 14 y FROM \"system\".\"replication_queue\""
                " WHERE {} AND \"num_tries\" > 5)"
                ") tx ORDER BY y SETTINGS use_query_cache = 0, use_query_condition_cache = 0",
                    expected_replica_already_exists,
                    unexpected_part_error,
                    unexpected_queue_error,
                    unexpected_queue_error))))
    {
        String buf;
        size_t i = 0;
        std::ifstream infile(fuzzer_out_file, std::ios::in);
        static const DB::Strings health_errors
            = {"broken detached part(s)",
               "broken replica(s)",
               "broken data part(s)",
               "shared catalog replica(s) needing recovery",
               "shared catalog drop/detach error(s)",
               "replica(s) readonly for over 3 minutes",
               "part(s) with excessive errors",
               "replica(s) with REPLICA_ALREADY_EXISTS errors",
               "replication queue exception(s)",
               "LOGICAL_ERROR(s) in text_log",
               "CORRUPTED_DATA(s) in text_log",
               "CHECKSUM_DOESNT_MATCH error(s) in text_log",
               "merge(s) or mutation(s) not byte-identical to another replica in text_log",
               "stuck replication queue task(s) (>5 retries)"};
        static const DB::Strings detail_queries = {
            R"(SELECT "database", "table", "name" FROM "system"."detached_parts" WHERE startsWith("name", 'broken') LIMIT 3)",
            R"(SELECT "database", "table", "lost_part_count" FROM "system"."replicas" WHERE "lost_part_count" > 0 LIMIT 3)",
            R"(SELECT "message" FROM "system"."text_log" WHERE event_time >= now() - toIntervalSecond(60) AND level <= 'Information' AND position(splitByString(' in scope ', splitByString('(query: ', splitByString('(in query: ', message)[1])[1])[1], concat('POTENTIALLY', '_BROKEN', '_DATA', '_PART')) > 0 ORDER BY event_time DESC LIMIT 3)",
            "",
            "",
            /// A table stuck shutting down is readonly without any error recorded
            R"(SELECT "database", "table", "readonly_duration", multiIf("is_session_expired", 'Keeper session expired', "zookeeper_exception" != '', "zookeeper_exception", "last_queue_update_exception" != '', "last_queue_update_exception", 'no error recorded, the table may be stuck shutting down') FROM "system"."replicas" WHERE readonly_start_time < now() - toIntervalSecond(180) LIMIT 3)",
            R"(SELECT "database", "table", "part_name", "exception" FROM "system"."part_log" WHERE )" + unexpected_part_error + " AND event_time > (now() - toIntervalSecond(60)) ORDER BY event_time DESC LIMIT 3",
            R"(SELECT "message" FROM (SELECT splitByString(' in scope ', splitByString('(query: ', splitByString('(in query: ', message)[1])[1])[1] AS msg, message, event_time, "query_id" FROM "system"."text_log" WHERE event_time >= now() - toIntervalSecond(60) AND level <= 'Information') WHERE position(msg, concat('REPLICA', '_ALREADY', '_EXISTS')) > 0 AND )"
                + expected_replica_already_exists + " ORDER BY event_time DESC LIMIT 3",
            R"(SELECT "database", "table", "last_exception" FROM "system"."replication_queue" WHERE )" + unexpected_queue_error + " LIMIT 3",
            R"(SELECT "message" FROM "system"."text_log" WHERE event_time >= now() - toIntervalSecond(60) AND level <= 'Information' AND multiSearchAny(splitByString(' in scope ', splitByString('(query: ', splitByString('(in query: ', message)[1])[1])[1], [concat('LOGICAL', '_ERROR'), concat('Logical', ' error'), concat('malicious replica', ' or logical error'), concat('Unexpected logical error', ' while adding block')]) ORDER BY event_time DESC LIMIT 3)",
            R"(SELECT "message" FROM "system"."text_log" WHERE event_time >= now() - toIntervalSecond(60) AND level <= 'Information' AND multiSearchAny(splitByString(' in scope ', splitByString('(query: ', splitByString('(in query: ', message)[1])[1])[1], [concat('CORRUPTED', '_DATA'), concat('Most likely', ' corrupted data')]) ORDER BY event_time DESC LIMIT 3)",
            R"(SELECT "message" FROM "system"."text_log" WHERE event_time >= now() - toIntervalSecond(60) AND level <= 'Information' AND position(splitByString(' in scope ', splitByString('(query: ', splitByString('(in query: ', message)[1])[1])[1], concat('CHECKSUM', '_DOESNT', '_MATCH')) > 0 ORDER BY event_time DESC LIMIT 3)",
            R"(SELECT "message" FROM "system"."text_log" WHERE event_time >= now() - toIntervalSecond(60) AND level <= 'Information' AND multiSearchAny(splitByString(' in scope ', splitByString('(query: ', splitByString('(in query: ', message)[1])[1])[1], [concat('Data after merge', ' is not byte-identical'), concat('Data after mutation', ' is not byte-identical')]) ORDER BY event_time DESC LIMIT 3)",
            R"(SELECT "database", "table", "type", "last_exception", "num_tries" FROM "system"."replication_queue" WHERE )"
                + unexpected_queue_error + " AND num_tries > 5 ORDER BY num_tries DESC LIMIT 3"};

        while (std::getline(infile, buf) && !buf.empty() && i < health_errors.size())
        {
            buf.erase(std::find_if(buf.rbegin(), buf.rend(), [](unsigned char c) { return !std::isspace(c); }).base(), buf.end());
            const uint32_t val = static_cast<uint32_t>(std::stoul(buf));
            if (val != 0)
            {
                String details;
                if (i < detail_queries.size() && !detail_queries[i].empty()
                    && processServerQuery(false, helperQuery(detail_queries[i])))
                {
                    String dbuf;
                    std::ifstream detail_file(fuzzer_out_file, std::ios::in);
                    while (std::getline(detail_file, dbuf))
                    {
                        if (!dbuf.empty())
                            details += "\n  " + dbuf;
                    }
                }
                throw DB::Exception(
                    DB::ErrorCodes::BUZZHOUSE_ORACLE,
                    "ClickHouse health check on {}:{}: found {} {}{}",
                    host,
                    port,
                    val,
                    health_errors[i],
                    details.empty() ? "" : "\nDetails:" + details);
            }
            i++;
            buf.resize(0);
        }
    }

    checkTablesIntegrity("ALL TABLES");
}

void FuzzConfig::checkTablesIntegrity(const String & target)
{
    /// Verify the parts on disk, e.g. after a merge hit by `memory_tracker_fault_probability`. The server rethrows memory
    /// and network errors, a timeout stops quietly, and other failures can be remote disk outages, so only these are damage.
    /// `ReplicatedMergeTree` reports only `looks broken`, and detaches the part as `broken` too. A truncated file reports
    /// `CANNOT_READ_ALL_DATA`, `ATTEMPT_TO_READ_AFTER_EOF` or, for `columns.txt`, `CANNOT_PARSE_INPUT_ASSERTION_FAILED`.
    /// The CI profile caps `max_execution_time` at 10 seconds.
    static const DB::Strings corruption_errors
        = {"CHECKSUM_DOESNT_MATCH",
           "CANNOT_READ_ALL_DATA",
           "ATTEMPT_TO_READ_AFTER_EOF",
           "CANNOT_PARSE_INPUT_ASSERTION_FAILED",
           "CORRUPTED_DATA",
           "BAD_SIZE_OF_FILE_IN_DATA_PART",
           "NO_FILE_IN_DATA_PART",
           "UNEXPECTED_FILE_IN_DATA_PART",
           "UNKNOWN_PART_TYPE",
           "BROKEN_PROJECTION",
           "CANNOT_DECOMPRESS",
           "TOO_LARGE_SIZE_COMPRESSED",
           "UNKNOWN_CODEC",
           "UNKNOWN_FORMAT",
           "looks broken"};
    if (processServerQuery(
            false,
            helperQuery(
                "CHECK " + target,
                "TabSeparated",
                "check_query_single_value_result = 0, max_execution_time = 10, timeout_overflow_mode = 'break'")))
    {
        String buf;
        std::ifstream infile(fuzzer_out_file, std::ios::in);
        while (std::getline(infile, buf))
        {
            /// The last two columns are `is_passed` and `message`, `CHECK ALL TABLES` adds the database and table first
            const size_t message_pos = buf.rfind('\t');
            const size_t passed_pos = (message_pos == String::npos || message_pos == 0) ? String::npos : buf.rfind('\t', message_pos - 1);

            if (passed_pos != String::npos && buf.compare(passed_pos + 1, 2, "0\t") == 0
                && std::ranges::any_of(corruption_errors, [&](const String & code) { return buf.find(code, message_pos) != String::npos; }))
            {
                throw DB::Exception(
                    DB::ErrorCodes::BUZZHOUSE_ORACLE,
                    "ClickHouse health check on {}:{}: CHECK {} found a broken part: {}",
                    host,
                    port,
                    target,
                    buf);
            }
        }
    }
}

void FuzzConfig::checkUniqueKeys()
{
    /// base64, because names with special characters are escaped in TabSeparated.
    /// Without the external databases, because one that is unreachable fails the query
    const std::optional<DB::Strings> tables = queryLines(
        R"(SELECT base64Encode("database"), base64Encode("name"), base64Encode("unique_key") FROM "system"."tables" )"
        R"(WHERE "unique_key" != '' AND NOT "is_temporary" )"
        R"(AND "database" IN (SELECT "name" FROM "system"."databases" WHERE NOT "is_external"))",
        false);

    for (const auto & row : tables.value_or(DB::Strings{}))
    {
        const DB::Strings f = splitTabs(row, 3);
        const String table = DB::backQuote(DB::base64Decode(f[0])) + "." + DB::backQuote(DB::base64Decode(f[1]));
        const String duplicate = queryFirstLine(
            fmt::format(
                "SELECT _partition_id, {0}, count() FROM {1} GROUP BY _partition_id, {0} HAVING count() > 1 LIMIT 1",
                DB::base64Decode(f[2]),
                table),
            false);

        if (!duplicate.empty())
        {
            throw DB::Exception(
                DB::ErrorCodes::BUZZHOUSE_ORACLE,
                "ClickHouse unique key check on {}:{}: table {} has a key more than once in a partition (partition, key, rows): {}",
                host,
                port,
                table,
                duplicate);
        }
    }
}

void FuzzConfig::comparePerformanceResults(const String & oracle_name, PerformanceResult & server, PerformanceResult & peer) const
{
    server.result_strings.clear();
    peer.result_strings.clear();
    server.result_strings.insert(
        {{"query_time", formatReadableTime(static_cast<double>(server.metrics.at("query_time") * 1000000))},
         {"query_memory", formatReadableSizeWithBinarySuffix(static_cast<double>(server.metrics.at("query_memory")))},
         {"query_bytes_read", formatReadableSizeWithBinarySuffix(static_cast<double>(server.metrics.at("query_bytes_read")))}});
    peer.result_strings.insert(
        {{"query_time", formatReadableTime(static_cast<double>(peer.metrics.at("query_time") * 1000000))},
         {"query_memory", formatReadableSizeWithBinarySuffix(static_cast<double>(peer.metrics.at("query_memory")))},
         {"query_bytes_read", formatReadableSizeWithBinarySuffix(static_cast<double>(peer.metrics.at("query_bytes_read")))}});

    if (this->measure_performance)
    {
        for (const auto & [key, val] : metrics)
        {
            if (val.enabled)
            {
                if (val.minimum < server.metrics.at(key)
                    && server.metrics.at(key) > static_cast<uint64_t>(
                           static_cast<double>(peer.metrics.at(key)) * (1 + (static_cast<double>(val.threshold) / 100.0))))
                {
                    throw DB::Exception(
                        DB::ErrorCodes::BUZZHOUSE_ORACLE,
                        "{}: ClickHouse peer server {}: {} was less than the target server: {}",
                        oracle_name,
                        key,
                        peer.result_strings.at(key),
                        server.result_strings.at(key));
                }
            }
        }
    }
    for (const auto & [key, val] : metrics)
    {
        LOG_INFO(
            log, "{}: server {}: {} vs peer {}: {}", oracle_name, key, server.result_strings.at(key), key, peer.result_strings.at(key));
    }
}

}
