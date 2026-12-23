#pragma once

#if USE_YTSAURUS

#include <Common/VectorWithMemoryTracking.h>
#include <Core/Types.h>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <ranges>
#include <Poco/Net/HTTPRequest.h>
#include <optional>

namespace DB
{


struct QueryParameter
{
    String name;
    String value;
};
using QueryParameters = VectorWithMemoryTracking<QueryParameter>;


struct IYTsaurusQuery
{
    [[nodiscard]] virtual String getQueryName() const = 0;
    [[nodiscard]] virtual QueryParameters getQueryParameters() const = 0;
    virtual ~IYTsaurusQuery() = default;
    /// Follows: https://ytsaurus.tech/docs/en/user-guide/proxy/http-reference#http_method
    [[nodiscard]] virtual String getHTTPMethod() const = 0;
    [[nodiscard]] virtual std::string_view getYsonParameters() const { return {}; }
    [[nodiscard]] virtual std::optional<std::string_view> getApiVersion() const { return std::nullopt; }
    virtual bool isHeavyQuery() { return false; }
};

// Follow up: https://ytsaurus.tech/docs/en/api/commands
struct IYTsaurusHeavyQuery : public IYTsaurusQuery
{
    bool isHeavyQuery() override { return true; }
};

// https://ytsaurus.tech/docs/en/api/commands#read_table
struct YTsaurusReadTableQuery : public IYTsaurusHeavyQuery
{
    explicit YTsaurusReadTableQuery(const String & cypress_path_, const std::pair<size_t, size_t>& row_range)
        : cypress_path(fmt::format("{}[#{}:#{}]", cypress_path_, row_range.first, row_range.second))
        {}

    [[nodiscard]] String getQueryName() const override
    {
        return "read_table";
    }

    [[nodiscard]] String getHTTPMethod() const override
    {
        return Poco::Net::HTTPRequest::HTTP_GET;
    }

    [[nodiscard]] QueryParameters getQueryParameters() const override
    {
        return {{.name="path", .value=cypress_path}};
    }
    String cypress_path;
};

// https://ytsaurus.tech/docs/en/api/commands#get
struct YTsaurusGetQuery : public IYTsaurusQuery
{
    explicit YTsaurusGetQuery(const String & cypress_path_) : cypress_path(cypress_path_) {}

    [[nodiscard]] String getQueryName() const override
    {
        return "get";
    }

    [[nodiscard]] String getHTTPMethod() const override
    {
        return Poco::Net::HTTPRequest::HTTP_GET;
    }

    [[nodiscard]] QueryParameters getQueryParameters() const override
    {
        return {{.name="path", .value=cypress_path}};
    }
    String cypress_path;
};

struct YTsaurusGenerateTimestampQuery : public IYTsaurusQuery
{
    [[nodiscard]] String getQueryName() const override { return "generate_timestamp"; }
    [[nodiscard]] String getHTTPMethod() const override { return Poco::Net::HTTPRequest::HTTP_GET; }
    [[nodiscard]] QueryParameters getQueryParameters() const override { return {}; }
};

struct YTsaurusGetTabletInfosQuery : public YTsaurusGetQuery
{
    YTsaurusGetTabletInfosQuery(const String & path, size_t count)
        : YTsaurusGetQuery(path)
        , parameters(fmt::format("{{tablet_indexes=[{}];}}", fmt::join(std::views::iota(size_t{0}, count), ";")))
    {
    }

    [[nodiscard]] std::optional<std::string_view> getApiVersion() const override { return "v4"; }
    [[nodiscard]] std::string_view getYsonParameters() const override { return parameters; }

    [[nodiscard]] String getQueryName() const override { return "get_tablet_infos"; }
    [[nodiscard]] String getHTTPMethod() const override { return Poco::Net::HTTPRequest::HTTP_POST; }

    String parameters;
};

struct YTsaurusSelectRowsOptions
{
    std::optional<UInt64> input_row_limit;
    std::optional<UInt64> output_row_limit;
    std::optional<UInt64> timestamp = std::nullopt;
    String query_suffix{};
    String yson_parameters{};
};

// https://ytsaurus.tech/docs/en/api/commands#select_rows
struct YTsaurusSelectRowsQuery : public IYTsaurusHeavyQuery
{
    YTsaurusSelectRowsQuery(const String & table_path_, const String & columns_str_, const YTsaurusSelectRowsOptions & options_)
        : table_path(table_path_)
        , column_names_str(columns_str_)
        , options(options_)
    {
    }

    [[nodiscard]] String getQueryName() const override
    {
        return "select_rows";
    }

    [[nodiscard]] String getHTTPMethod() const override
    {
        return options.yson_parameters.empty() ? Poco::Net::HTTPRequest::HTTP_GET : Poco::Net::HTTPRequest::HTTP_POST;
    }

    [[nodiscard]] std::string_view getYsonParameters() const override { return options.yson_parameters; }

    [[nodiscard]] String constructQuery() const
    {
        return fmt::format("{} from [{}]{}", column_names_str, table_path, options.query_suffix);
    }

    [[nodiscard]] QueryParameters getQueryParameters() const override
    {
        QueryParameters parameters{
            {.name = "query", .value = constructQuery()},
            {.name = "fail_on_incomplete_result", .value = "true"},
        };
        if (options.timestamp)
            parameters.push_back({.name = "timestamp", .value = std::to_string(*options.timestamp)});
        if (options.input_row_limit)
            parameters.push_back({.name = "input_row_limit", .value = std::to_string(*options.input_row_limit)});
        if (options.output_row_limit)
            parameters.push_back({.name = "output_row_limit", .value = std::to_string(*options.output_row_limit)});
        return parameters;
    }
    String table_path;
    String column_names_str;
    YTsaurusSelectRowsOptions options;
};

// https://ytsaurus.tech/docs/en/api/commands#lookup_rows
struct YTsaurusLookupRows : public IYTsaurusHeavyQuery
{
    explicit YTsaurusLookupRows(const String & cypress_path_) : cypress_path(cypress_path_) {}

    [[nodiscard]] String getQueryName() const override
    {
        return "lookup_rows";
    }

    [[nodiscard]] String getHTTPMethod() const override
    {
        return Poco::Net::HTTPRequest::HTTP_PUT;
    }

    [[nodiscard]] QueryParameters getQueryParameters() const override
    {
        return {{.name="path", .value=cypress_path}};
    }
    String cypress_path;
};


// https://ytsaurus.tech/docs/en/api/commands#start_tx
struct YTsaurusStartTxQuery : public IYTsaurusQuery
{
    explicit YTsaurusStartTxQuery(size_t timeout_) : timeout(timeout_) {}

    [[nodiscard]] String getQueryName() const override
    {
        return "start_tx";
    }

    [[nodiscard]] String getHTTPMethod() const override
    {
        return Poco::Net::HTTPRequest::HTTP_POST;
    }

    [[nodiscard]] QueryParameters getQueryParameters() const override
    {
        return {{.name="timeout", .value=std::to_string(timeout) }};
    }

    size_t timeout;
};

// https://ytsaurus.tech/docs/en/api/commands#commit_tx
struct YTsaurusCommitTxQuery : public IYTsaurusQuery
{
    explicit YTsaurusCommitTxQuery(const String& transaction_id_)
        : transaction_id(transaction_id_)
    {
    }

    [[nodiscard]] String getQueryName() const override
    {
        return "commit_tx";
    }

    [[nodiscard]] String getHTTPMethod() const override
    {
        return Poco::Net::HTTPRequest::HTTP_POST;
    }

    [[nodiscard]] QueryParameters getQueryParameters() const override
    {
        return {{.name="transaction_id", .value=transaction_id}};
    }

    String transaction_id;
};

// https://ytsaurus.tech/docs/en/api/commands#lock
struct YTsaurusLockQuery : public IYTsaurusQuery
{
    explicit YTsaurusLockQuery(const String& path_, const String& transaction_id_)
        : path(path_)
        , transaction_id(transaction_id_) {}

    [[nodiscard]] String getQueryName() const override
    {
        return "lock";
    }

    [[nodiscard]] String getHTTPMethod() const override
    {
        return Poco::Net::HTTPRequest::HTTP_POST;
    }

    [[nodiscard]] QueryParameters getQueryParameters() const override
    {
        return {
            {.name="path", .value=path},
            {.name="transaction_id", .value=transaction_id},
            {.name="mode", .value="snapshot"},
        };
    }

    String path;
    String transaction_id;
};


using YTsaurusQueryPtr = std::shared_ptr<IYTsaurusQuery>;

}
#endif
