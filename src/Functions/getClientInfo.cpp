#include <Columns/ColumnConst.h>
#include <Columns/ColumnString.h>
#include <Common/assert_cast.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/ClientInfo.h>
#include <Interpreters/Context.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace
{

using ClientInfoFieldGetter = String (*)(const ClientInfo &);

String getHost(const std::optional<Poco::Net::SocketAddress> & address)
{
    return address ? address->host().toString() : String{};
}

String getPort(const std::optional<Poco::Net::SocketAddress> & address)
{
    return address ? toString(address->port()) : String{};
}

/// The same names as `system.query_log` publishes for `interface` and `http_method`.
String getInterfaceName(ClientInfo::Interface interface)
{
    const auto type = getReportedClientInterfaceEnum();
    return String(assert_cast<const DataTypeEnum8 &>(*type).getNameForValue(reportedClientInterfaceEnumValue(interface)));
}

String getHTTPMethodName(ClientInfo::HTTPMethod method)
{
    const auto type = getClientHTTPMethodEnum();
    return String(assert_cast<const DataTypeEnum8 &>(*type).getNameForValue(reportedClientHTTPMethodEnumValue(method)));
}

/// The fields are named as the columns of `system.query_log`.
/// Fields that can carry credentials or other private data (HTTP headers, the client certificate, JWT,
/// the request URL with its query string, the quota key) are deliberately not exposed.
constexpr std::pair<std::string_view, ClientInfoFieldGetter> client_info_fields[] =
{
    {"query_id", [](const ClientInfo & info) { return info.current_query_id; }},
    {"user", [](const ClientInfo & info) { return info.current_user; }},
    {"authenticated_user", [](const ClientInfo & info) { return info.authenticated_user; }},
    {"is_initial_query", [](const ClientInfo & info) { return String(info.query_kind == ClientInfo::QueryKind::INITIAL_QUERY ? "1" : "0"); }},
    {"initial_user", [](const ClientInfo & info) { return info.initial_user; }},
    {"initial_query_id", [](const ClientInfo & info) { return info.initial_query_id; }},
    {"address", [](const ClientInfo & info) { return getHost(info.current_address); }},
    {"port", [](const ClientInfo & info) { return getPort(info.current_address); }},
    {"connection_address", [](const ClientInfo & info) { return getHost(info.connection_address); }},
    {"connection_port", [](const ClientInfo & info) { return getPort(info.connection_address); }},
    {"initial_address", [](const ClientInfo & info) { return getHost(info.initial_address); }},
    {"initial_port", [](const ClientInfo & info) { return getPort(info.initial_address); }},
    {"interface", [](const ClientInfo & info) { return getInterfaceName(info.interface); }},
    {"is_secure", [](const ClientInfo & info) { return String(info.is_secure ? "1" : "0"); }},
    {"tls_sni", [](const ClientInfo & info) { return info.tls_sni; }},
    {"os_user", [](const ClientInfo & info) { return info.os_user; }},
    {"client_hostname", [](const ClientInfo & info) { return info.getClientHostName(); }},
    {"client_name", [](const ClientInfo & info) { return info.client_name; }},
    {"client_agent", [](const ClientInfo & info) { return info.client_agent; }},
    {"client_revision", [](const ClientInfo & info) { return toString(info.client_tcp_protocol_version); }},
    {"client_version_major", [](const ClientInfo & info) { return toString(info.client_version_major); }},
    {"client_version_minor", [](const ClientInfo & info) { return toString(info.client_version_minor); }},
    {"client_version_patch", [](const ClientInfo & info) { return toString(info.client_version_patch); }},
    {"script_query_number", [](const ClientInfo & info) { return toString(info.script_query_number); }},
    {"script_line_number", [](const ClientInfo & info) { return toString(info.script_line_number); }},
    {"http_method", [](const ClientInfo & info) { return getHTTPMethodName(info.http_method); }},
    {"http_host", [](const ClientInfo & info) { return info.http_host; }},
    {"http_user_agent", [](const ClientInfo & info) { return info.http_user_agent; }},
    {"http_referer", [](const ClientInfo & info) { return info.http_referer; }},
    {"forwarded_for", [](const ClientInfo & info) { return info.forwarded_for; }},
    {"distributed_depth", [](const ClientInfo & info) { return toString(info.distributed_depth); }},
};

ClientInfoFieldGetter findClientInfoField(std::string_view name)
{
    for (const auto & [field_name, getter] : client_info_fields)
        if (field_name == name)
            return getter;

    String names;
    for (const auto & [field_name, _] : client_info_fields)
    {
        if (!names.empty())
            names += ", ";
        names += field_name;
    }

    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "Unknown field '{}' of function getClientInfo. Supported fields: {}", name, names);
}

/// Returns a field of the `ClientInfo` of the current query as a string.
class FunctionGetClientInfo final : public IFunction
{
public:
    static constexpr auto name = "getClientInfo";

    /// The client info is a property of the query, so take a copy of it here instead of keeping a reference to
    /// the context: a function built while analyzing a subquery can be executed after that context is gone.
    explicit FunctionGetClientInfo(const ContextPtr & context_)
        : client_info(context_->getClientInfo())
        , is_distributed(context_->isDistributed())
    {
    }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {0}; }
    [[nodiscard]] bool isDeterministic() const override { return false; }

    /// The client info differs between the servers of a distributed query (`query_id`, `is_initial_query`,
    /// `distributed_depth`, `address`, ...), so the function must be evaluated on each of them, as `hostName` is,
    /// instead of being folded to a constant on the initiator and sent to the shards as a literal.
    [[nodiscard]] bool isServerConstant() const override { return true; }
    [[nodiscard]] bool isSuitableForConstantFolding() const override { return !is_distributed; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return false; }

    [[nodiscard]] String getSignatureString() const override { return "(const String) -> String"; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        /// Validate the field name during analysis, so that a typo is reported even for an empty result.
        getField(arguments);
        return std::make_shared<DataTypeString>();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        return result_type->createColumnConst(input_rows_count, getField(arguments)(client_info));
    }

private:
    ClientInfoFieldGetter getField(const ColumnsWithTypeAndName & arguments) const
    {
        if (!isString(arguments[0].type))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "The argument of function {} should be a constant string with the name of a field, got {}",
                getName(), arguments[0].type->getName());

        const auto * column = arguments[0].column.get();
        if (!column || !checkAndGetColumnConstStringOrFixedString(column))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                "The argument of function {} should be a constant string with the name of a field", getName());

        return findClientInfoField(column->getDataAt(0));
    }

    const ClientInfo client_info;
    const bool is_distributed;
};

}

REGISTER_FUNCTION(GetClientInfo)
{
    FunctionDocumentation::Description description = R"(
Returns a property of the client that sent the current query, such as its host name or address, as a string.

The field names are the same as the corresponding columns of [`system.query_log`](/reference/system-tables/query_log).
Supported fields:

- `query_id`, `user`, `authenticated_user` — the ID of the current query, the current user, and the user authenticated in the session.
- `is_initial_query` — `1` for an initial query, `0` for a query initiated by another query, such as a part of a distributed query.
- `initial_user`, `initial_query_id`, `initial_address`, `initial_port` — the user, the query ID, and the client address of the initial query.
- `address`, `port` — the client address that was used to make the query.
- `connection_address`, `connection_port` — the address the connection was made from. With a proxy, it is the address of the proxy.
- `interface` — the interface the query came through, such as `TCP` or `HTTP`.
- `is_secure` — `1` if the connection is secure.
- `tls_sni` — the server name requested in the TLS Server Name Indication extension.
- `os_user`, `client_hostname`, `client_name`, `client_agent`, `client_revision`, `client_version_major`, `client_version_minor`, `client_version_patch` — properties of `clickhouse-client` or another native protocol client.
- `script_query_number`, `script_line_number` — the position of the query in a multi-query script run by `clickhouse-client`.
- `http_method`, `http_host`, `http_user_agent`, `http_referer`, `forwarded_for` — properties of the HTTP request.
- `distributed_depth` — how many times the query was forwarded between servers.

Fields that are not applicable to the interface of the query are returned as an empty string or `0`.
Fields that can contain credentials or other private data, such as HTTP headers, are not available.
To read an HTTP header, use [`getClientHTTPHeader`](#getClientHTTPHeader).

In a distributed query, the function is evaluated on each server and returns the values of the query on that server,
the same as in `system.query_log` of that server: for example, `query_id` is the ID of the query on the shard, and `is_initial_query` is `0` there.

A typical use is a column with a default expression that records where the inserted rows came from.

<Note title="Asynchronous inserts">
With [asynchronous inserts](/reference/settings/session-settings/async-insert#async_insert) (`async_insert = 1`, the default), the data is parsed and the default expressions are calculated later, when the buffered data is flushed.
The flush does not keep the properties of the client that sent the data, so most of the fields, such as `client_hostname`, `client_name`, `interface` or `http_user_agent`, are empty or have default values there.
To record them in a default expression, use synchronous inserts (`async_insert = 0`), or send the values in the inserted data.
</Note>
)";
    FunctionDocumentation::Syntax syntax = "getClientInfo(field)";
    FunctionDocumentation::Arguments arguments = {
        {"field", "The name of the field.", {"const String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the value of the field.", {"String"}};
    FunctionDocumentation::Examples examples = {
        {
            "Usage example",
            R"(
SELECT
    getClientInfo('user') AS user,
    getClientInfo('is_initial_query') AS is_initial_query,
    getClientInfo('distributed_depth') AS distributed_depth
            )",
            R"(
┌─user────┬─is_initial_query─┬─distributed_depth─┐
│ default │ 1                │ 0                 │
└─────────┴──────────────────┴───────────────────┘
            )"
        },
        {
            "Record the client host of inserted rows",
            R"(
CREATE TABLE events
(
    message String,
    client_hostname String DEFAULT getClientInfo('client_hostname')
)
ENGINE = MergeTree
ORDER BY tuple();

INSERT INTO events (message) SETTINGS async_insert = 0 VALUES ('hello');
            )",
            ""
        }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 12};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction(FunctionGetClientInfo::name,
        [](ContextPtr context) { return std::make_shared<FunctionGetClientInfo>(context); },
        documentation);
}

}
