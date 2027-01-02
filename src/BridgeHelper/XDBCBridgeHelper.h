#pragma once

#include <IO/ReadHelpers.h>
#include <IO/ReadWriteBufferFromHTTP.h>
#include <Interpreters/Context.h>
#include <Access/Common/AccessType.h>
#include <Parsers/IdentifierQuotingStyle.h>
#include <Poco/Logger.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/URI.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Common/BridgeProtocolVersion.h>
#include <Common/NameResolutionFilter.h>
#include <Common/SecretString.h>
#include <Common/ShellCommand.h>
#include <Common/ShellCommandsHolder.h>
#include <IO/ConnectionTimeouts.h>
#include <base/range.h>
#include <BridgeHelper/IBridgeHelper.h>

namespace DB
{

using URLParams = std::vector<std::pair<std::string, std::string>>; // STYLE_CHECK_ALLOW_STD_CONTAINERS

class NamesAndTypesList;

/// Class for Helpers for XDBC-bridges, provide utility methods, not main request.
class IXDBCBridgeHelper : public IBridgeHelper
{

public:
    explicit IXDBCBridgeHelper(ContextPtr context_) : IBridgeHelper(context_) {}

    [[nodiscard]] virtual URLParams getURLParams(UInt64 max_block_size) const = 0;

    [[nodiscard]] virtual Poco::URI getColumnsInfoURI() const = 0;

    virtual IdentifierQuotingStyle getIdentifierQuotingStyle() = 0;

    virtual bool isSchemaAllowed() = 0;

    /// Throws for a column of a type that the bridge would read or write as another type.
    virtual void checkColumnTypes(const NamesAndTypesList & columns) const = 0;

    [[nodiscard]] virtual String getName() const = 0;
};

using BridgeHelperPtr = std::shared_ptr<IXDBCBridgeHelper>;


template <typename BridgeHelperMixin>
class XDBCBridgeHelper : public IXDBCBridgeHelper
{

public:
    static constexpr auto DEFAULT_PORT = BridgeHelperMixin::DEFAULT_PORT;
    static constexpr auto PING_HANDLER = "/ping";
    static constexpr auto MAIN_HANDLER = "/";
    static constexpr auto COL_INFO_HANDLER = "/columns_info";
    static constexpr auto IDENTIFIER_QUOTE_HANDLER = "/identifier_quote";
    static constexpr auto SCHEMA_ALLOWED_HANDLER = "/schema_allowed";

    XDBCBridgeHelper(
            ContextPtr context_,
            Poco::Timespan http_timeout_,
            const std::string & connection_string_,
            bool use_connection_pooling_)
        : IXDBCBridgeHelper(context_->getGlobalContext())
        , log(getLogger(BridgeHelperMixin::getName() + "BridgeHelper"))
        , connection_string(connection_string_)
        , use_connection_pooling(use_connection_pooling_)
        , http_timeout(http_timeout_)
        , config(context_->getGlobalContext()->getConfigRefSlow())
    {
        bridge_host = config.getString(BridgeHelperMixin::configPrefix() + ".host", DEFAULT_HOST);
        bridge_port = config.getUInt(BridgeHelperMixin::configPrefix() + ".port", DEFAULT_PORT);
        /// The bridge is a part of the server, its address comes from the server configuration.
        NameResolutionFilter::addInternalHost(bridge_host);
    }

protected:
    [[nodiscard]] Poco::URI getPingURI() const override
    {
        auto uri = createBaseURI();
        uri.setPath(PING_HANDLER);
        return uri;
    }


    [[nodiscard]] Poco::URI getMainURI() const override
    {
        auto uri = createBaseURI();
        uri.setPath(MAIN_HANDLER);
        uri.addQueryParameter("version", std::to_string(XDBC_BRIDGE_PROTOCOL_VERSION));
        return uri;
    }


    bool bridgeHandShake() override
    {
        try
        {
            auto buf = BuilderRWBufferFromHTTP(getPingURI())
                           .withConnectionGroup(HTTPConnectionGroupType::STORAGE)
                           .withTimeouts(ConnectionTimeouts::getHTTPTimeouts(getContext()->getSettingsRef(), getContext()->getServerSettings()))
                           .withSettings(getContext()->getReadSettings())
                           .create(credentials);

            return checkString(PING_OK_ANSWER, *buf);
        }
        catch (...) // Ok: bridge is not available
        {
            return false;
        }
    }

    [[nodiscard]] String getConnectionString() const { return String(connection_string); }

    [[nodiscard]] String getName() const override { return BridgeHelperMixin::getName(); }

    void checkColumnTypes(const NamesAndTypesList & columns) const override { BridgeHelperMixin::checkColumnTypes(columns); }

    [[nodiscard]] unsigned getDefaultPort() const override { return DEFAULT_PORT; }

    [[nodiscard]] String serviceAlias() const override { return BridgeHelperMixin::serviceAlias(); }

    /// Same for odbc and jdbc
    [[nodiscard]] String serviceFileName() const override { return "clickhouse-odbc-bridge"; }

    [[nodiscard]] String configPrefix() const override { return BridgeHelperMixin::configPrefix(); }

    [[nodiscard]] Poco::Timespan getHTTPTimeout() const override { return http_timeout; }

    [[nodiscard]] const Poco::Util::AbstractConfiguration & getConfig() const override { return config; }

    [[nodiscard]] LoggerPtr getLog() const override { return log; }

    [[nodiscard]] bool startBridgeManually() const override { return BridgeHelperMixin::startBridgeManually(); }

    [[nodiscard]] Poco::URI createBaseURI() const override;

    void startBridge(std::unique_ptr<ShellCommand> cmd) const override
    {
        ShellCommandsHolder::instance().addCommand(std::move(cmd));
    }


private:
    using Configuration = Poco::Util::AbstractConfiguration;

    LoggerPtr log;
    SecretString connection_string;
    bool use_connection_pooling;
    Poco::Timespan http_timeout;
    std::string bridge_host;
    size_t bridge_port;

    const Configuration & config;

    std::optional<IdentifierQuotingStyle> quote_style;
    std::optional<bool> is_schema_allowed;

    Poco::Net::HTTPBasicCredentials credentials{};

protected:
    [[nodiscard]] Poco::URI getColumnsInfoURI() const override
    {
        auto uri = createBaseURI();
        uri.setPath(COL_INFO_HANDLER);
        uri.addQueryParameter("version", std::to_string(XDBC_BRIDGE_PROTOCOL_VERSION));
        return uri;
    }

    [[nodiscard]] URLParams getURLParams(UInt64 max_block_size) const override
    {
        URLParams result;

        result.emplace_back("connection_string", getConnectionString()); /// already validated
        result.emplace_back("max_block_size", std::to_string(max_block_size));

        return result;
    }

    bool isSchemaAllowed() override;
    IdentifierQuotingStyle getIdentifierQuotingStyle() override;
};


struct JDBCBridgeMixin
{
    static constexpr auto DEFAULT_PORT = 9019;

    static String configPrefix()
    {
        return "jdbc_bridge";
    }

    static String serviceAlias()
    {
        return "clickhouse-jdbc-bridge";
    }

    static String getName()
    {
        return "JDBC";
    }

    static std::optional<AccessTypeObjects::Source> getSourceAccessObject()
    {
        return AccessTypeObjects::Source::JDBC;
    }

    static bool startBridgeManually()
    {
        return true;
    }

    static void checkColumnTypes(const NamesAndTypesList &) {}
};


struct ODBCBridgeMixin
{
    static constexpr auto DEFAULT_PORT = 9018;

    static String configPrefix()
    {
        return "odbc_bridge";
    }

    static String serviceAlias()
    {
        return "clickhouse-odbc-bridge";
    }

    static String getName()
    {
        return "ODBC";
    }

    static std::optional<AccessTypeObjects::Source> getSourceAccessObject()
    {
        return AccessTypeObjects::Source::ODBC;
    }

    static bool startBridgeManually()
    {
        return false;
    }

    static void checkColumnTypes(const NamesAndTypesList & columns);
};

}
