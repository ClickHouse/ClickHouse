#include <BridgeHelper/XDBCBridgeHelper.h>
#include <Common/quoteString.h>
#include <Core/NamesAndTypes.h>
#include <DataTypes/DataTypeCustomGeo.h>
#include <DataTypes/TypeTree.h>
#include <IO/WriteHelpers.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int UNKNOWN_TYPE;
}

template <typename T>
Poco::URI XDBCBridgeHelper<T>::createBaseURI() const
{
    Poco::URI uri;
    uri.setHost(bridge_host);
    uri.setPort(static_cast<uint16_t>(bridge_port));
    uri.setScheme("http");
    uri.addQueryParameter("use_connection_pooling", toString(use_connection_pooling));
    return uri;
}

template <typename T>
bool XDBCBridgeHelper<T>::isSchemaAllowed()
{
    auto allowed = is_schema_allowed.load();
    if (!allowed.has_value())
    {
        startBridgeSync();

        auto uri = createBaseURI();
        uri.setPath(SCHEMA_ALLOWED_HANDLER);
        uri.addQueryParameter("version", std::to_string(XDBC_BRIDGE_PROTOCOL_VERSION));
        uri.addQueryParameter("connection_string", getConnectionString());
        uri.addQueryParameter("use_connection_pooling", toString(use_connection_pooling));

        auto buf = BuilderRWBufferFromHTTP(uri)
                       .withConnectionGroup(HTTPConnectionGroupType::STORAGE)
                       .withMethod(Poco::Net::HTTPRequest::HTTP_POST)
                       .withTimeouts(ConnectionTimeouts::getHTTPTimeouts(getContext()->getSettingsRef(), getContext()->getServerSettings()))
                       .withSettings(getContext()->getReadSettings())
                       .create(credentials);

        bool res = false;
        readBoolText(res, *buf);
        allowed = res;
        is_schema_allowed = allowed;
    }

    return *allowed;
}

template <typename T>
IdentifierQuotingStyle XDBCBridgeHelper<T>::getIdentifierQuotingStyle()
{
    auto style = quote_style.load();
    if (!style.has_value())
    {
        startBridgeSync();

        auto uri = createBaseURI();
        uri.setPath(IDENTIFIER_QUOTE_HANDLER);
        uri.addQueryParameter("version", std::to_string(XDBC_BRIDGE_PROTOCOL_VERSION));
        uri.addQueryParameter("connection_string", getConnectionString());
        uri.addQueryParameter("use_connection_pooling", toString(use_connection_pooling));

        auto buf = BuilderRWBufferFromHTTP(uri)
                       .withConnectionGroup(HTTPConnectionGroupType::STORAGE)
                       .withMethod(Poco::Net::HTTPRequest::HTTP_POST)
                       .withTimeouts(ConnectionTimeouts::getHTTPTimeouts(getContext()->getSettingsRef(), getContext()->getServerSettings()))
                       .withSettings(getContext()->getReadSettings())
                       .create(credentials);

        std::string character;
        readStringBinary(character, *buf);
        if (character.length() > 1)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Failed to parse quoting style from '{}' for service {}",
                character, T::serviceAlias());

        if (character.empty())
            style = IdentifierQuotingStyle::Backticks;
        else if (character[0] == '`')
            style = IdentifierQuotingStyle::Backticks;
        else if (character[0] == '"')
            style = IdentifierQuotingStyle::DoubleQuotes;
        else
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Can not map quote identifier '{}' to enum value", character);

        quote_style = style;
    }

    return *style;
}

void ODBCBridgeMixin::checkColumnTypes(const NamesAndTypesList & columns)
{
    /// clickhouse-odbc-bridge parses the types with an older ClickHouse, where `Time` and `Geometry` are aliases of
    /// `Int64` and `String`, so it would exchange the values of such a column in another binary layout.
    for (const auto & column : columns)
    {
        if (anyInTypeTree(*column.type, [](const IDataType & type)
                { return isTime(type) || dynamic_cast<const DataTypeGeometryName *>(type.getCustomName()); }))
            throw Exception(ErrorCodes::UNKNOWN_TYPE, "Type {} of column {} is not supported by the ODBC bridge",
                column.type->getName(), backQuoteIfNeed(column.name));
    }
}

template class XDBCBridgeHelper<ODBCBridgeMixin>;
template class XDBCBridgeHelper<JDBCBridgeMixin>;

}
