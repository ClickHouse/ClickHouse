#include <Common/Base64.h>

#include <Poco/Base64.h>

namespace DB
{

std::string base64Encode(const std::string & decoded, bool url_encoding, bool no_padding)
{
    int options = (url_encoding ? Poco::BASE64_URL_ENCODING : 0) | (no_padding ? Poco::BASE64_NO_PADDING : 0);
    return Poco::base64Encode(decoded, options);
}

std::string base64Decode(const std::string & encoded, bool url_encoding, bool no_padding)
{
    int options = (url_encoding ? Poco::BASE64_URL_ENCODING : 0) | (no_padding ? Poco::BASE64_NO_PADDING : 0);
    return Poco::base64Decode(encoded, options);
}

}
