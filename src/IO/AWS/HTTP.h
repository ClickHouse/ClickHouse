#pragma once

#include "config.h"

#if USE_AWS_S3

#include <Common/MapWithMemoryTracking.h>
#include <base/types.h>

#include <map>
#include <memory>
#include <optional>
#include <string_view>
#include <utility>


namespace DB
{
class ReadBuffer;
class SeekableReadBuffer;
}

/** A client of the HTTP APIs of Amazon Web Services and of the services that speak the same protocols
  * (S3-compatible object storages, Glue-compatible catalogs, and so on).
  *
  * It contains only what ClickHouse needs: the Signature Version 4, the sources of credentials,
  * the conventions of error responses and retries. The requests are sent with the HTTP client of ClickHouse.
  */
namespace DB::AWS
{

enum class HTTPMethod : uint8_t
{
    Get,
    Post,
    Delete,
    Put,
    Head,
    Patch,
};

std::string_view toString(HTTPMethod method);

/// The names are in lower case.
using HTTPHeaders = MapWithMemoryTracking<String, String, std::less<>>;

/// A parameter of the query string: the value, not encoded, and maybe the encoded form to send.
struct HTTPQueryParameter
{
    /// Without a value, the parameter is sent as a bare name.
    std::optional<String> value;

    /// The name and the value as they were written in the query string of an endpoint, with the escape sequences
    /// normalized: the parameter is sent and signed in this form. It keeps a plus sign as it is, as the AWS SDK did:
    /// a gateway that decodes the query as a form takes it for a space, and `%2B` would be a plus for it.
    /// Empty if the parameter is encoded with `encodeURIComponent`.
    String encoded_name;
    std::optional<String> encoded_value;

    [[nodiscard]] bool isEncoded() const { return !encoded_name.empty(); }
};

/// The parameters of the query string, not encoded. A parameter without a value is sent as a bare name.
/// A name can repeat, as in `?tenant=a&tenant=b` of an endpoint behind a gateway: all of its values are sent and
/// signed, in the order they were added. The parameters that ClickHouse sets itself are unique, and are set with `operator[]`.
class HTTPQuery
{
public:
    using Container = MultiMapWithMemoryTracking<String, HTTPQueryParameter>;
    using value_type = Container::value_type;
    using const_iterator = Container::const_iterator;
    using node_type = Container::node_type;

    /// The value of the only parameter with this name: it is added if there is none, and the other values are removed.
    std::optional<String> & operator[](const String & name);
    /// Adds one more value of the name, and keeps the ones there are.
    void add(String name, std::optional<String> value);
    /// Adds a parameter as it is written in a query string, such as `a+b=c%2Fd`: it is sent in this form.
    void addEncoded(std::string_view parameter);

    /// The first value of the name. Throws if there is no such parameter.
    [[nodiscard]] const std::optional<String> & at(const String & name) const;
    [[nodiscard]] bool contains(const String & name) const { return parameters.contains(name); }
    /// Removes the first parameter with this name and returns it, or an empty node if there is none.
    node_type extract(const String & name) { return parameters.extract(name); }

    [[nodiscard]] size_t size() const { return parameters.size(); }
    [[nodiscard]] bool empty() const { return parameters.empty(); }
    void clear() { parameters.clear(); }

    [[nodiscard]] const_iterator begin() const { return parameters.begin(); }
    [[nodiscard]] const_iterator end() const { return parameters.end(); }

private:
    Container parameters;
};

/// Percent-encodes every byte except the unreserved characters of RFC 3986: letters, digits, `-`, `.`, `_` and `~`.
/// This is the encoding that the Signature Version 4 prescribes.
String encodeURIComponent(std::string_view value);

/// Encodes every segment of a path with `encodeURIComponent`, and keeps the slashes.
String encodePath(std::string_view path);

/// The reverse of `encodeURIComponent`. A malformed escape sequence is left as is. The plus sign is not a space.
String decodeURIComponent(std::string_view value);

/// Brings a component of a query string that is encoded already to the encoding of `encodeURIComponent`, but keeps
/// the plus sign: the escape sequences of unreserved characters are decoded, the other escape sequences get
/// upper case hex digits, and the other characters that are not unreserved are percent-encoded.
String normalizeEncodedURIComponent(std::string_view value);

/// The host of a URL, or of a host with a port, that a server has sent, such as the endpoint that a redirect names:
/// a name, an IPv4 address, or an IPv6 address in its square brackets. The port is not a part of it.
/// The result is not checked: an invalid text gives an invalid host.
String getHostOfURL(std::string_view url);

/// A label of a host name: letters, digits and hyphens, with a letter or a digit at both ends, 63 characters at most.
/// What becomes a part of the host of an endpoint, such as the name of a region, has to be one: otherwise it could
/// change the place that the request goes to (`eu-west-1@example.org`, `eu-west-1/`).
bool isValidDNSLabel(std::string_view label);

/// A host name that can be sent a request to: labels as above, maybe with the dot of the root at the end,
/// or an IPv6 address in brackets. The host of an endpoint is often built from a setting, and a host can also
/// come from a response of a server: what is not a host name must not get into a URL.
bool isValidHost(std::string_view host);

/// A region can be named as its FIPS variant, `fips-us-gov-west-1` or `us-gov-west-1-fips`, which is not a region
/// of its own: the AWS SDKs take the FIPS endpoint of the region for it, and sign the requests for the region.
/// Returns the region, and whether the name asks for the FIPS endpoint.
std::pair<std::string_view, bool> splitFIPSRegion(std::string_view region);

/// The DNS suffix of the partition of AWS that a region belongs to: `amazonaws.com`, `amazonaws.com.cn`, ...
/// The partitions are told apart by the beginning of the name of the region; a region that is not known
/// is in the commercial partition. A new partition is added here only.
std::string_view getDNSSuffixOfRegion(std::string_view region);

/// The endpoint of a service of AWS in a region by the endpoint rules of the AWS SDKs: the host `glue.us-east-1.amazonaws.com` over HTTPS.
/// The FIPS variant of a region asks for the FIPS endpoint of the region: the host `glue-fips.us-east-1.amazonaws.com`.
/// A region that cannot be a label of a host name is refused with `BAD_ARGUMENTS`.
String getRegionalEndpoint(std::string_view service, std::string_view region_or_fips_variant);

/// The endpoint rules of AWS do not combine a custom endpoint with the FIPS endpoints: the request is not sent
/// to a custom host that may be not one of them. Throws `BAD_ARGUMENTS` if the region is a FIPS variant.
/// `service_title` is for the message, such as `Glue`.
void checkCustomEndpoint(std::string_view service_title, std::string_view endpoint, std::string_view region_or_fips_variant);

struct HTTPRequest
{
    HTTPMethod method = HTTPMethod::Get;

    /// `http` or `https`.
    String scheme = "https";
    /// An IPv6 address is in square brackets.
    String host;
    /// Zero means the default port of the scheme.
    UInt16 port = 0;
    /// Percent-encoded already, begins with a slash. It is sent and signed as it is.
    String path = "/";
    /// Neither the names nor the values are encoded, except the parameters of the endpoint, which are sent as they
    /// were written (see `HTTPQueryParameter`). A parameter without a value, such as the `uploads` of
    /// `POST /key?uploads`, is sent without the equals sign. The parameters are sent in the order of their names.
    HTTPQuery query;

    HTTPHeaders headers;

    /// The body is read from its beginning every time the request is sent: a request that is retried is sent again.
    std::shared_ptr<SeekableReadBuffer> body;
    size_t body_size = 0;

    /// Sets the scheme, the host, the port, the path and the query from a URL such as `https://host:8443/prefix?a=b`.
    void setEndpoint(const String & endpoint);

    void setHeader(std::string_view name, String value);
    [[nodiscard]] bool hasHeader(std::string_view name) const;
    /// An empty string if there is no such header.
    [[nodiscard]] const String & getHeader(std::string_view name) const;
    void removeHeader(std::string_view name);

    void setBody(String data);

    /// Sets `content-length` to the size of the body. A `PUT` or a `POST` without a body gets a zero;
    /// the other requests without a body get no such header.
    void setContentLength();

    /// The host, and the port if it is not the default one of the scheme. This is the value of the `Host` header.
    [[nodiscard]] String getAuthority() const;
    /// The query string as it is sent, with the leading question mark; empty if there are no parameters.
    [[nodiscard]] String getQueryString() const;
    /// The path and the query string.
    [[nodiscard]] String getTarget() const;
    [[nodiscard]] String getURL() const;
};

}

#endif
