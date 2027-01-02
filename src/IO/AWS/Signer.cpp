#include <Common/VectorWithMemoryTracking.h>
#include <IO/AWS/Signer.h>

#if USE_AWS_S3

#include <Common/Hex.h>
#include <Common/NoDumpAllocator.h>
#include <Common/OpenSSLHelpers.h>
#include <Common/StringUtils.h>
#include <IO/SeekableReadBuffer.h>

#include <span>
#include <vector>


namespace DB::AWS
{

const std::string_view EMPTY_PAYLOAD_SHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const std::string_view UNSIGNED_PAYLOAD = "UNSIGNED-PAYLOAD";

namespace
{

using SecretBytes = std::vector<uint8_t, NoDumpAllocator<uint8_t>>; /// STYLE_CHECK_ALLOW_STD_CONTAINERS: what `hmacSHA256` returns

/// These headers are changed by proxies or by the HTTP client itself, so they are left out of the signature.
bool shouldSignHeader(std::string_view name)
{
    return name != "user-agent" && name != "x-amzn-trace-id" && name != "transfer-encoding" && name != "expect";
}

/// Trims the value, joins the lines of a folded value and replaces the runs of spaces with one space.
String canonicalizeHeaderValue(std::string_view value)
{
    String res;
    res.reserve(value.size());

    bool pending_space = false;
    for (char c : value)
    {
        if (c == ' ' || c == '\t' || c == '\r' || c == '\n')
        {
            pending_space = !res.empty();
        }
        else
        {
            if (pending_space)
                res += ' ';
            pending_space = false;
            res += c;
        }
    }
    return res;
}

struct CanonicalHeaders
{
    /// `name:value\n` for every signed header, in the order of the names.
    String headers;
    /// The names separated by semicolons.
    String signed_headers;
};

CanonicalHeaders canonicalizeHeaders(const HTTPHeaders & headers)
{
    CanonicalHeaders res;
    for (const auto & [name, value] : headers)
    {
        if (!shouldSignHeader(name))
            continue;

        res.headers += name;
        res.headers += ':';
        res.headers += canonicalizeHeaderValue(value);
        res.headers += '\n';

        if (!res.signed_headers.empty())
            res.signed_headers += ';';
        res.signed_headers += name;
    }
    return res;
}

String canonicalizeQuery(const HTTPQuery & query)
{
    /// The parameters are ordered by their encoded names, and then by their encoded values.
    VectorWithMemoryTracking<std::pair<String, String>> parameters;
    parameters.reserve(query.size());
    for (const auto & [name, parameter] : query)
    {
        if (parameter.isEncoded())
            parameters.emplace_back(parameter.encoded_name, parameter.encoded_value.value_or(String{}));
        else
            parameters.emplace_back(encodeURIComponent(name), parameter.value ? encodeURIComponent(*parameter.value) : String{});
    }
    std::sort(parameters.begin(), parameters.end());

    String res;
    for (const auto & [name, value] : parameters)
    {
        if (!res.empty())
            res += '&';
        res += name;
        res += '=';
        res += value;
    }
    return res;
}

String sha256Hex(std::string_view data)
{
    unsigned char digest[32];
    encodeSHA256(data, digest);
    return hexString(digest, sizeof(digest));
}

SecretBytes hmac(const SecretBytes & key, const String & data)
{
    return hmacSHA256(std::span<const uint8_t>(key.data(), key.size()), data);
}

struct Scope
{
    String date_time;
    String date;
    /// `20150830/us-east-1/s3/aws4_request`
    String scope;
};

Scope makeScope(const SigningParameters & params)
{
    TimePoint time = params.time ? *params.time : std::chrono::system_clock::now();
    Scope res;
    res.date_time = formatISO8601Basic(time);
    res.date = formatDateBasic(time);
    res.scope = res.date + "/" + params.region + "/" + params.service + (params.google ? "/goog4_request" : "/aws4_request");
    return res;
}

std::string_view getAlgorithm(const SigningParameters & params)
{
    return params.google ? "GOOG4-HMAC-SHA256" : "AWS4-HMAC-SHA256";
}

std::string_view getDateHeader(const SigningParameters & params)
{
    return params.google ? "x-goog-date" : "x-amz-date";
}

String calculateSignature(
    const HTTPRequest & request,
    const Credentials & credentials,
    const SigningParameters & params,
    const Scope & scope,
    const CanonicalHeaders & canonical_headers,
    std::string_view payload_hash)
{
    String canonical_request;
    canonical_request += toString(request.method);
    canonical_request += '\n';
    canonical_request += params.double_encode_path ? encodePath(request.path) : request.path;
    canonical_request += '\n';
    canonical_request += canonicalizeQuery(request.query);
    canonical_request += '\n';
    canonical_request += canonical_headers.headers;
    canonical_request += '\n';
    canonical_request += canonical_headers.signed_headers;
    canonical_request += '\n';
    canonical_request += payload_hash;

    String string_to_sign;
    string_to_sign += getAlgorithm(params);
    string_to_sign += '\n';
    string_to_sign += scope.date_time;
    string_to_sign += '\n';
    string_to_sign += scope.scope;
    string_to_sign += '\n';
    string_to_sign += sha256Hex(canonical_request);

    /// The key is derived from the secret, so it stays out of core dumps as well.
    std::string_view prefix = params.google ? "GOOG4" : "AWS4";
    std::string_view secret = credentials.secret_access_key;
    SecretBytes key;
    key.reserve(prefix.size() + secret.size());
    key.insert(key.end(), prefix.begin(), prefix.end());
    key.insert(key.end(), secret.begin(), secret.end());

    key = hmac(key, scope.date);
    key = hmac(key, params.region);
    key = hmac(key, params.service);
    key = hmac(key, params.google ? "goog4_request" : "aws4_request");
    auto signature = hmac(key, string_to_sign);

    return hexString(signature.data(), signature.size());
}

}

String hashPayload(const HTTPRequest & request)
{
    if (!request.body)
        return String(EMPTY_PAYLOAD_SHA256);

    auto & body = *request.body;
    body.seek(0, SEEK_SET);

    MessageDigest digest(EVP_sha256());
    while (!body.eof())
    {
        digest.update(body.position(), body.available());
        body.position() = body.buffer().end();
    }
    body.seek(0, SEEK_SET);

    unsigned char res[32];
    digest.finalize(res);
    return hexString(res, sizeof(res));
}

bool signRequest(HTTPRequest & request, const Credentials & credentials, const SigningParameters & params)
{
    if (!credentials.isComplete())
        return false;

    const std::string_view content_sha256_header = params.google ? "x-goog-content-sha256" : "x-amz-content-sha256";
    const std::string_view date_header = getDateHeader(params);

    /// The signature of the previous attempt, if the request is being sent again.
    request.headers.erase("authorization");

    /// Always the authority that the request goes to: a previous attempt could have been sent to another one.
    request.headers["host"] = request.getAuthority();

    if (!credentials.session_token.empty())
        request.headers[params.session_token_header] = String(std::string_view(credentials.session_token));

    String payload_hash;
    if (auto it = request.headers.find(content_sha256_header); it != request.headers.end())
        payload_hash = it->second;
    else if (params.sign_payload)
        payload_hash = hashPayload(request);
    else
        payload_hash = UNSIGNED_PAYLOAD;

    if (params.add_content_sha256_header)
        request.headers[String(content_sha256_header)] = payload_hash;

    auto scope = makeScope(params);
    request.headers[String(date_header)] = scope.date_time;

    auto canonical_headers = canonicalizeHeaders(request.headers);
    String signature = calculateSignature(request, credentials, params, scope, canonical_headers, payload_hash);

    String authorization;
    authorization += getAlgorithm(params);
    authorization += " Credential=";
    authorization += credentials.access_key_id;
    authorization += '/';
    authorization += scope.scope;
    authorization += ", SignedHeaders=";
    authorization += canonical_headers.signed_headers;
    authorization += ", Signature=";
    authorization += signature;
    request.headers["authorization"] = std::move(authorization);
    return true;
}

void removeSignature(HTTPRequest & request, const SigningParameters & params)
{
    request.removeHeader("authorization");
    request.removeHeader(getDateHeader(params));
    request.removeHeader(params.session_token_header);
}

void presignRequest(HTTPRequest & request, const Credentials & credentials, const SigningParameters & params, UInt64 expiration_seconds)
{
    if (!credentials.isComplete())
        return;

    const String prefix = params.google ? "X-Goog-" : "X-Amz-";

    request.headers["host"] = request.getAuthority();

    auto scope = makeScope(params);
    auto canonical_headers = canonicalizeHeaders(request.headers);

    request.query[prefix + "Algorithm"] = String(getAlgorithm(params));
    request.query[prefix + "Credential"] = credentials.access_key_id + "/" + scope.scope;
    request.query[prefix + "Date"] = scope.date_time;
    request.query[prefix + "Expires"] = std::to_string(expiration_seconds);
    request.query[prefix + "SignedHeaders"] = canonical_headers.signed_headers;
    if (!credentials.session_token.empty())
        request.query[prefix + "Security-Token"] = String(std::string_view(credentials.session_token));

    std::string_view payload_hash = params.sign_payload ? EMPTY_PAYLOAD_SHA256 : UNSIGNED_PAYLOAD;
    request.query[prefix + "Signature"] = calculateSignature(request, credentials, params, scope, canonical_headers, payload_hash);
}

}

#endif
