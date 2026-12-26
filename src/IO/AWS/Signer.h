#pragma once

#include "config.h"

#if USE_AWS_S3

#include <IO/AWS/Credentials.h>
#include <IO/AWS/DateTime.h>
#include <IO/AWS/HTTP.h>


/// The Signature Version 4: https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_sigv.html
namespace DB::AWS
{

/// The hex-encoded SHA-256 of an empty string: the hash of the payload of a request without a body.
extern const std::string_view EMPTY_PAYLOAD_SHA256;
extern const std::string_view UNSIGNED_PAYLOAD;

struct SigningParameters
{
    String region;
    /// The name of the service in the credential scope: `s3`, `s3express`, `sts`, `glue`, `bedrock`, and so on.
    String service;

    /// S3 expects the canonical path to be the path as it is sent. The other services do not decode the path
    /// before they verify the signature, and for them it has to be percent-encoded once more.
    bool double_encode_path = true;

    /// Sign the SHA-256 of the body. Otherwise the payload is declared as unsigned, which only S3 accepts.
    bool sign_payload = true;

    /// Send the hash of the payload in the `x-amz-content-sha256` header. S3 requires it.
    bool add_content_sha256_header = false;

    /// The header that carries the session token of temporary credentials.
    /// The session credentials of S3 Express One Zone go to `x-amz-s3session-token` instead.
    String session_token_header = "x-amz-security-token";

    /// Google Cloud Storage accepts the same signature under its own names: `GOOG4-HMAC-SHA256`,
    /// `x-goog-date`, `x-goog-content-sha256`, and the key derived from `GOOG4` + secret.
    /// The request has to use the `x-goog-` headers then.
    bool google = false;

    /// The time of the signature. The current time if it is not set.
    std::optional<TimePoint> time;
};

/// Signs the request with the `Authorization` header. Adds the other headers that the signature needs:
/// `host`, the date, the session token and the hash of the payload.
/// Does nothing and returns false if the credentials are empty: the request stays anonymous.
bool signRequest(HTTPRequest & request, const Credentials & credentials, const SigningParameters & params);

/// Removes the headers that `signRequest` has put for the credentials and the time of a signature: `Authorization`,
/// the date and the session token. A request that is sent again is the same object, so the one who has signed it
/// for an attempt calls this before the next one: there can be other credentials then, or none, and the request
/// must not go with what is left of the old signature. The hash of the payload stays: it does not depend on them.
void removeSignature(HTTPRequest & request, const SigningParameters & params);

/// Signs the request with the parameters of the query string, so that its URL alone is enough to make the request
/// for `expiration_seconds` since the time of the signature. The body is not a part of the signature.
void presignRequest(HTTPRequest & request, const Credentials & credentials, const SigningParameters & params, UInt64 expiration_seconds);

/// The hex-encoded SHA-256 of the body of the request. Leaves the body at its beginning.
String hashPayload(const HTTPRequest & request);

}

#endif
