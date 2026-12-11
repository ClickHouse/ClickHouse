#pragma once

#include <Storages/Kafka/Clients/ClientConfig.h>
#include <Common/Logger.h>
#include <base/types.h>

#include <functional>

namespace DB
{

/// The parameters of the OAuth 2.0 client credentials grant (RFC 6749, section 4.4) that gets the token
/// for `SASL/OAUTHBEARER`. They come from the `sasl.oauthbearer.*` and `https.ca.*` properties, with
/// `sasl.oauthbearer.method` set to `oidc`.
struct KafkaOAuthBearerOIDCConfig
{
    /// `sasl.oauthbearer.token.endpoint.url`: an HTTP or HTTPS URL.
    String token_endpoint_url;
    /// `sasl.oauthbearer.client.id` and `sasl.oauthbearer.client.secret`.
    String client_id;
    String client_secret;
    /// `sasl.oauthbearer.scope`: optional.
    String scope;
    /// `https.ca.location`: a file or a directory with the CA certificates that the certificate of the
    /// token endpoint is verified with. `https.ca.pem`: the certificates themselves. When one of them is
    /// set, only these certificates are trusted. When both are empty, the connection is made in the same
    /// way as the other outgoing HTTPS connections of the server.
    String ca_location;
    String ca_pem;
    LoggerPtr log;
};

/// Returns a token provider for `Kafka::SASLOAuthBearerConfig`.
///
/// The provider is thread-safe. It requests a token from the endpoint when it is called for the first
/// time and keeps it until 80% of its lifetime has passed, so that the connections that are made in
/// between do not send a request each. It throws if a token cannot be obtained, which fails the
/// connection attempt that asked for it.
///
/// The host of the endpoint is checked against the remote host filter of the server before every request.
std::function<Kafka::OAuthToken()> createKafkaOIDCTokenProvider(KafkaOAuthBearerOIDCConfig config);

}
