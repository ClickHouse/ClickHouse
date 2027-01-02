#pragma once

#include <base/types.h>

#include <string_view>

namespace DB
{

/// The CA certificates that the HTTPS clients of the server trust (`openSSL.client`), in the PEM format: the ones
/// of `caConfig`, the default ones of the system unless `loadDefaultCAFile` is disabled, or the ones embedded into
/// the binary when the system has none. These are the certificates that `system.certificates` lists.
///
/// This is for the clients that do not use OpenSSL of the server (gRPC, the Rust libraries), which would otherwise
/// verify a server with the certificates they find in the system by themselves: given these instead, they trust
/// exactly what the other HTTPS clients of the server trust. The certificates reloaded by `CertificateReloader`
/// are taken into account.
///
/// Throws if no certificates are trusted; `endpoint_description` names what then cannot be verified.
String trustedClientCACertificates(std::string_view endpoint_description);

}
