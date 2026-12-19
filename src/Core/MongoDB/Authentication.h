#pragma once

#include <base/types.h>

namespace DB::MongoDB
{

class Connection;
struct URI;

/// Authenticates a connection with the credentials of the connection string:
/// `SCRAM-SHA-256` or `SCRAM-SHA-1` (also negotiated when no mechanism is given), `PLAIN` or `MONGODB-X509`.
/// Throws `MONGODB_CANNOT_AUTHENTICATE` if the server rejects the credentials or misbehaves,
/// and `NOT_IMPLEMENTED` for the mechanisms that this client does not have (`GSSAPI`, `MONGODB-AWS`, `MONGODB-OIDC`).
void authenticate(Connection & connection, const URI & uri);

enum class ScramHash : UInt8
{
    SHA1,
    SHA256,
};

/** The client side of the Salted Challenge Response Authentication Mechanism (RFC 5802, RFC 7677),
  * without channel binding.
  *
  * The password must be already prepared for the mechanism, see `prepareScramPassword`.
  */
class ScramClient
{
public:
    /// The nonce is generated, unless it is given (for tests).
    ScramClient(ScramHash hash_, const String & username, const String & prepared_password_, String client_nonce_ = {});

    /// `n,,n=<user>,r=<client nonce>`
    [[nodiscard]] const String & getClientFirstMessage() const { return client_first_message; }

    /// Takes `r=<nonce>,s=<salt>,i=<iterations>`, returns `c=biws,r=<nonce>,p=<proof>`.
    String getClientFinalMessage(std::string_view server_first_message);

    /// Takes `v=<signature>`. The server proves with it that it knows the password too.
    void checkServerFinalMessage(std::string_view server_final_message) const;

private:
    ScramHash hash;
    String prepared_password;
    String client_nonce;
    String client_first_message;
    String server_signature;
};

/// What MongoDB uses as the password of SCRAM:
/// - for SHA-1, the hexadecimal MD5 of `<username>:mongo:<password>`, a leftover of an older mechanism;
/// - for SHA-256, the password prepared with SASLprep.
String prepareScramPassword(ScramHash hash, const String & username, const String & password);

}
