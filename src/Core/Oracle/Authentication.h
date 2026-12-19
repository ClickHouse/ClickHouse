#pragma once

#include "config.h"

#if USE_SSL

#include <base/types.h>

#include <string_view>

/** Password authentication of the Oracle Net protocol (`O5LOGON`).
  *
  * The client first sends the user name. The server answers with a session key encrypted with a key
  * derived from the password verifier that it stores for the user, and with the parameters of the verifier:
  *  - the 11g verifier is `SHA1(password || salt)`;
  *  - the 12c verifier is derived from the password with PBKDF2 and SHA-512.
  * The client derives the same key from the password, decrypts the session key of the server, generates
  * its own part of the session key, and sends it back encrypted along with the password encrypted with
  * the combined session key. The server proves that it knows the verifier by returning a value encrypted
  * with the combined session key, so that the authentication is mutual.
  *
  * How the session key is combined does not depend on the verifier, but on the size of its parts:
  * the parts of 48 bytes of the old servers are mixed with MD5, and from the parts of 32 bytes the key
  * is derived with PBKDF2. A server of today does the latter also for a user with the 11g verifier.
  */
namespace DB::Oracle
{

/// What the server sends in the first phase. The values are binary (already decoded from hex).
struct AuthenticationChallenge
{
    UInt32 verifier_type = 0;
    String verifier_data;
    String server_session_key;
    String session_key_derivation_salt;
    UInt64 verifier_iterations = 0;
    UInt64 session_key_derivation_iterations = 0;
};

/// What the client sends in the second phase, in upper case hex as the protocol requires.
struct AuthenticationResponse
{
    String client_session_key;
    String speedy_key;
    String encrypted_password;

    /// The combined session key, not sent anywhere: it is used to verify the response of the server.
    String session_key;
};

AuthenticationResponse computeAuthenticationResponse(const AuthenticationChallenge & challenge, std::string_view password);

/// Checks the proof of the server (the value of `AUTH_SVR_RESPONSE`, binary).
bool verifyServerResponse(std::string_view session_key, std::string_view server_response);

/// Decodes the hex strings that the server sends. Throws if the string is not valid hex.
String decodeHex(std::string_view hex);

}

#endif
