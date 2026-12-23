#include <gtest/gtest.h>

#include "config.h"

#if USE_SSL

#include <Access/AccessControl.h>
#include <Access/AccessRights.h>
#include <Access/Authentication.h>
#include <Access/AuthenticationData.h>
#include <Access/Common/OneTimePassword.h>
#include <Access/Credentials.h>
#include <Access/MemoryAccessStorage.h>
#include <Access/User.h>
#include <Interpreters/ClientInfo.h>
#include <Common/Base64.h>
#include <Common/Exception.h>
#include <Common/OpenSSLHelpers.h>

#include <Poco/Net/IPAddress.h>

#include <chrono>
#include <ctime>
#include <span>
#include <vector>

using namespace DB;

namespace DB::ErrorCodes
{
extern const int WRONG_PASSWORD;
}

namespace
{

using Util = AuthenticationData::Util;

const time_t past = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now()) - 86400;

const String salt = "00112233445566778899AABBCCDDEEFF00112233445566778899AABBCCDDEEFF";

AuthenticationData plaintext(const String & password, std::optional<OneTimePasswordSecret> otp = {})
{
    AuthenticationData method(AuthenticationType::PLAINTEXT_PASSWORD);
    method.setPassword(password, std::move(otp), /* validate = */ false);
    return method;
}

AuthenticationData scram(const String & password, const String & method_salt)
{
    AuthenticationData method(AuthenticationType::SCRAM_SHA256_PASSWORD);
    method.setSalt(method_salt);
    method.setPasswordHashBinary(Util::encodeScramSHA256(password, method_salt), std::nullopt, /* validate = */ false);
    return method;
}

AuthenticationData sha256(const String & password)
{
    AuthenticationData method(AuthenticationType::SHA256_PASSWORD);
    method.setPassword(password, std::nullopt, /* validate = */ false);
    return method;
}

/// The credentials that a SCRAM-SHA-256 client sends for `password` after the server sent `server_salt`.
ScramSHA256Credentials clientCredentials(const String & password, const String & server_salt)
{
    const String client_first_bare = "n=,r=clientnonce";
    const String server_first = "r=clientnonceservernonce,s=" + server_salt + ",i=4096";
    const String client_final_without_proof = "c=biws,r=clientnonceservernonce";
    const String auth_message = client_first_bare + "," + server_first + "," + client_final_without_proof;

    const auto salted_password = Util::encodeScramSHA256(password, server_salt);
    const auto client_key = hmacSHA256(salted_password, "Client Key");
    const auto stored_key = encodeSHA256(std::span<const uint8_t>(client_key.data(), client_key.size()));
    const auto client_signature = hmacSHA256(stored_key, auth_message);

    String proof(client_key.size(), 0);
    for (size_t i = 0; i < client_key.size(); ++i)
        proof[i] = static_cast<char>(client_key[i] ^ client_signature[i]);

    return ScramSHA256Credentials("u", base64Encode(proof), auth_message, 4096, server_salt);
}

/// The server-final-message that a SCRAM-SHA-256 client which used `password` expects (RFC 5802, section 3).
String expectedServerFinalMessage(const String & password, const ScramSHA256Credentials & credentials)
{
    const auto salted_password = Util::encodeScramSHA256(password, credentials.getSalt());
    const auto server_key = hmacSHA256(salted_password, "Server Key");
    const auto server_signature = hmacSHA256(server_key, credentials.getAuthMessage());
    return "v=" + base64Encode(String(server_signature.begin(), server_signature.end()));
}

/// Returns 0 if the login succeeds, else the code of the exception.
int tryLogin(std::vector<AuthenticationData> methods, const ScramSHA256Credentials & credentials)
{
    AccessControl access_control;
    MemoryAccessStorage storage("memory", access_control.getChangesNotifier(), /* allow_backup = */ false);
    auto user = std::make_shared<User>();
    user->setName("u");
    user->authentication_methods = std::move(methods);
    storage.insert(user);

    try
    {
        storage.authenticate(
            credentials,
            Poco::Net::IPAddress("192.0.2.1"),
            access_control.getExternalAuthenticators(),
            ClientInfo{},
            /* allow_no_password = */ true,
            /* allow_plaintext_password = */ true);
        return 0;
    }
    catch (const Exception & e)
    {
        return e.code();
    }
}

}

TEST(ScramSHA256Credentials, PlaintextPassword)
{
    EXPECT_EQ(tryLogin({plaintext("p")}, clientCredentials("p", salt)), 0);
    EXPECT_EQ(tryLogin({plaintext("p")}, clientCredentials("wrong", salt)), ErrorCodes::WRONG_PASSWORD);
    /// The proof cannot carry the one-time password.
    EXPECT_EQ(tryLogin({plaintext("p", OneTimePasswordSecret{"JBSWY3DPEHPK3PXP"})}, clientCredentials("p", salt)), ErrorCodes::WRONG_PASSWORD);
}

TEST(ScramSHA256Credentials, ScramPassword)
{
    EXPECT_EQ(tryLogin({scram("p", salt)}, clientCredentials("p", salt)), 0);
    EXPECT_EQ(tryLogin({scram("p", salt)}, clientCredentials("wrong", salt)), ErrorCodes::WRONG_PASSWORD);
}

TEST(ScramSHA256Credentials, MethodThatTheProofCannotCheckNarrowsTheSession)
{
    /// The frontend refuses to run the exchange for this user, but the user can be altered while the client answers.
    auto limited = sha256("p");
    limited.setGrants({AccessRightsElement(AccessType::SELECT, "system", "one")});
    EXPECT_EQ(tryLogin({plaintext("p"), limited}, clientCredentials("p", salt)), ErrorCodes::WRONG_PASSWORD);
    EXPECT_EQ(tryLogin({plaintext("p"), sha256("p")}, clientCredentials("p", salt)), 0);
}

TEST(ScramSHA256Credentials, ExpiredScramPasswordSharedWithPlaintextPassword)
{
    auto expired = scram("p", salt);
    expired.setValidUntil(past);
    EXPECT_EQ(tryLogin({plaintext("p"), expired}, clientCredentials("p", salt)), ErrorCodes::WRONG_PASSWORD);

    auto expired_other_password = scram("q", salt);
    expired_other_password.setValidUntil(past);
    EXPECT_EQ(tryLogin({plaintext("p"), expired_other_password}, clientCredentials("p", salt)), 0);
}

#if USE_LIBPQXX
TEST(ScramSHA256Credentials, PlaintextPasswordNormalizedWithSASLprep)
{
    /// A soft hyphen is mapped to nothing by SASLprep, so libpq derives the proof from "ab".
    const String password = "a\xC2\xAD" "b";
    EXPECT_EQ(tryLogin({plaintext(password)}, clientCredentials("ab", salt)), 0);
    EXPECT_EQ(tryLogin({plaintext(password)}, clientCredentials(password, salt)), 0);
    EXPECT_EQ(tryLogin({plaintext(password)}, clientCredentials("a b", salt)), ErrorCodes::WRONG_PASSWORD);
}
#endif

TEST(ScramSHA256Credentials, PlaintextPasswordWithNulByte)
{
    const String password("pre\0suf", 7);
    EXPECT_EQ(tryLogin({plaintext(password)}, clientCredentials("pre", salt)), ErrorCodes::WRONG_PASSWORD);
    EXPECT_EQ(tryLogin({plaintext(password)}, clientCredentials(password, salt)), 0);
}

TEST(ScramSHA256Credentials, ServerFinalMessageOfRFC7677)
{
    /// The example exchange of RFC 7677, section 3.
    const String rfc_salt = "W22ZaJ0SNY7soEsUEjb6gQ==";
    const String auth_message = "n=user,r=rOprNGfwEbeRWgbNEkqO,"
        "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096,"
        "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0";
    const ScramSHA256Credentials credentials("user", "dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=", auth_message, 4096, rfc_salt);
    const String expected = "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=";

    EXPECT_EQ(Authentication::computeScramServerFinalMessage(credentials, plaintext("pencil")), expected);
    EXPECT_EQ(Authentication::computeScramServerFinalMessage(credentials, scram("pencil", rfc_salt)), expected);
}

TEST(ScramSHA256Credentials, ServerFinalMessage)
{
    const auto credentials = clientCredentials("p", salt);
    const auto expected = expectedServerFinalMessage("p", credentials);
    EXPECT_EQ(Authentication::computeScramServerFinalMessage(credentials, scram("p", salt)), expected);
    EXPECT_EQ(Authentication::computeScramServerFinalMessage(credentials, plaintext("p")), expected);
    EXPECT_NE(expected, expectedServerFinalMessage("q", credentials));
}

#if USE_LIBPQXX
TEST(ScramSHA256Credentials, ServerFinalMessageOfPlaintextPasswordNormalizedWithSASLprep)
{
    /// The signature is derived from the form of the password that the client used.
    const String password = "a\xC2\xAD" "b";
    const auto credentials = clientCredentials("ab", salt);
    const auto expected = expectedServerFinalMessage("ab", credentials);
    EXPECT_NE(expected, expectedServerFinalMessage(password, credentials));
    EXPECT_EQ(Authentication::computeScramServerFinalMessage(credentials, plaintext(password)), expected);
}
#endif

#endif
