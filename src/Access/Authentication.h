#pragma once

#include <Access/AuthenticationData.h>
#include <Common/Exception.h>
#include <Interpreters/ClientInfo.h>
#include <base/types.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

class Credentials;
class ExternalAuthenticators;
class OneTimePasswordUsageTracker;
class SettingsChanges;

/// TODO: Try to move this checking to Credentials.
struct Authentication
{

    enum class CredentialsCheckResult : UInt8
    {
        Fail,
        NeedSecondFactor,
        Success
    };

    /// Checks the credentials (passwords, readiness, etc.)
    /// If necessary, makes a request to external authenticators and fills in the session settings if they were
    /// returned by the authentication server
    static CredentialsCheckResult areCredentialsValid(
        const Credentials & credentials,
        const AuthenticationData & authentication_method,
        const ExternalAuthenticators & external_authenticators,
        const ClientInfo & client_info,
        SettingsChanges & settings);

    /// Marks the one-time password contained in the credentials as used, enforcing single use
    /// of the codes (RFC 6238, Section 5.2). Returns false if the code has already been used before.
    /// Must be called exactly once after the whole authentication succeeds, so that a failed attempt
    /// (e.g. a wrong password combined with a valid code) cannot consume the code.
    static bool consumeOneTimePassword(
        const Credentials & credentials,
        const String & user_name,
        const AuthenticationData & authentication_method,
        OneTimePasswordUsageTracker & usage_tracker);

    /** The `mysql_native_password` auth response (`MySQLNative41Credentials`) is a hash of the password alone, so it can be
      * verified only against `plaintext_password` and `double_sha1_password` methods, and it cannot carry a one-time password.
      * Accepting it for a user having any method for which this returns true would be wrong in two ways:
      *  - a method with a second factor would be accepted without the one-time password, bypassing it;
      *  - `IAccessStorage::authenticateImpl` fails close for ambiguous credentials: when the same password is accepted by
      *    several methods, the session is limited to the intersection of their `GRANTS` and expires at the earliest of
      *    their `VALID UNTIL`. A `sha256_password`, `scram_sha256_password` or `bcrypt_password` method cannot be matched
      *    by the Native41 response, so it would silently drop out of that combination, and the login would regain
      *    the broader rights or lifetime of the other method.
      * It also returns true for `ldap` and `http` methods: the external system needs the actual password, which the Native41
      * response does not carry. Other externally verified methods cannot be checked with a password, so they do not count.
      */
    static bool mysqlNative41CannotVerify(const AuthenticationData & authentication_method);

    /** The AWS Signature Version 4 (`AWSSignatureV4Credentials`) is derived from the plaintext secret, so it can be verified
      * only against `no_password` and `plaintext_password` methods, and it cannot carry a one-time password.
      * For the same reason as with `mysqlNative41CannotVerify`, the login is rejected if any other method that limits
      * the `GRANTS` or the `VALID UNTIL` returns true here: it could not take part in the combination of the matching methods.
      */
    static bool awsSignatureV4CannotVerify(const AuthenticationData & authentication_method);

    /// Whether this authentication method accepts an empty password, judged by its password hash or by the absence of a password,
    /// with the same checks as a login. Ignores `VALID UNTIL`. Methods verified by an external system (LDAP, HTTP, Kerberos, JWT)
    /// and key- or certificate-based methods do not count, nor do methods with a one-time password, which is a secret on its own.
    static bool acceptsEmptyPassword(const AuthenticationData & authentication_method);

    // A signaling class used to communicate requirements for credentials.
    template <typename CredentialsType>
    class Require : public Exception
    {
    public:
        explicit Require(const String & realm_);
        const String & getRealm() const;

        Require * clone() const override { return new Require(*this); }
        void rethrow() const override { throw *this; } /// NOLINT(bugprone-exception-copy-constructor-throws,cert-err60-cpp)

    private:
        const String realm;
    };
};


template <typename CredentialsType>
Authentication::Require<CredentialsType>::Require(const String & realm_)
    : Exception("Credentials required", ErrorCodes::BAD_ARGUMENTS)
    , realm(realm_)
{
}

template <typename CredentialsType>
const String & Authentication::Require<CredentialsType>::getRealm() const
{
    return realm;
}

}
