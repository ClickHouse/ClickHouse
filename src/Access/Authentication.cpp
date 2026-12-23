#include <Access/Authentication.h>
#include <Access/AuthenticationData.h>
#include <Access/Credentials.h>
#include <Access/ExternalAuthenticators.h>
#include <Access/LDAPClient.h>
#include <Access/GSSAcceptor.h>
#include <Common/Base64.h>
#include <Common/Crypto/X509Certificate.h>
#include <Common/Exception.h>
#include <Common/SSHWrapper.h>
#include <Common/typeid_cast.h>
#include <Common/OpenSSLHelpers.h>
#include <Access/Common/OneTimePassword.h>
#include <Access/OneTimePasswordUsageTracker.h>

#include <base/types.h>
#include "config.h"

#include <algorithm>
#include <memory>
#include <string_view>
#include <Common/StringUtils.h>

#include <openssl/sha.h>

#if USE_LIBPQXX
extern "C"
{
#include <common/saslprep.h>
}
#endif

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace
{
    using Digest = AuthenticationData::Digest;
    using Util = AuthenticationData::Util;

    bool checkPasswordDoubleSHA1MySQL(std::string_view scramble, std::string_view scrambled_password, const Digest & password_double_sha1)
    {
        /// scrambled_password = SHA1(password) XOR SHA1(scramble <concat> SHA1(SHA1(password)))

        constexpr size_t scramble_length = 20;
        constexpr size_t sha1_size = SHA_DIGEST_LENGTH;

        if ((scramble.size() < scramble_length) || (scramble.size() > scramble_length + 1)
            || ((scramble.size() == scramble_length + 1) && (scramble[scramble_length] != 0))
            || (scrambled_password.size() != sha1_size) || (password_double_sha1.size() != sha1_size))
            return false;

        MessageDigest engine(EVP_sha1());
        engine.update(scramble.data(), scramble_length);
        engine.update(password_double_sha1.data(), sha1_size);
        unsigned char digest[sha1_size];
        engine.finalize(digest);

        Digest calculated_password_sha1(sha1_size);
        for (size_t i = 0; i < sha1_size; ++i)
            calculated_password_sha1[i] = static_cast<UInt8>(scrambled_password[i] ^ digest[i]);

        auto calculated_password_double_sha1 = Util::encodeSHA1(calculated_password_sha1);
        return calculated_password_double_sha1 == password_double_sha1;
    }

    bool checkPasswordPlainTextMySQL(std::string_view scramble, std::string_view scrambled_password, const Digest & password_plaintext)
    {
        return checkPasswordDoubleSHA1MySQL(scramble, scrambled_password, Util::encodeDoubleSHA1(password_plaintext));
    }

#if USE_SSH
    bool checkSshSignature(const std::vector<SSHKey> & keys, std::string_view signature, std::string_view original)
    {
        for (const auto & key: keys)
            if (key.isPublic() && key.verifySignature(signature, original))
                return true;
        return false;
    }

    bool hasPublicKey(const std::vector<SSHKey> & keys, const SSHKey & key)
    {
        return std::ranges::find_if(keys, [&](const auto & x) { return key.isEqual(x); }) != keys.end();
    }
#endif

    bool checkKerberosAuthentication(
        const GSSAcceptorContext * gss_acceptor_context,
        const AuthenticationData & authentication_method,
        const ExternalAuthenticators & external_authenticators)
    {
        return authentication_method.getType() == AuthenticationType::KERBEROS
            && external_authenticators.checkKerberosCredentials(authentication_method.getKerberosRealm(), *gss_acceptor_context);
    }

    std::string computeScramSHA256ClientProof(const Digest & salted_password [[maybe_unused]], const std::string& auth_message [[maybe_unused]])
    {
#if USE_SSL
        auto client_key = hmacSHA256(salted_password, "Client Key");
        auto stored_key = encodeSHA256(client_key);
        auto client_signature = hmacSHA256(stored_key, auth_message);

        String client_proof(client_key.size(), 0);
        for (size_t i = 0; i < client_key.size(); ++i)
            client_proof[i] = client_key[i] ^ client_signature[i];

        return base64Encode(client_proof);
#else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Client proof can be computed only with USE_SSL compile flag.");
#endif
    }

    bool scramClientProofMatches(const Digest & salted_password, const ScramSHA256Credentials & scram_sha256_credentials)
    {
        const auto & client_proof = scram_sha256_credentials.getClientProof();
        auto computed_client_proof = computeScramSHA256ClientProof(salted_password, scram_sha256_credentials.getAuthMessage());

        if (computed_client_proof.size() != client_proof.size())
            return false;

        for (size_t i = 0; i < computed_client_proof.size(); ++i)
        {
            if (static_cast<UInt8>(computed_client_proof[i]) != static_cast<UInt8>(client_proof[i]))
                return false;
        }
        return true;
    }

    std::optional<Digest> findPlaintextPasswordScramSaltedPassword(
        const ScramSHA256Credentials & scram_sha256_credentials,
        const AuthenticationData & authentication_method)
    {
        const auto & stored_password = authentication_method.getPasswordHashBinary();
        const std::string_view password(reinterpret_cast<const char *>(stored_password.data()), stored_password.size());
        const auto & salt = scram_sha256_credentials.getSalt();

        auto salted_password = Util::encodeScramSHA256(password, salt);
        if (scramClientProofMatches(salted_password, scram_sha256_credentials))
            return salted_password;

#if USE_LIBPQXX
        /// A PostgreSQL client derives the proof from the password normalized with SASLprep when that succeeds
        /// (libpq: `pg_fe_scram_init`), while the stored password is verbatim. `pg_saslprep` reads a zero-terminated
        /// string, so a password with a NUL byte would be cut at it.
        if (password.find('\0') == std::string_view::npos)
        {
            const String password_str(password);
            char * prepared = nullptr;
            const auto rc = pg_saslprep(password_str.c_str(), &prepared);
            std::unique_ptr<char, decltype(&free)> prepared_holder(prepared, &free);
            if (rc == SASLPREP_SUCCESS && prepared && password != std::string_view(prepared))
            {
                salted_password = Util::encodeScramSHA256(prepared, salt);
                if (scramClientProofMatches(salted_password, scram_sha256_credentials))
                    return salted_password;
            }
        }
#endif

        return std::nullopt;
    }

    /// The salted password of `authentication_method` from which the client proof of `scram_sha256_credentials` was derived,
    /// or nothing if the proof does not match the method.
    std::optional<Digest> findScramSaltedPassword(
        const ScramSHA256Credentials & scram_sha256_credentials,
        const AuthenticationData & authentication_method)
    {
        /// The SCRAM client proof is derived from the password alone, so it cannot carry or verify
        /// a one-time password. Accepting it would let the client skip the second factor.
        /// The PostgreSQL frontend never checks a SCRAM proof against such a method (see `getScramSalt`);
        /// this check keeps the bypass closed for any other producer of SCRAM credentials.
        if (authentication_method.getOneTimePassword())
            return std::nullopt;

        /// Only `scram_sha256_password` stores the salted password, and `plaintext_password` the password itself, which
        /// the client proof can be verified against. Other methods (e.g. `ssh_key`) must not be checked against a SCRAM
        /// client proof: their password hash is empty, and using it as an HMAC key would throw, aborting the whole
        /// authentication instead of letting the next method of the user be tried.
        switch (authentication_method.getType())
        {
            case AuthenticationType::SCRAM_SHA256_PASSWORD:
            {
                const auto & salted_password = authentication_method.getPasswordHashBinary();
                if (salted_password.empty() || !scramClientProofMatches(salted_password, scram_sha256_credentials))
                    return std::nullopt;
                return salted_password;
            }
            case AuthenticationType::PLAINTEXT_PASSWORD:
                return findPlaintextPasswordScramSaltedPassword(scram_sha256_credentials, authentication_method);
            default:
                return std::nullopt;
        }
    }

    bool checkScramSHA256Authentication(
        const ScramSHA256Credentials * scram_sha256_credentials,
        const AuthenticationData & authentication_method)
    {
        return findScramSaltedPassword(*scram_sha256_credentials, authentication_method).has_value();
    }

    bool checkMySQLAuthentication(
        const MySQLNative41Credentials * mysql_credentials,
        const AuthenticationData & authentication_method)
    {
        /// The Native41 auth response is a hash of the password alone, so it cannot carry a one-time password.
        /// Accepting it would let the client skip the second factor. `MySQLHandler` switches such users
        /// to the `Sha256Password` plugin, which transmits the actual password string with the one-time
        /// password appended, verified via the `BasicCredentials` path.
        if (authentication_method.getOneTimePassword())
            return false;

        switch (authentication_method.getType())
        {
            case AuthenticationType::PLAINTEXT_PASSWORD:
                return checkPasswordPlainTextMySQL(
                    mysql_credentials->getScramble(),
                    mysql_credentials->getScrambledPassword(),
                    authentication_method.getPasswordHashBinary());
            case AuthenticationType::DOUBLE_SHA1_PASSWORD:
                return checkPasswordDoubleSHA1MySQL(
                    mysql_credentials->getScramble(),
                    mysql_credentials->getScrambledPassword(),
                    authentication_method.getPasswordHashBinary());
            default:
                return false;
        }
    }

    /// pAssw0rd+123456
    /// For a NO_PASSWORD method the credential may also consist of the one-time password alone.
    std::pair<std::string_view, std::string_view>
    splitOneTimePasswordAndPassword(std::string_view password_with_otp, const AuthenticationData & authentication_method)
    {
        const auto & otp_secret = authentication_method.getOneTimePassword();
        if (!otp_secret)
            return {password_with_otp, ""};

        auto whole_credential_is_otp = [&]() -> std::pair<std::string_view, std::string_view>
        {
            if (authentication_method.getType() == AuthenticationType::NO_PASSWORD)
                return {"", password_with_otp};
            return {password_with_otp, ""};
        };

        auto num_digits = otp_secret->params.num_digits;
        if (password_with_otp.size() <= static_cast<size_t>(num_digits))
            return whole_credential_is_otp();
        size_t separator_pos = password_with_otp.size() - num_digits - 1;
        if (password_with_otp[separator_pos] != '+')
            return whole_credential_is_otp();
        if (!std::ranges::all_of(password_with_otp.substr(separator_pos + 1), isNumericASCII))
            return whole_credential_is_otp();
        return {password_with_otp.substr(0, separator_pos), password_with_otp.substr(separator_pos + 1)};
    }

    /// Verifies a password against a method that is checked locally: by the absence of a password or by the password hash.
    /// Returns nullopt for the other methods.
    std::optional<bool> checkPasswordLocally(std::string_view password, const AuthenticationData & authentication_method)
    {
        switch (authentication_method.getType())
        {
            case AuthenticationType::NO_PASSWORD:
            {
                return true; // N.B. even if the password is not empty!
            }
            case AuthenticationType::PLAINTEXT_PASSWORD:
            {
                const auto & password_plaintext = authentication_method.getPasswordHashBinary();
                return constantTimeEquals(Util::stringToDigest(password), password_plaintext);
            }
            case AuthenticationType::SHA256_PASSWORD:
            {
                const auto & password_sha256 = authentication_method.getPasswordHashBinary();
                const auto & salt = authentication_method.getSalt();
                String salted_password = String(password).append(salt);
                return Util::encodeSHA256(salted_password) == password_sha256;
            }
            case AuthenticationType::SCRAM_SHA256_PASSWORD:
            {
                const auto & password_scram_sha256 = authentication_method.getPasswordHashBinary();
                const auto & salt = authentication_method.getSalt();
                auto digest = Util::encodeScramSHA256(password, salt);
                return digest == password_scram_sha256;
            }
            case AuthenticationType::DOUBLE_SHA1_PASSWORD:
            {
                const auto & password_double_sha1 = authentication_method.getPasswordHashBinary();
                return Util::encodeDoubleSHA1(password) == password_double_sha1;
            }
            case AuthenticationType::BCRYPT_PASSWORD:
            {
                const auto & password_bcrypt = authentication_method.getPasswordHashBinary();
                return Util::checkPasswordBcrypt(password, password_bcrypt);
            }
            default:
                return std::nullopt;
        }
    }

    /// Verifies the primary credential: the password without the one-time password part.
    bool checkPrimaryCredential(
        std::string_view password,
        const BasicCredentials & basic_credentials,
        const AuthenticationData & authentication_method,
        const ExternalAuthenticators & external_authenticators,
        const ClientInfo & client_info,
        SettingsChanges & settings)
    {
        if (auto result = checkPasswordLocally(password, authentication_method))
            return *result;

        switch (authentication_method.getType())
        {
            case AuthenticationType::LDAP:
            {
                return external_authenticators.checkLDAPCredentials(authentication_method.getLDAPServerName(), basic_credentials);
            }
            case AuthenticationType::HTTP:
            {
                if (authentication_method.getHTTPAuthenticationScheme() == HTTPAuthenticationScheme::BASIC)
                {
                    return external_authenticators.checkHTTPBasicCredentials(
                        authentication_method.getHTTPAuthenticationServerName(), basic_credentials, client_info, settings);
                }
                break;
            }
            default:
                break;
        }

        return false;
    }

    Authentication::CredentialsCheckResult checkBasicAuthentication(
        const BasicCredentials * basic_credentials,
        const AuthenticationData & authentication_method,
        const ExternalAuthenticators & external_authenticators,
        const ClientInfo & client_info,
        SettingsChanges & settings)
    {
        const auto & otp_secret = authentication_method.getOneTimePassword();
        auto [password, one_time_password] = splitOneTimePasswordAndPassword(basic_credentials->getPassword(), authentication_method);

        const auto auth_type = authentication_method.getType();
        if (otp_secret && (auth_type == AuthenticationType::LDAP || auth_type == AuthenticationType::HTTP))
            /// One-time password supported only with password-based authentication methods.
            return Authentication::CredentialsCheckResult::Fail;

        /// Decided before the primary credential is looked at, so that the response (and its timing) is the same
        /// for a right and a wrong password: otherwise an attacker could confirm a guessed password without the code.
        if (otp_secret && one_time_password.empty())
            return Authentication::CredentialsCheckResult::NeedSecondFactor;

        const bool primary_ok = checkPrimaryCredential(password, *basic_credentials, authentication_method, external_authenticators, client_info, settings);
        if (!otp_secret)
            return primary_ok ? Authentication::CredentialsCheckResult::Success : Authentication::CredentialsCheckResult::Fail;

        /// Only a pure check here: the code is marked as used by `consumeOneTimePassword` after
        /// the whole authentication succeeds, so a failed attempt cannot burn a valid code.
        /// Both factors are evaluated unconditionally, so that the timing does not tell which one failed.
        const bool otp_ok = checkOneTimePassword(one_time_password, *otp_secret);
        return (primary_ok && otp_ok) ? Authentication::CredentialsCheckResult::Success : Authentication::CredentialsCheckResult::Fail;
    }

#if USE_SSL
    /// RFC 5280 defines `subjectAltName` matching for an `rfc822Name` in terms of RFC 5321 mailbox
    /// comparison: the local part is case-sensitive, while the host part is a DNS name and is
    /// therefore compared case-insensitively. The subjects are stored with the "EMAIL:" type prefix.
    bool matchesEmailSubject(std::string_view subject, std::string_view certificate_subject)
    {
        const auto subject_at = subject.rfind('@');
        const auto certificate_at = certificate_subject.rfind('@');
        if (subject_at == std::string_view::npos || certificate_at == std::string_view::npos)
            return false;

        /// The "EMAIL:" prefix and the local part must match exactly.
        return subject.substr(0, subject_at) == certificate_subject.substr(0, certificate_at)
            && equalsCaseInsensitive(subject.substr(subject_at + 1), certificate_subject.substr(certificate_at + 1));
    }

    bool checkSSLCertificateAuthentication(
        const SSLCertificateCredentials * ssl_certificate_credentials,
        const AuthenticationData & authentication_method)
    {
        if (AuthenticationType::SSL_CERTIFICATE != authentication_method.getType())
        {
            return false;
        }

        for (X509Certificate::Subjects::Type type : {X509Certificate::Subjects::Type::CN, X509Certificate::Subjects::Type::SAN})
        {
            for (const auto & subject : authentication_method.getSSLCertificateSubjects().at(type))
            {
                if (ssl_certificate_credentials->getSSLCertificateSubjects().at(type).contains(subject))
                    return true;

                // An "EMAIL:" SAN is an `rfc822Name`: the local part is case-sensitive, the host part is not.
                // The exact comparison above already covers an identical host part, so only the case-insensitive
                // host-part comparison is left to do here. The type prefix is already canonicalized to uppercase
                // by `X509Certificate::Subjects::insert` on both the configured and the certificate side.
                if (type == X509Certificate::Subjects::Type::SAN && subject.starts_with("EMAIL:"))
                {
                    for (const auto & certificate_subject : ssl_certificate_credentials->getSSLCertificateSubjects().at(type))
                    {
                        if (certificate_subject.starts_with("EMAIL:") && matchesEmailSubject(subject, certificate_subject))
                            return true;
                    }
                }

                // Wildcard support (single '*' only): a '*' must match exactly one component.
                // Certificate SAN subjects are stored with a type prefix ("DNS:", "URI:", or
                // "EMAIL:"), so a wildcard SAN pattern must carry a prefix that supports wildcards
                // ("DNS:" or "URI:") to align with a candidate. An unprefixed SAN wildcard (e.g. a
                // bare "*" or "*.corp.example.com") would let '*' absorb the candidate's type prefix
                // and span components, so it matches nothing. "EMAIL:" SANs are never matched as a
                // wildcard: '*' is a legal character in an email address (RFC 5321), so a pattern such
                // as "EMAIL:*@example.com" matches only that literal address (with the host part
                // compared case-insensitively, see above).
                // A DNS label (a CN or a "DNS:" SAN) is one non-empty label with no '.' and no '/'.
                // A "URI:" SAN keeps the original rule: only '/' is forbidden in the matched span,
                // identical to the original slash-count guard, so "URI:" matching is never widened.
                if (subject.contains('*'))
                {
                    if (type == X509Certificate::Subjects::Type::SAN
                        && !subject.starts_with("DNS:") && !subject.starts_with("URI:"))
                        continue;

                    const auto star = subject.find('*');
                    const auto prefix = std::string_view(subject).substr(0, star);
                    const auto suffix = std::string_view(subject).substr(star + 1);
                    const bool is_dns_label = (type == X509Certificate::Subjects::Type::CN)
                        || (type == X509Certificate::Subjects::Type::SAN && subject.starts_with("DNS:"));

                    for (const auto & certificate_subject : ssl_certificate_credentials->getSSLCertificateSubjects().at(type))
                    {
                        // Subjects are extracted with their exact bytes, so an embedded NUL byte survives. No valid
                        // hostname or URI contains one, and '*' must not match a span like "evil\0" in
                        // "evil\0.corp.example.com", so such a subject never matches a wildcard.
                        if (certificate_subject.contains('\0'))
                            continue;
                        // Checked before the substr below so its length cannot underflow when prefix and suffix overlap.
                        if (certificate_subject.size() < prefix.size() + suffix.size())
                            continue;
                        if (!certificate_subject.starts_with(prefix) || !certificate_subject.ends_with(suffix))
                            continue;

                        const auto matched = std::string_view(certificate_subject).substr(
                            prefix.size(), certificate_subject.size() - prefix.size() - suffix.size());
                        // A single '*' matches exactly one component. A DNS label (a CN or "DNS:" SAN) is one
                        // non-empty label: the span must be non-empty and contain no '.' and no '/' (a '/' is
                        // not part of a hostname and the original slash-count guard forbade it). A "URI:" SAN
                        // keeps the original rule: only '/' is forbidden, so empty path segments stay allowed
                        // and "URI:" matching is not widened.
                        const bool span_is_single_component = is_dns_label
                            ? (!matched.empty() && !matched.contains('.') && !matched.contains('/'))
                            : !matched.contains('/');
                        if (span_is_single_component)
                            return true;
                    }
                }
            }
        }

        return false;
    }
#endif

#if USE_SSH
    bool checkSshAuthentication(
        const SshCredentials * ssh_credentials,
        const AuthenticationData & authentication_method)
    {
        return AuthenticationType::SSH_KEY == authentication_method.getType()
            && checkSshSignature(authentication_method.getSSHKeys(), ssh_credentials->getSignature(), ssh_credentials->getOriginal());
    }

    /**
     * The idea behind this simple check is that the most of the work and verification is done by libssh.
     * What we need to do is to compare the public key extracted from the user's private key and compare it
     * to our database of keys associated with the user. Similar to how it is done with ~/.ssh/authorized_keys
     */
    bool checkSSHLoginAuthentication(
        const SSHPTYCredentials * ssh_login_credentials,
        const AuthenticationData & authentication_method)
    {
        return AuthenticationType::SSH_KEY == authentication_method.getType()
            && hasPublicKey(authentication_method.getSSHKeys(), ssh_login_credentials->getKey());
    }
#endif
}

Authentication::CredentialsCheckResult Authentication::areCredentialsValid(
    const Credentials & credentials,
    const AuthenticationData & authentication_method,
    const ExternalAuthenticators & external_authenticators,
    const ClientInfo & client_info,
    SettingsChanges & settings)
{
    if (!credentials.isReady())
        return CredentialsCheckResult::Fail;

    if (const auto * gss_acceptor_context = typeid_cast<const GSSAcceptorContext *>(&credentials))
    {
        return checkKerberosAuthentication(gss_acceptor_context, authentication_method, external_authenticators) ?
            CredentialsCheckResult::Success : CredentialsCheckResult::Fail;
    }

    if (const auto * mysql_credentials = typeid_cast<const MySQLNative41Credentials *>(&credentials))
    {
        return checkMySQLAuthentication(mysql_credentials, authentication_method) ?
            CredentialsCheckResult::Success : CredentialsCheckResult::Fail;
    }

    if (const auto * basic_credentials = typeid_cast<const BasicCredentials *>(&credentials))
    {
        return checkBasicAuthentication(basic_credentials, authentication_method, external_authenticators, client_info, settings);
    }

    if (const auto * scram_shh256_credentials = typeid_cast<const ScramSHA256Credentials *>(&credentials))
    {
        return checkScramSHA256Authentication(scram_shh256_credentials, authentication_method) ?
            CredentialsCheckResult::Success : CredentialsCheckResult::Fail;
    }

#if USE_SSL
    if (const auto * ssl_certificate_credentials = typeid_cast<const SSLCertificateCredentials *>(&credentials))
    {
        return checkSSLCertificateAuthentication(ssl_certificate_credentials, authentication_method) ?
            CredentialsCheckResult::Success : CredentialsCheckResult::Fail;
    }
#endif

#if USE_SSH
    if (const auto * ssh_credentials = typeid_cast<const SshCredentials *>(&credentials))
    {
        return checkSshAuthentication(ssh_credentials, authentication_method) ?
            CredentialsCheckResult::Success : CredentialsCheckResult::Fail;
    }

    if (const auto * ssh_login_credentials = typeid_cast<const SSHPTYCredentials *>(&credentials))
    {
        return checkSSHLoginAuthentication(ssh_login_credentials, authentication_method) ?
            CredentialsCheckResult::Success : CredentialsCheckResult::Fail;
    }
#endif

    if ([[maybe_unused]] const auto * always_allow_credentials = typeid_cast<const AlwaysAllowCredentials *>(&credentials))
        return CredentialsCheckResult::Success;

    return CredentialsCheckResult::Fail;
}

bool Authentication::mysqlNative41CannotVerify(const AuthenticationData & authentication_method)
{
    if (authentication_method.getOneTimePassword())
        return true;

    switch (authentication_method.getType())
    {
        case AuthenticationType::SHA256_PASSWORD:
        case AuthenticationType::SCRAM_SHA256_PASSWORD:
        case AuthenticationType::BCRYPT_PASSWORD:
            return true;
        default:
            return false;
    }
}

bool Authentication::scramProofCanVerify(const AuthenticationData & authentication_method, const String & salt)
{
    if (authentication_method.getOneTimePassword())
        return false;

    switch (authentication_method.getType())
    {
        case AuthenticationType::PLAINTEXT_PASSWORD:
            return true;
        case AuthenticationType::SCRAM_SHA256_PASSWORD:
            return authentication_method.getSalt() == salt;
        default:
            return false;
    }
}

bool Authentication::scramProofCannotEnforce(const AuthenticationData & authentication_method, const String & salt)
{
    const bool narrows_session = authentication_method.getValidUntil() != 0 || !authentication_method.getGrants().structurallyEmpty();
    return narrows_session
        && authenticationTypeIsVerifiedLocally(authentication_method.getType())
        && !scramProofCanVerify(authentication_method, salt);
}

String Authentication::computeScramServerFinalMessage(
    const ScramSHA256Credentials & credentials [[maybe_unused]], const AuthenticationData & authentication_method [[maybe_unused]])
{
#if USE_SSL
    const auto salted_password = findScramSaltedPassword(credentials, authentication_method);
    if (!salted_password)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The SCRAM client proof does not match the authentication method the user logged in with");

    /// RFC 5802, section 3: ServerSignature = HMAC(HMAC(SaltedPassword, "Server Key"), AuthMessage).
    const auto server_key = hmacSHA256(*salted_password, "Server Key");
    const auto server_signature = hmacSHA256(server_key, credentials.getAuthMessage());
    return "v=" + base64Encode(String(server_signature.begin(), server_signature.end()));
#else
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Server signature can be computed only with USE_SSL compile flag.");
#endif
}

bool Authentication::acceptsEmptyPassword(const AuthenticationData & authentication_method)
{
    /// A login without the required one-time password fails (see `checkBasicAuthentication`).
    if (authentication_method.getOneTimePassword())
        return false;
    return checkPasswordLocally(std::string_view(""), authentication_method).value_or(false);
}

bool Authentication::consumeOneTimePassword(
    const Credentials & credentials,
    const String & user_name,
    const AuthenticationData & authentication_method,
    OneTimePasswordUsageTracker & usage_tracker)
{
    const auto & otp_secret = authentication_method.getOneTimePassword();
    if (!otp_secret)
        return true;

    /// One-time passwords are checked only for basic credentials, see `checkBasicAuthentication`.
    const auto * basic_credentials = typeid_cast<const BasicCredentials *>(&credentials);
    if (!basic_credentials)
        return true;

    auto [password, one_time_password] = splitOneTimePasswordAndPassword(basic_credentials->getPassword(), authentication_method);
    if (one_time_password.empty())
        return true;

    return usage_tracker.tryConsume(user_name, one_time_password, *otp_secret);
}

}
