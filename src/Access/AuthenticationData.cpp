#include <Access/AccessControl.h>
#include <Access/AccessRights.h>
#include <Access/AuthenticationData.h>
#include <Access/BcryptConcurrencyLimiter.h>
#include <Access/Common/AuthenticationType.h>
#include <Common/Base64.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Access/getValidUntilFromAST.h>
#include <Interpreters/Context.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/Access/ASTPublicSSHKey.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <Poco/LRUCache.h>

#include <fmt/format.h>

#include <algorithm>

#include <boost/algorithm/hex.hpp>
#include <Poco/SHA1Engine.h>

#include "config.h"

#if USE_SSL
#    include <openssl/rand.h>
#    include <openssl/err.h>
#    include <Common/Crypto/X509Certificate.h>
#    include <Common/OpenSSLHelpers.h>
#endif

#if USE_BCRYPT
#     include <bcrypt.h>
#endif

namespace CurrentMetrics
{
    extern const Metric BcryptCacheBytes;
    extern const Metric BcryptCacheSize;
}

namespace ProfileEvents
{
    extern const Event BcryptAuthenticationThrottled;
}


namespace DB
{

namespace ErrorCodes
{
    extern const int AUTHENTICATION_FAILED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int OPENSSL_ERROR;
}


AuthenticationData::Digest AuthenticationData::Util::encodeSHA256(std::string_view text [[maybe_unused]])
{
#if USE_SSL
    Digest hash;
    hash.resize(32);
    ::DB::encodeSHA256(text, hash.data());
    return hash;
#else
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "SHA256 passwords support is disabled, because ClickHouse was built without SSL library");
#endif
}

AuthenticationData::Digest AuthenticationData::Util::encodeScramSHA256(std::string_view password [[maybe_unused]], std::string_view salt [[maybe_unused]])
{
#if USE_SSL
    std::vector<uint8_t> salt_digest;
    for (auto elem : base64Decode(String(salt)))
        salt_digest.push_back(elem);
    auto salted_password = pbkdf2SHA256(password, salt_digest, 4096);
    return salted_password;
#else
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "SCRAM SHA256 passwords support is disabled, because ClickHouse was built without SSL library");
#endif
}


AuthenticationData::Digest AuthenticationData::Util::encodeSHA1(std::string_view text)
{
    Poco::SHA1Engine engine;
    engine.update(text.data(), text.size());
    const auto & digest = engine.digest();
    return Digest(digest.begin(), digest.end());
}

AuthenticationData::Digest AuthenticationData::Util::encodeBcrypt(std::string_view text [[maybe_unused]], int workfactor [[maybe_unused]])
{
#if USE_BCRYPT
    if (text.size() > 72)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "bcrypt does not support passwords with a length of more than 72 bytes");

    char salt[BCRYPT_HASHSIZE];
    Digest hash;
    hash.resize(64);

    int ret = bcrypt_gensalt(workfactor, salt);
    if (ret != 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "BCrypt library failed: bcrypt_gensalt returned {}", ret);

    ret = bcrypt_hashpw(text.data(), salt, reinterpret_cast<char *>(hash.data())); /// NOLINT(bugprone-suspicious-stringview-data-usage)
    if (ret != 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "BCrypt library failed: bcrypt_hashpw returned {}", ret);

    return hash;
#else
    throw Exception(
        ErrorCodes::SUPPORT_IS_DISABLED,
        "bcrypt passwords support is disabled, because ClickHouse was built without bcrypt library");
#endif
}

namespace
{
#if USE_BCRYPT
    /// Bounds the number of concurrent bcrypt verifications across the process. See header for rationale.
    BcryptConcurrencyLimiter & bcryptConcurrencyLimiter()
    {
        static BcryptConcurrencyLimiter limiter;
        return limiter;
    }

    /// Thrown out of the cache load function when admission is denied: it escapes getOrSet uncached,
    /// because the cache stores only values the load function returns, so a throttled correct
    /// password is not remembered as wrong.
    struct BcryptThrottled : std::exception
    {
    };
#endif
}

void AuthenticationData::Util::setMaxConcurrentBcryptAuthentications(UInt64 limit [[maybe_unused]])
{
#if USE_BCRYPT
    bcryptConcurrencyLimiter().setLimit(limit);
#endif
}

UInt64 AuthenticationData::Util::getMaxConcurrentBcryptAuthentications()
{
#if USE_BCRYPT
    return bcryptConcurrencyLimiter().getLimit();
#else
    return 0;
#endif
}

bool AuthenticationData::Util::checkPasswordBcrypt(std::string_view password [[maybe_unused]], const Digest & password_bcrypt [[maybe_unused]])
{
#if USE_BCRYPT
    /// Bcrypt takes a long time to compute, so we cache the results.
    /// To avoid storing plaintext passwords in memory we only store SHA256 of the password from the user.
    /// We store a mapping of the pair of SHA256 of the password and bcrypt hash to the result of the comparison.
    using SimpleCacheBase = DB::CacheBase<std::string, bool>;
    static auto bcrypt_cache = SimpleCacheBase("LRU", CurrentMetrics::BcryptCacheBytes, CurrentMetrics::BcryptCacheSize, /*max_size_in_bytes*/ 1024, /*max_count*/ 1024, /*size_ratio*/ 0.5);

    auto password_digest = encodeSHA256(password);
    /// Both `password_digest` and `password_bcrypt` are fixed length, so we don't need a separator.
    auto cache_key = fmt::format(
        "{}{}",
        std::string_view{reinterpret_cast<const char *>(password_digest.data()), password_digest.size()},
        std::string_view{reinterpret_cast<const char *>(password_bcrypt.data()), password_bcrypt.size()});

    try
    {
        auto [result, _] = bcrypt_cache.getOrSet(cache_key, [&] -> std::shared_ptr<bool>
            {
                /// Only cache misses reach here (getOrSet runs this under a per-key token), so cache
                /// hits are never throttled.
                auto guard = bcryptConcurrencyLimiter().tryAcquire();
                if (!guard.acquired())
                {
                    ProfileEvents::increment(ProfileEvents::BcryptAuthenticationThrottled);
                    throw BcryptThrottled{};
                }

                int ret = bcrypt_checkpw(password.data(), reinterpret_cast<const char *>(password_bcrypt.data()));  /// NOLINT(bugprone-suspicious-stringview-data-usage)
                /// Before 24.6 we didn't validate hashes on creation, so it could be that the stored hash is invalid
                /// and it could not be decoded by the library
                if (ret == -1)
                    throw Exception(ErrorCodes::AUTHENTICATION_FAILED, "Internal failure decoding Bcrypt hash");

                return std::make_shared<bool>(ret == 0);
            });

        return *result;
    }
    catch (const BcryptThrottled &)
    {
        /// Report a failed bcrypt method rather than propagating: a user may list several
        /// authentication methods as alternatives, and IAccessStorage::authenticateImpl tries the
        /// next one only when this one returns false.
        return false;
    }
#else
    throw Exception(
        ErrorCodes::SUPPORT_IS_DISABLED,
        "bcrypt passwords support is disabled, because ClickHouse was built without bcrypt library");
#endif
}

bool operator ==(const AuthenticationData & lhs, const AuthenticationData & rhs)
{
    return (lhs.type == rhs.type) && (lhs.password_hash == rhs.password_hash) && (lhs.otp_secret == rhs.otp_secret)
        && (lhs.ldap_server_name == rhs.ldap_server_name) && (lhs.kerberos_realm == rhs.kerberos_realm)
#if USE_SSL
        && (lhs.ssl_certificate_subjects == rhs.ssl_certificate_subjects)
#endif
#if USE_SSH
        && (lhs.ssh_keys == rhs.ssh_keys)
#endif
        && (lhs.salt == rhs.salt)
        && (lhs.http_auth_scheme == rhs.http_auth_scheme)
        && (lhs.http_auth_server_name == rhs.http_auth_server_name)
        && (lhs.valid_until == rhs.valid_until)
        && (lhs.grants == rhs.grants);
}


void AuthenticationData::setPassword(const String & password_, std::optional<OneTimePasswordSecret> second_factor, bool validate)
{
    switch (type)
    {
        case AuthenticationType::PLAINTEXT_PASSWORD:
            setPasswordHashBinary(Util::stringToDigest(password_), std::move(second_factor), validate);
            return;

        case AuthenticationType::SHA256_PASSWORD:
            setPasswordHashBinary(Util::encodeSHA256(password_), std::move(second_factor), validate);
            return;

        case AuthenticationType::SCRAM_SHA256_PASSWORD:
            setPasswordHashBinary(Util::encodeScramSHA256(password_, ""), std::move(second_factor), validate);
            return;

        case AuthenticationType::DOUBLE_SHA1_PASSWORD:
            setPasswordHashBinary(Util::encodeDoubleSHA1(password_), std::move(second_factor), validate);
            return;

        case AuthenticationType::NO_PASSWORD:
            if (password_.empty())
            {
                otp_secret = std::move(second_factor);
                return;
            }
            [[fallthrough]];
        case AuthenticationType::BCRYPT_PASSWORD:
        case AuthenticationType::LDAP:
        case AuthenticationType::JWT:
        case AuthenticationType::KERBEROS:
        case AuthenticationType::SSL_CERTIFICATE:
        case AuthenticationType::SSH_KEY:
        case AuthenticationType::HTTP:
        case AuthenticationType::NO_AUTHENTICATION:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot specify password for authentication type {}", toString(type));

        case AuthenticationType::MAX:
            break;
    }
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "setPassword(): authentication type {} not supported", toString(type));
}


void AuthenticationData::setPasswordBcrypt(const String & password_, int workfactor_, std::optional<OneTimePasswordSecret> second_factor, bool validate)
{
    if (type != AuthenticationType::BCRYPT_PASSWORD)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot specify bcrypt password for authentication type {}", toString(type));

    setPasswordHashBinary(Util::encodeBcrypt(password_, workfactor_), std::move(second_factor), validate);
}

String AuthenticationData::getPassword() const
{
    if (type == AuthenticationType::PLAINTEXT_PASSWORD)
        return String(password_hash.data(), password_hash.data() + password_hash.size());

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot decode the password for authentication type {}", type);
}


void AuthenticationData::setPasswordHashHex(const String & hash, std::optional<OneTimePasswordSecret> second_factor, bool validate)
{
    Digest digest;
    digest.resize(hash.size() / 2);

    try
    {
        boost::algorithm::unhex(hash.begin(), hash.end(), digest.data());
    }
    catch (const std::exception &)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot read password hash in hex, check for valid characters [0-9a-fA-F] and length");
    }

    setPasswordHashBinary(digest, std::move(second_factor), validate);
}


String AuthenticationData::getPasswordHashHex() const
{
    if (type == AuthenticationType::LDAP || type == AuthenticationType::KERBEROS || type == AuthenticationType::SSL_CERTIFICATE)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot get password hex hash for authentication type {}", toString(type));

    String hex;
    hex.resize(password_hash.size() * 2);
    boost::algorithm::hex(password_hash.begin(), password_hash.end(), hex.data());
    return hex;
}


void AuthenticationData::setPasswordHashBinary(const Digest & hash, std::optional<OneTimePasswordSecret> second_factor, bool validate)
{
    otp_secret = std::move(second_factor);
    switch (type)
    {
        case AuthenticationType::PLAINTEXT_PASSWORD:
        {
            password_hash = hash;
            return;
        }

        case AuthenticationType::SHA256_PASSWORD:
        {
            if (hash.size() != 32)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                "Password hash for the 'SHA256_PASSWORD' authentication type has length {} "
                                "but must be exactly 32 bytes.", hash.size());
            password_hash = hash;
            return;
        }

        case AuthenticationType::SCRAM_SHA256_PASSWORD:
        {
            password_hash = hash;
            return;
        }

        case AuthenticationType::DOUBLE_SHA1_PASSWORD:
        {
            if (validate && hash.size() != 20)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                "Password hash for the 'DOUBLE_SHA1_PASSWORD' authentication type has length {} "
                                "but must be exactly 20 bytes.", hash.size());
            password_hash = hash;
            return;
        }

        case AuthenticationType::BCRYPT_PASSWORD:
        {
            /// Depending on the workfactor the resulting hash can be 59 or 60 characters long.
            /// However the library we use to encode it requires hash string to be 64 characters long,
            ///  so we also allow the hash of this length.

            if (validate && hash.size() != 59 && hash.size() != 60 && hash.size() != 64)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                "Password hash for the 'BCRYPT_PASSWORD' authentication type has length {} "
                                "but must be 59 or 60 bytes.", hash.size());

            auto resized = hash;
            resized.resize(64);

#if USE_BCRYPT
            if (validate)
            {
                /// Verify that it is a valid hash
                int ret = bcrypt_checkpw("", reinterpret_cast<const char *>(resized.data()));
                if (ret == -1)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Could not decode the provided hash with 'bcrypt_hash'");
            }
#endif

            password_hash = hash;
            password_hash.resize(64);
            return;
        }

        case AuthenticationType::NO_PASSWORD:
        case AuthenticationType::LDAP:
        case AuthenticationType::JWT:
        case AuthenticationType::KERBEROS:
        case AuthenticationType::SSL_CERTIFICATE:
        case AuthenticationType::SSH_KEY:
        case AuthenticationType::HTTP:
        case AuthenticationType::NO_AUTHENTICATION:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot specify password binary hash for authentication type {}", toString(type));

        case AuthenticationType::MAX:
            break;
    }
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "setPasswordHashBinary(): authentication type {} not supported", toString(type));
}

void AuthenticationData::setSalt(String salt_)
{
    if (type != AuthenticationType::SHA256_PASSWORD && type != AuthenticationType::SCRAM_SHA256_PASSWORD)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "setSalt(): authentication type {} not supported", toString(type));
    salt = std::move(salt_);
}

String AuthenticationData::getSalt() const
{
    return salt;
}

#if USE_SSL
void AuthenticationData::setSSLCertificateSubjects(X509Certificate::Subjects && ssl_certificate_subjects_)
{
    if (ssl_certificate_subjects_.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'SSL CERTIFICATE' authentication type requires a non-empty list of subjects.");
    ssl_certificate_subjects = std::move(ssl_certificate_subjects_);
}

void AuthenticationData::addSSLCertificateSubject(X509Certificate::Subjects::Type type_, String && subject_)
{
    ssl_certificate_subjects.insert(type_, std::move(subject_));
}
#endif

boost::intrusive_ptr<ASTAuthenticationData> AuthenticationData::toAST(bool attach_mode) const
{
    auto node = make_intrusive<ASTAuthenticationData>();
    auto auth_type = getType();
    node->type = auth_type;

    switch (auth_type)
    {
        case AuthenticationType::PLAINTEXT_PASSWORD:
        {
            node->contains_password = true;
            node->children.push_back(make_intrusive<ASTLiteral>(getPassword()));
            break;
        }
        case AuthenticationType::SHA256_PASSWORD:
        {
            node->contains_hash = true;
            node->children.push_back(make_intrusive<ASTLiteral>(getPasswordHashHex()));

            if (!getSalt().empty())
                node->children.push_back(make_intrusive<ASTLiteral>(getSalt()));
            break;
        }
        case AuthenticationType::SCRAM_SHA256_PASSWORD:
        {
            node->contains_hash = true;
            node->children.push_back(make_intrusive<ASTLiteral>(getPasswordHashHex()));

            if (!getSalt().empty())
                node->children.push_back(make_intrusive<ASTLiteral>(getSalt()));
            break;
        }
        case AuthenticationType::DOUBLE_SHA1_PASSWORD:
        {
            node->contains_hash = true;
            node->children.push_back(make_intrusive<ASTLiteral>(getPasswordHashHex()));
            break;
        }
        case AuthenticationType::BCRYPT_PASSWORD:
        {
            node->contains_hash = true;
            node->children.push_back(make_intrusive<ASTLiteral>(AuthenticationData::Util::digestToString(getPasswordHashBinary())));
            break;
        }
        case AuthenticationType::LDAP:
        {
            node->children.push_back(make_intrusive<ASTLiteral>(getLDAPServerName()));
            break;
        }
        case AuthenticationType::JWT:
        {
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "JWT is available only in ClickHouse Cloud");
        }
        case AuthenticationType::KERBEROS:
        {
            const auto & realm = getKerberosRealm();

            if (!realm.empty())
                node->children.push_back(make_intrusive<ASTLiteral>(realm));

            break;
        }
        case AuthenticationType::SSL_CERTIFICATE:
        {
#if USE_SSL
            using X509Certificate::Subjects::Type::CN;
            using X509Certificate::Subjects::Type::SAN;

            const auto &subjects = getSSLCertificateSubjects();
            X509Certificate::Subjects::Type cert_subject_type = !subjects.at(SAN).empty() ? SAN : CN;

            node->ssl_cert_subject_type = toString(cert_subject_type);
            for (const auto & name : getSSLCertificateSubjects().at(cert_subject_type))
                node->children.push_back(make_intrusive<ASTLiteral>(name));

            break;
#else
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "SSL certificates support is disabled, because ClickHouse was built without SSL library");
#endif
        }
        case AuthenticationType::SSH_KEY:
        {
#if USE_SSH
            for (const auto & key : getSSHKeys())
                node->children.push_back(make_intrusive<ASTPublicSSHKey>(key.getBase64(), key.getKeyType()));

            break;
#else
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "SSH is disabled, because ClickHouse is built without libssh");
#endif
        }
        case AuthenticationType::HTTP:
        {
            node->children.push_back(make_intrusive<ASTLiteral>(getHTTPAuthenticationServerName()));
            node->children.push_back(make_intrusive<ASTLiteral>(toString(getHTTPAuthenticationScheme())));
            break;
        }

        case AuthenticationType::NO_PASSWORD:
            break;
        case AuthenticationType::NO_AUTHENTICATION:
            break;
        case AuthenticationType::MAX:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "AST: Unexpected authentication type {}", toString(auth_type));
    }


    if (valid_until)
    {
        if (attach_mode)
        {
            /// The serialized entity is parsed back by another server (replicated access storage) or
            /// after a restart (disk access storage), possibly under a different default time zone and
            /// possibly by an older server version. The deadline is written as a Unix timestamp string,
            /// which denotes the same instant regardless of the time zone, and which older versions parse
            /// the same way (their datetime reader treats an all-digit string as a Unix timestamp),
            /// whereas a datetime string would be reinterpreted in each server's own time zone. The value
            /// is zero-padded to 10 digits because the datetime reader rejects a timestamp of fewer than
            /// 5 digits as ambiguous.
            ///
            /// A pre-1970 (negative) deadline is normalized to the smallest expired instant (`1`) before
            /// serialization. Older or downgraded servers cannot represent a pre-1970 instant and resolve
            /// it to `0`, which is the "no expiration" sentinel, so serializing a negative deadline in a
            /// datetime form would let an already-expired credential come back as non-expiring - a
            /// fail-open downgrade. Every deadline in the past is equivalent (the credential is expired),
            /// so this loses no meaningful information. Symmetrically, a deadline above
            /// `MAX_VALID_UNTIL_TIME` would be displayed clamped on a positive-offset node (see the
            /// constant's declaration), so it is clamped down - also fail-closed: the credential expires
            /// earlier, never later. The query path already normalizes both ends (see
            /// `getValidUntilFromAST`); these guards also fail-close an `AuthenticationData` object built
            /// directly via `setValidUntil`, without going through query parsing.
            node->setValidUntil(
                make_intrusive<ASTLiteral>(fmt::format("{:010}", std::clamp<time_t>(valid_until, 1, MAX_VALID_UNTIL_TIME))));
        }
        else
        {
            /// For display (`SHOW CREATE USER`), format the deadline in the server time zone.
            WriteBufferFromOwnString out;
            writeDateTimeText(valid_until, out);

            node->setValidUntil(make_intrusive<ASTLiteral>(out.str()));
        }
    }

    node->grants = grants;

    return node;
}


AuthenticationData AuthenticationData::fromAST(const ASTAuthenticationData & query, ContextPtr context, bool validate, std::optional<time_t> now)
{
    auto auth_data = fromASTImpl(query, context, validate, now);

    if (!query.grants.structurallyEmpty())
    {
        /// The GRANTS clause is enforced with a fail-close ambiguity scan at authentication time: when several methods
        /// accept the same credential, the session is limited to the intersection of their GRANTS (see
        /// `IAccessStorage::authenticateImpl`). A method verified against an external system (`LDAP`/`KERBEROS`/`HTTP`/`JWT`)
        /// cannot participate in that scan, because re-checking a credential there would require an extra probe of the
        /// external system, which is unsafe (it could, for example, trip an account lockout on a different server).
        /// Without the scan, another method accepting the same credential could shadow this method's GRANTS and the
        /// session would silently regain the full rights of the user. Reject the combination explicitly (fail-close).
        ///
        /// Like the filter check below, this check runs regardless of `validate`: the GRANTS clause is a new feature,
        /// so no older server could have stored such a method, and the `ATTACH USER` path must not become a bypass.
        if (!authenticationTypeIsVerifiedLocally(auth_data.getType()))
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "The GRANTS clause is not supported for authentication method '{}', which is verified against an external "
                "system: another authentication method accepting the same credential could bypass the limit",
                toString(auth_data.getType()));

        AccessRightsElements grants = query.grants;
        grants.replaceDeprecated();

        /// Elements like `SELECT ON table` (without a database) are bound to the current database once,
        /// when the query is interpreted, so that the restriction does not depend on the session which
        /// uses the credential later. There is no context when the user is loaded from a storage, but
        /// in that case the elements were already bound at the time of CREATE/ALTER.
        if (context)
            grants.replaceEmptyDatabase(context->getCurrentDatabase());

        /// Filtered source grants such as `READ ON S3('s3://bucket/.*')` are not supported here yet.
        /// The session limit is applied as `AccessRights::makeIntersection`, which treats a source filter
        /// as an opaque string, so it cannot represent the semantic intersection of two different filters.
        /// A narrowing token like user `READ ON S3('s3://bucket/.*')` limited to `READ ON S3('s3://bucket/private/.*')`
        /// would silently collapse to no access unless the two filter strings were byte-identical. Reject such
        /// grants explicitly (fail-close) instead of granting nothing surprisingly.
        ///
        /// This check runs regardless of `validate` (i.e. also on the `ATTACH USER` path). Unlike the generic
        /// `AccessRights` validation below, it is not compatibility-sensitive: the GRANTS clause is a new feature,
        /// so no older server could have stored a filtered grant that we would now have to accept. Keeping the
        /// check unconditional prevents `ATTACH USER ... GRANTS (READ ON S3('...'))` from becoming a bypass.
        for (const auto & element : grants)
        {
            if (element.hasFilter())
                throw Exception(
                    ErrorCodes::NOT_IMPLEMENTED,
                    "Filtered source grants are not supported in the GRANTS clause of an authentication method yet: {}",
                    element.toStringWithoutOptions());
        }

        /// Reject elements that the regular `GRANT` statement rejects as not grantable, such as a global-level
        /// privilege listed on a table or a database (`GRANTS (CREATE TEMPORARY TABLE ON db.t)`,
        /// `GRANTS (KILL QUERY ON db.*)`). `AccessRights` silently masks such flags out of the tree when the
        /// limit is applied, so the clause would be displayed by `SHOW CREATE USER` as written while the actual
        /// session limit silently diverges from it. Fail the DDL up front instead, exactly like the `GRANT`
        /// parser does.
        ///
        /// Like the checks above, this runs regardless of `validate`: the GRANTS clause is a new feature, so no
        /// older server could have stored a non-grantable element that we would now have to accept, and the
        /// `ATTACH USER` path must not become a bypass.
        grants.throwIfNotGrantable();

        if (validate)
        {
            /// Check that the elements can form access rights (throws otherwise).
            [[maybe_unused]] AccessRights access_rights_for_validation{grants};
        }

        auth_data.setGrants(std::move(grants));
    }

    return auth_data;
}


AuthenticationData AuthenticationData::fromASTImpl(const ASTAuthenticationData & query, ContextPtr context, bool validate, std::optional<time_t> now)
{
    time_t valid_until = 0;

    if (query.valid_until)
    {
        valid_until = getValidUntilFromAST(query.valid_until, context, query.valid_until_is_interval, now);
    }

    if (query.type && query.type == AuthenticationType::NO_PASSWORD)
    {
        AuthenticationData auth_data;
        auth_data.setValidUntil(valid_until);
        return auth_data;
    }

    if (query.type && query.type == AuthenticationType::NO_AUTHENTICATION)
    {
        AuthenticationData auth_data{AuthenticationType::NO_AUTHENTICATION};
        auth_data.setValidUntil(valid_until);
        return auth_data;
    }

    /// For this type of authentication we have ASTPublicSSHKey as children for ASTAuthenticationData
    if (query.type && query.type == AuthenticationType::SSH_KEY)
    {
#if USE_SSH
        AuthenticationData auth_data(*query.type);
        std::vector<SSHKey> keys;

        size_t args_size = query.numPayloadChildren();
        for (size_t i = 0; i < args_size; ++i)
        {
            const auto & ssh_key = query.children[i]->as<ASTPublicSSHKey &>();
            const auto & key_base64 = ssh_key.key_base64;
            const auto & type = ssh_key.type;

            try
            {
                keys.emplace_back(SSHKeyFactory::makePublicKeyFromBase64(key_base64, type));
            }
            catch (const std::invalid_argument &)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Bad SSH key in entry: {} with type {}", key_base64, type);
            }
        }

        auth_data.setSSHKeys(std::move(keys));
        auth_data.setValidUntil(valid_until);
        return auth_data;
#else
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "SSH is disabled, because ClickHouse is built without libssh");
#endif
    }

    size_t args_size = query.numPayloadChildren();
    ASTs args(args_size);
    for (size_t i = 0; i < args_size; ++i)
        args[i] = evaluateConstantExpressionAsLiteral(query.children[i], context);

    if (query.contains_password)
    {
        if (!query.type && !context)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot get default password type without context");

        if (validate && !context)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot check password complexity rules without context");

        if (query.type == AuthenticationType::BCRYPT_PASSWORD && !context)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot get bcrypt work factor without context");

        String value = checkAndGetLiteralArgument<String>(args[0], "password");

        AuthenticationType current_type = {};

        if (query.type)
            current_type = *query.type;
        else
            current_type = context->getAccessControl().getDefaultPasswordType();

        AuthenticationData auth_data(current_type);

        auth_data.setValidUntil(valid_until);

        if (validate)
            context->getAccessControl().checkPasswordComplexityRules(value);

        if (query.type == AuthenticationType::BCRYPT_PASSWORD)
        {
            int workfactor = context->getAccessControl().getBcryptWorkfactor();
            auth_data.setPasswordBcrypt(value, workfactor, /* second_factor */ {}, validate);
            return auth_data;
        }

        if (query.type == AuthenticationType::SHA256_PASSWORD)
        {
#if USE_SSL
            /// random generator FIPS compliant
            uint8_t key[32];
            if (RAND_bytes(key, sizeof(key)) != 1)
                throw Exception(ErrorCodes::OPENSSL_ERROR, "RAND_bytes failed: {}", getOpenSSLErrors());

            String salt;
            salt.resize(sizeof(key) * 2);

            char * buf_pos = salt.data();
            for (uint8_t k : key)
            {
                writeHexByteUppercase(k, buf_pos);
                buf_pos += 2;
            }

            value.append(salt);
            auth_data.setSalt(salt);
#else
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                            "SHA256 passwords support is disabled, because ClickHouse was built without SSL library");
#endif
        }

        if (query.type == AuthenticationType::SCRAM_SHA256_PASSWORD)
        {
#if USE_SSL
            /// random generator FIPS compliant
            uint8_t key[32];
            if (RAND_bytes(key, sizeof(key)) != 1)
                throw Exception(ErrorCodes::OPENSSL_ERROR, "RAND_bytes failed: {}", getOpenSSLErrors());

            String salt;
            salt.resize(sizeof(key) * 2);

            char * buf_pos = salt.data();
            for (uint8_t k : key)
            {
                writeHexByteUppercase(k, buf_pos);
                buf_pos += 2;
            }

            auth_data.setSalt(salt);
            auto digest = Util::encodeScramSHA256(value, salt);
            auth_data.setPasswordHashBinary(digest, /* second_factor */ {}, validate);

            return auth_data;
#else
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                            "SHA256 passwords support is disabled, because ClickHouse was built without SSL library");
#endif
        }


        auth_data.setPassword(value, /* second_factor */ {}, validate);
        return auth_data;
    }

    AuthenticationData auth_data(*query.type);
    auth_data.setValidUntil(valid_until);

    if (query.contains_hash)
    {
        String value = checkAndGetLiteralArgument<String>(args[0], "hash");

        if (query.type == AuthenticationType::BCRYPT_PASSWORD)
        {
            auth_data.setPasswordHashBinary(AuthenticationData::Util::stringToDigest(value), /* second_factor */ {}, validate);
            return auth_data;
        }

        auth_data.setPasswordHashHex(value, /* second_factor */ {}, validate);

        if ((query.type == AuthenticationType::SHA256_PASSWORD || query.type == AuthenticationType::SCRAM_SHA256_PASSWORD)
            && args_size == 2)
        {
            String parsed_salt = checkAndGetLiteralArgument<String>(args[1], "salt");
            auth_data.setSalt(parsed_salt);
            return auth_data;
        }
    }
    else if (query.type == AuthenticationType::LDAP)
    {
        String value = checkAndGetLiteralArgument<String>(args[0], "ldap_server_name");
        auth_data.setLDAPServerName(value);
    }
    else if (query.type == AuthenticationType::KERBEROS)
    {
        if (!args.empty())
        {
            String value = checkAndGetLiteralArgument<String>(args[0], "kerberos_realm");
            auth_data.setKerberosRealm(value);
        }
    }
    else if (query.type == AuthenticationType::SSL_CERTIFICATE)
    {
#if USE_SSL
        auto ssl_cert_subject_type = X509Certificate::Subjects::parseSubjectType(*query.ssl_cert_subject_type);
        for (const auto & arg : args)
            auth_data.addSSLCertificateSubject(ssl_cert_subject_type, checkAndGetLiteralArgument<String>(arg, "ssl_certificate_subject"));
#else
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "SSL certificates support is disabled, because ClickHouse was built without SSL library");
#endif
    }
    else if (query.type == AuthenticationType::HTTP)
    {
        String server = checkAndGetLiteralArgument<String>(args[0], "http_auth_server_name");
        auto scheme = HTTPAuthenticationScheme::BASIC;  // Default scheme

        if (args_size > 1)
            scheme = parseHTTPAuthenticationScheme(checkAndGetLiteralArgument<String>(args[1], "scheme"));

        auth_data.setHTTPAuthenticationServerName(server);
        auth_data.setHTTPAuthenticationScheme(scheme);
    }
    else
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected ASTAuthenticationData structure");
    }

    return auth_data;
}

}
