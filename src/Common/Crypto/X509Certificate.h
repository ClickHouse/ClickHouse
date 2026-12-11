#pragma once

#include <Common/Exception.h>

#include <boost/container/flat_set.hpp>

#include "config.h"

#if USE_SSL
#    include <openssl/bio.h>
#    include <openssl/crypto.h>
#    include <openssl/err.h>
#    include <openssl/pem.h>
#    include <openssl/x509.h>
#    include <openssl/x509v3.h>
#    include <Common/OpenSSLHelpers.h>
#endif

#include <memory>

namespace DB
{


#if USE_SSL
class X509Certificate
{
    using BIO_ptr = std::unique_ptr<BIO, decltype(&BIO_free)>;

public:
    using List = std::vector<X509Certificate>;
    constexpr static size_t NAME_BUFFER_SIZE = 256;

    explicit X509Certificate(X509 * cert_);
    explicit operator X509 *() const;

    X509Certificate & operator=(X509Certificate && other) noexcept;
    X509Certificate(X509Certificate && other) noexcept;

    X509Certificate(const X509Certificate &) = delete;
    X509Certificate & operator=(const X509Certificate &) = delete;

    ~X509Certificate();

    explicit X509Certificate(const std::string & path);

    static X509Certificate::List fromFile(const std::string & path);
    static X509Certificate::List fromBuffer(const std::string & buffer);

    [[nodiscard]] uint64_t version() const;
    [[nodiscard]] std::string serialNumber() const;
    [[nodiscard]] std::string signatureAlgorithm() const;
    [[nodiscard]] std::string issuerName() const;
    [[nodiscard]] std::string subjectName() const;
    [[nodiscard]] std::string issuerName(unsigned nid) const;
    [[nodiscard]] std::string subjectName(unsigned nid) const;
    [[nodiscard]] std::string commonName() const;
    [[nodiscard]] std::string publicKeyAlgorithm() const;
    [[nodiscard]] std::string validFrom() const;
    [[nodiscard]] std::string expiresOn() const;

    /// Validity period as Unix timestamps (seconds since epoch).
    [[nodiscard]] time_t notBefore() const;
    [[nodiscard]] time_t notAfter() const;

    class Subjects
    {
    public:
        using container = boost::container::flat_set<String>;
        enum class Type
        {
            CN,
            SAN
        };

    private:
        std::array<container, size_t(Type::SAN) + 1> subjects;

        static void canonicalizeSANTypePrefix(String & subject);

    public:
        [[nodiscard]] const container & at(Type type_) const;
        bool empty();

        void insert(const String & subject_type_, String && subject);
        /// A SAN subject with a recognized type prefix ("DNS:", "URI:", "EMAIL:") in any case
        /// is stored with the prefix in canonical uppercase form.
        void insert(Type type_, String && subject);

        static X509Certificate::Subjects::Type parseSubjectType(const String & type_);
        String toString(X509Certificate::Subjects::Type type_);

        bool operator==(const X509Certificate::Subjects & rhs) const;
    };

    [[nodiscard]] Subjects extractAllSubjects() const;

private:
    X509 * certificate;
};
#endif

}
