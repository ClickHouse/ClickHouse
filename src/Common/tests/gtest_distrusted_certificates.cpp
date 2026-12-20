#include "config.h"

#if USE_SSL

#include <gtest/gtest.h>

#include <Common/Config/ConfigHelper.h>
#include <base/scope_guard.h>

#include <Poco/Net/Context.h>
#include <Poco/Net/DistrustedCertificates.h>
#include <Poco/Net/SSLException.h>
#include <Poco/Util/XMLConfiguration.h>

#include <openssl/pem.h>
#include <openssl/ssl.h>
#include <openssl/x509_vfy.h>

#include <fmt/format.h>

#include <memory>
#include <string_view>
#include <utility>


namespace
{

/// `emSign ECC Root CA - G3`, distrusted.
constexpr std::string_view emsign_ecc_root_g3 = R"(
-----BEGIN CERTIFICATE-----
MIICTjCCAdOgAwIBAgIKPPYHqWhwDtqLhDAKBggqhkjOPQQDAzBrMQswCQYDVQQG
EwJJTjETMBEGA1UECxMKZW1TaWduIFBLSTElMCMGA1UEChMcZU11ZGhyYSBUZWNo
bm9sb2dpZXMgTGltaXRlZDEgMB4GA1UEAxMXZW1TaWduIEVDQyBSb290IENBIC0g
RzMwHhcNMTgwMjE4MTgzMDAwWhcNNDMwMjE4MTgzMDAwWjBrMQswCQYDVQQGEwJJ
TjETMBEGA1UECxMKZW1TaWduIFBLSTElMCMGA1UEChMcZU11ZGhyYSBUZWNobm9s
b2dpZXMgTGltaXRlZDEgMB4GA1UEAxMXZW1TaWduIEVDQyBSb290IENBIC0gRzMw
djAQBgcqhkjOPQIBBgUrgQQAIgNiAAQjpQy4LRL1KPOxst3iAhKAnjlfSU2fySU0
WXTsuwYc58Byr+iuL+FBVIcUqEqy6HyC5ltqtdyzdc6LBtCGI79G1Y4PPwT01xyS
fvalY8L1X44uT6EYGQIrMgqCZH0Wk9GjQjBAMB0GA1UdDgQWBBR8XQKEE9TMipuB
zhccLikenEhjQjAOBgNVHQ8BAf8EBAMCAQYwDwYDVR0TAQH/BAUwAwEB/zAKBggq
hkjOPQQDAwNpADBmAjEAvvNhzwIQHWSVB7gYboiFBS+DCBeQyh+KTOgNG3qxrdWB
CUfvO6wIBHxcmbHtRwfSAjEAnbpV/KlK6O3t5nYBQnvI+GDZjVGLVTv7jHvrZQnD
+JbNR6iC8hZVdyR+EhCVBCyj
-----END CERTIFICATE-----

)";

/// `EM DV TLS CA - G3B` cross-signed by `AAA Certificate Services`, distrusted by the key of the certificate issued by `emSign Root TLS CA - G3`.
constexpr std::string_view em_dv_tls_ca_g3b_cross_signed = R"(
-----BEGIN CERTIFICATE-----
MIIDzjCCAragAwIBAgIRAKAk/fS6Zlx4XOSgIEg4WLcwDQYJKoZIhvcNAQELBQAw
ezELMAkGA1UEBhMCR0IxGzAZBgNVBAgMEkdyZWF0ZXIgTWFuY2hlc3RlcjEQMA4G
A1UEBwwHU2FsZm9yZDEaMBgGA1UECgwRQ29tb2RvIENBIExpbWl0ZWQxITAfBgNV
BAMMGEFBQSBDZXJ0aWZpY2F0ZSBTZXJ2aWNlczAeFw0yNTA1MTQwMDAwMDBaFw0y
ODEyMzEyMzU5NTlaMD8xCzAJBgNVBAYTAk5MMRMwEQYDVQQKDAplTXVkaHJhIEJW
MRswGQYDVQQDDBJFTSBEViBUTFMgQ0EgLSBHM0IwdjAQBgcqhkjOPQIBBgUrgQQA
IgNiAATnntnASpdzxHNeUREdqFrCvV5kqzdLgOEsvCA47B5PDjuBL8mFnh5nr7BO
L4vJf3SFumWqkR7opORbYtXMA9Vr5nizw4y03JN8okYOI4RTyJKTXSnUT5HhVga2
PM7atGijggE1MIIBMTAfBgNVHSMEGDAWgBSgEQojPpbxB+zirynvgqV/0DCktDAd
BgNVHQ4EFgQU4h4v5xwZOQ5VS2LBICRXNSSKJRQwDgYDVR0PAQH/BAQDAgEGMBIG
A1UdEwEB/wQIMAYBAf8CAQAwHQYDVR0lBBYwFAYIKwYBBQUHAwEGCCsGAQUFBwMC
MDEGA1UdIAQqMCgwCAYGZ4EMAQIBMA0GCysGAQQBg44hAQABMA0GCysGAQQBg44h
AQJkMEMGA1UdHwQ8MDowOKA2oDSGMmh0dHA6Ly9jcmwuY29tb2RvY2EuY29tL0FB
QUNlcnRpZmljYXRlU2VydmljZXMuY3JsMDQGCCsGAQUFBwEBBCgwJjAkBggrBgEF
BQcwAYYYaHR0cDovL29jc3AuY29tb2RvY2EuY29tMA0GCSqGSIb3DQEBCwUAA4IB
AQBzQ1IoqpdotM6gFrR4Q3YrKifOLeaj5XXunldpVE/vZn2TxC2y0s8oYiLR5ICE
wqVXSB7N6BM1Mp+Nif7Jbhb2IswAfSR4Iik8+B0iRmi7lYoNlycCgHjmsjOmZaxM
QkPmjXAJbG5f4V41OsvJZmS7lI3r0IuvEDVX3GAZ13on6IImSs9ybNpHQ7NCqkMQ
7wH4uAO1dtpFycgJSdHaCOhHjrox2BTYGLdpUrYwY3EOAjlZ8UGgsxs7mG+xquMl
bN1LFURwfnkVMP3T/DBIZ/ys2+lNFyxK3FlArrV4/000uTnVB1lO8oGORYdXoT5V
GUyRCEIDhF5TBUuKF4E3kf1h
-----END CERTIFICATE-----)";

/// `emSign Root CA - G1`, not affected.
constexpr std::string_view emsign_root_g1 = R"(
-----BEGIN CERTIFICATE-----
MIIDlDCCAnygAwIBAgIKMfXkYgxsWO3W2DANBgkqhkiG9w0BAQsFADBnMQswCQYD
VQQGEwJJTjETMBEGA1UECxMKZW1TaWduIFBLSTElMCMGA1UEChMcZU11ZGhyYSBU
ZWNobm9sb2dpZXMgTGltaXRlZDEcMBoGA1UEAxMTZW1TaWduIFJvb3QgQ0EgLSBH
MTAeFw0xODAyMTgxODMwMDBaFw00MzAyMTgxODMwMDBaMGcxCzAJBgNVBAYTAklO
MRMwEQYDVQQLEwplbVNpZ24gUEtJMSUwIwYDVQQKExxlTXVkaHJhIFRlY2hub2xv
Z2llcyBMaW1pdGVkMRwwGgYDVQQDExNlbVNpZ24gUm9vdCBDQSAtIEcxMIIBIjAN
BgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAk0u76WaK7p1b1TST0Bsew+eeuGQz
f2N4aLTNLnF115sgxk0pvLZoYIr3IZpWNVrzdr3YzZr/k1ZLpVkGoZM0Kd0WNHVO
8oG0x5ZOrRkVUkr+PHB1cM2vK6sVmjM8qrOLqs1D/fXqcP/tzxE7lM5OMhbTI0Aq
d7OvPAEsbO2ZLIvZTmmYsvePQbAyeGHWDV/D+qJAkh1cF+ZwPjXnorfCYuKrpDhM
tTk1b+oDafo6VGiFbdbyL0NVHpENDtjVaqSW0RM8LHhQ6DqS0hdW5TUaQBw+jSzt
Od9C4INBdN+jzcKGYEho42kLVACL5HZpIQ15TjQIXhTCzLG3rdd8cIrHhQIDAQAB
o0IwQDAdBgNVHQ4EFgQU++8Nhp6w492pufEhF38+/PB3KxowDgYDVR0PAQH/BAQD
AgEGMA8GA1UdEwEB/wQFMAMBAf8wDQYJKoZIhvcNAQELBQADggEBAFn/8oz1h31x
PaOfG1vR2vjTnGs2vZupYeveFix0PZ7mddrXuqe8QhfnPZHr5X3dPpzxz5KsbEjM
wiI/aTvFthUvozXGaCocV685743QNcMYDHsAVhzNixl03r4PEuDQqqE/AjSxcM6d
GNYIAwlG7mDgfrbESQRRfXBgvKqy/3lyeqYdPV8q+Mri/Tm3R7nrft8EI6/6nAYH
6ftjk4BAtcZsCjEozgyfz7MjNYBBjWzEN3uBL4ChQEKF6dk4jeihU80Bv2noWgby
RQuQ+q7hv53yrlc8pa6yVvSLZUDp/TGBLPQ5Cdjua6e0ph0VpZj3AYHYhX3zUVxx
iN66zB+Afko=
-----END CERTIFICATE-----

)";

using X509Ptr = std::unique_ptr<X509, decltype(&X509_free)>;

X509Ptr parseCertificate(std::string_view pem)
{
    std::unique_ptr<BIO, decltype(&BIO_free)> bio(BIO_new_mem_buf(pem.data(), static_cast<int>(pem.size())), BIO_free);
    X509Ptr certificate(PEM_read_bio_X509(bio.get(), nullptr, nullptr, nullptr), X509_free);
    EXPECT_NE(certificate, nullptr);
    return certificate;
}

/// Verifies a trusted self-signed certificate the same way a TLS connection of a Poco context does it.
int verifyTrustedRoot(std::string_view pem)
{
    /// A program installs the check at its start, this test binary does not.
    Poco::Net::installDistrustedCertificateCheck();

    Poco::Net::Context context(Poco::Net::Context::CLIENT_USE, Poco::Net::Context::Params{});
    X509Ptr certificate = parseCertificate(pem);
    X509_STORE * store = SSL_CTX_get_cert_store(context.sslContext());
    EXPECT_EQ(X509_STORE_add_cert(store, certificate.get()), 1);

    std::unique_ptr<X509_STORE_CTX, decltype(&X509_STORE_CTX_free)> store_ctx(X509_STORE_CTX_new(), X509_STORE_CTX_free);
    EXPECT_EQ(X509_STORE_CTX_init(store_ctx.get(), store, certificate.get(), nullptr), 1);
    X509_STORE_CTX_set_verify_cb(store_ctx.get(), SSL_CTX_get_verify_callback(context.sslContext()));

    if (X509_verify_cert(store_ctx.get()) == 1)
        return X509_V_OK;
    return X509_STORE_CTX_get_error(store_ctx.get());
}

/// Verifies a trusted self-signed certificate with OpenSSL alone, as a library with its own context does it.
/// Returns the result of `X509_verify_cert` and the error.
std::pair<int, int> verifyWithOpenSSL(std::string_view pem, X509_STORE_CTX_verify_cb callback = nullptr)
{
    std::unique_ptr<X509_STORE, decltype(&X509_STORE_free)> store(X509_STORE_new(), X509_STORE_free);
    X509Ptr certificate = parseCertificate(pem);
    EXPECT_EQ(X509_STORE_add_cert(store.get(), certificate.get()), 1);

    std::unique_ptr<X509_STORE_CTX, decltype(&X509_STORE_CTX_free)> store_ctx(X509_STORE_CTX_new(), X509_STORE_CTX_free);
    EXPECT_EQ(X509_STORE_CTX_init(store_ctx.get(), store.get(), certificate.get(), nullptr), 1);
    if (callback)
        X509_STORE_CTX_set_verify_cb(store_ctx.get(), callback);

    int result = X509_verify_cert(store_ctx.get());
    return {result, X509_STORE_CTX_get_error(store_ctx.get())};
}

void loadConfiguredKeys(std::string_view keys)
{
    Poco::Net::loadDistrustedPublicKeys(*DB::ConfigHelper::createFromXMLString(
        fmt::format("<clickhouse><openSSL><distrustedPublicKeys>{}</distrustedPublicKeys></openSSL></clickhouse>", keys)));
}

}


TEST(DistrustedCertificates, Check)
{
    EXPECT_EQ(Poco::Net::checkDistrustedCertificate(parseCertificate(emsign_ecc_root_g3).get()), X509_V_ERR_CERT_REVOKED);
    EXPECT_EQ(Poco::Net::checkDistrustedCertificate(parseCertificate(em_dv_tls_ca_g3b_cross_signed).get()), X509_V_ERR_CERT_REVOKED);
    EXPECT_EQ(Poco::Net::checkDistrustedCertificate(parseCertificate(emsign_root_g1).get()), X509_V_OK);
}

TEST(DistrustedCertificates, RejectedEvenIfTrusted)
{
    EXPECT_EQ(verifyTrustedRoot(emsign_ecc_root_g3), X509_V_ERR_CERT_REVOKED);
    EXPECT_EQ(verifyTrustedRoot(emsign_root_g1), X509_V_OK);
}

TEST(DistrustedCertificates, FromConfiguration)
{
    auto load = [](std::string_view keys, bool only_if_not_loaded = false)
    {
        auto config = DB::ConfigHelper::createFromXMLString(
            fmt::format("<clickhouse><openSSL><distrustedPublicKeys>{}</distrustedPublicKeys></openSSL></clickhouse>", keys));
        Poco::Net::loadDistrustedPublicKeys(*config, only_if_not_loaded);
    };
    auto validate = [](std::string_view keys)
    {
        Poco::Net::validateDistrustedPublicKeys(*DB::ConfigHelper::createFromXMLString(
            fmt::format("<clickhouse><openSSL><distrustedPublicKeys>{}</distrustedPublicKeys></openSSL></clickhouse>", keys)));
    };
    auto check = [](std::string_view pem) { return Poco::Net::checkDistrustedCertificate(parseCertificate(pem).get()); };

    load("");
    SCOPE_EXIT(load(""));
    EXPECT_EQ(check(emsign_root_g1), X509_V_OK);

    /// The second key is the SHA-256 of the `SubjectPublicKeyInfo` of `emSign Root CA - G1`, in lowercase.
    load(R"(
        <sha256>0000000000000000000000000000000000000000000000000000000000000000</sha256>
        <sha256> 376a1a7082a593dccc20d561d119e9ab8d30f11cc321d0a37fa41f0df284e01c </sha256>)");
    EXPECT_EQ(check(emsign_root_g1), X509_V_ERR_CERT_REVOKED);
    EXPECT_EQ(check(emsign_ecc_root_g3), X509_V_ERR_CERT_REVOKED);

    /// An invalid list is rejected, and the loaded one is kept.
    for (std::string_view invalid : {
             "<sha256>376a1a7082a593dccc20d561d119e9ab8d30f11cc321d0a37fa41f0df284e01</sha256>",
             "<sha256>376a1a7082a593dccc20d561d119e9ab8d30f11cc321d0a37fa41f0df284e01g</sha256>",
             "<sha256>37:6a:1a:70:82:a5:93:dc:cc:20:d5:61:d1:19:e9:ab:8d:30:f1:1c:c3:21:d0:a3:7f:a4:1f:0d:f2:84:e0:1c</sha256>",
             "<sha265>376a1a7082a593dccc20d561d119e9ab8d30f11cc321d0a37fa41f0df284e01c</sha265>",
             /// A `from_zk` substitution that did not happen, e.g. because the node does not exist.
             R"(<sha256 from_zk="/missing_node"/>)",
             R"(<include from_zk="/missing_node"/>)",
             R"(<sha256 from_zk="/missing_node" replace="1">376a1a7082a593dccc20d561d119e9ab8d30f11cc321d0a37fa41f0df284e01c</sha256>)",
             /// Decrypted only by the server and Keeper, so it is rejected everywhere.
             R"(<sha256 encrypted_by="AES_128_GCM_SIV">376a1a7082a593dccc20d561d119e9ab8d30f11cc321d0a37fa41f0df284e01c</sha256>)",
             "376a1a7082a593dccc20d561d119e9ab8d30f11cc321d0a37fa41f0df284e01c"})
    {
        EXPECT_THROW(load(invalid), Poco::Net::SSLException) << invalid;
        EXPECT_THROW(validate(invalid), Poco::Net::SSLException) << invalid;
        EXPECT_EQ(check(emsign_root_g1), X509_V_ERR_CERT_REVOKED) << invalid;
    }

    /// Validation does not replace the list.
    validate("");
    EXPECT_EQ(check(emsign_root_g1), X509_V_ERR_CERT_REVOKED);

    /// The first context of a program does not replace a list that the program has loaded itself.
    load("", /* only_if_not_loaded = */ true);
    EXPECT_EQ(check(emsign_root_g1), X509_V_ERR_CERT_REVOKED);

    load("");
    EXPECT_EQ(check(emsign_root_g1), X509_V_OK);
    EXPECT_EQ(check(emsign_ecc_root_g3), X509_V_ERR_CERT_REVOKED);
}

TEST(DistrustedCertificates, RejectedWithoutCallback)
{
    Poco::Net::installDistrustedCertificateCheck();

    EXPECT_EQ(verifyWithOpenSSL(emsign_ecc_root_g3), std::pair(0, X509_V_ERR_CERT_REVOKED));
    EXPECT_EQ(verifyWithOpenSSL(emsign_root_g1), std::pair(1, X509_V_OK));

    /// The SHA-256 of the `SubjectPublicKeyInfo` of `emSign Root CA - G1`.
    loadConfiguredKeys("<sha256>376a1a7082a593dccc20d561d119e9ab8d30f11cc321d0a37fa41f0df284e01c</sha256>");
    SCOPE_EXIT(loadConfiguredKeys(""));
    EXPECT_EQ(verifyWithOpenSSL(emsign_root_g1), std::pair(0, X509_V_ERR_CERT_REVOKED));

    /// Like any other verification error, a callback can ignore it, and it stays the error of the verification.
    EXPECT_EQ(verifyWithOpenSSL(emsign_root_g1, [](int, X509_STORE_CTX *) { return 1; }), std::pair(1, X509_V_ERR_CERT_REVOKED));
}

TEST(DistrustedCertificates, NotFromZooKeeper)
{
    auto config = [](std::string_view open_ssl)
    { return DB::ConfigHelper::createFromXMLString(fmt::format("<clickhouse><openSSL>{}</openSSL></clickhouse>", open_ssl)); };
    const std::string list = "<distrustedPublicKeys><sha256>376a1a7082a593dccc20d561d119e9ab8d30f11cc321d0a37fa41f0df284e01c</sha256></distrustedPublicKeys>";

    EXPECT_NO_THROW(Poco::Net::checkDistrustedPublicKeysNotFromZooKeeper(*config(""), *config("")));
    EXPECT_NO_THROW(Poco::Net::checkDistrustedPublicKeysNotFromZooKeeper(*config(list), *config(list)));
    EXPECT_THROW(
        Poco::Net::checkDistrustedPublicKeysNotFromZooKeeper(*config(R"(<distrustedPublicKeys from_zk="/keys"/>)"), *config(list)),
        Poco::Net::SSLException);
    EXPECT_THROW(
        Poco::Net::checkDistrustedPublicKeysNotFromZooKeeper(
            *config(R"(<distrustedPublicKeys><sha256 from_zk="/key"/></distrustedPublicKeys>)"), *config(list)),
        Poco::Net::SSLException);

    /// A container that was not substituted is rejected like a child.
    EXPECT_THROW(
        Poco::Net::validateDistrustedPublicKeys(*config(R"(<distrustedPublicKeys from_zk="/missing_node"/>)")),
        Poco::Net::SSLException);
}

#endif
