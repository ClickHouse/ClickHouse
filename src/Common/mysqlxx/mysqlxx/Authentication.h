#pragma once

#include <string>
#include <string_view>


/** The client side of the authentication methods ("plugins") of MySQL and MariaDB:
  * what the client answers to the random data ("scramble") the server sends in its handshake.
  */
namespace mysqlxx::Authentication
{

inline constexpr std::string_view NATIVE_PASSWORD = "mysql_native_password";
inline constexpr std::string_view CACHING_SHA2_PASSWORD = "caching_sha2_password";
inline constexpr std::string_view SHA256_PASSWORD = "sha256_password";

/// The length of the scramble of all the supported methods.
inline constexpr size_t SCRAMBLE_LENGTH = 20;

bool isSupported(std::string_view method);

/// `mysql_native_password`: SHA1(password) XOR SHA1(scramble + SHA1(SHA1(password))).
/// Empty for an empty password.
std::string scrambleNativePassword(std::string_view password, std::string_view scramble);

/// `caching_sha2_password`: SHA256(password) XOR SHA256(SHA256(SHA256(password)) + scramble).
/// Empty for an empty password.
std::string scrambleCachingSHA2Password(std::string_view password, std::string_view scramble);

/// `caching_sha2_password` and `sha256_password` over a connection which is not encrypted: the password with
/// its terminating zero byte is combined with the scramble by XOR and encrypted with the RSA public key of
/// the server (in the PEM format), using the OAEP padding.
std::string encryptPassword(std::string_view password, std::string_view scramble, std::string_view public_key);

}
