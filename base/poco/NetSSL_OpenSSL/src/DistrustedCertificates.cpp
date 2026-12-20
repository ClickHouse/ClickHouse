//
// DistrustedCertificates.cpp
//
// Library: NetSSL_OpenSSL
// Package: SSLCore
// Module:  DistrustedCertificates
//
// Copyright (c) 2026, ClickHouse, Inc.
//
// SPDX-License-Identifier:	BSL-1.0
//


#include "Poco/Net/DistrustedCertificates.h"
#include "Poco/Net/SSLException.h"
#include "Poco/String.h"
#include "Poco/Util/AbstractConfiguration.h"
#include "Poco/Util/Application.h"
#include <algorithm>
#include <array>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include <openssl/evp.h>
#include <openssl/x509_vfy.h>


namespace
{
	using SPKIHash = std::array<unsigned char, 32>;

	constexpr int hexDigit(char c)
	{
		if (c >= '0' && c <= '9')
			return c - '0';
		if (c >= 'A' && c <= 'F')
			return c - 'A' + 10;
		if (c >= 'a' && c <= 'f')
			return c - 'a' + 10;
		return -1;
	}

	constexpr std::optional<SPKIHash> parseSPKIHash(std::string_view hex)
	{
		SPKIHash result{};
		if (hex.size() != 2 * result.size())
			return std::nullopt;
		for (size_t i = 0; i < result.size(); ++i)
		{
			int high = hexDigit(hex[2 * i]);
			int low = hexDigit(hex[2 * i + 1]);
			if (high < 0 || low < 0)
				return std::nullopt;
			result[i] = static_cast<unsigned char>(high << 4 | low);
		}
		return result;
	}

	consteval SPKIHash fromHex(const char (&hex)[65])
	{
		std::optional<SPKIHash> result = parseSPKIHash(std::string_view(hex, 64));
		if (!result)
			throw "Invalid hex digit";
		return *result;
	}

	/// SHA-256 of the DER-encoded `SubjectPublicKeyInfo` of every distrusted key.
	constexpr SPKIHash distrusted_keys[] =
	{
		/// eMudhra: the private keys of the intermediate CAs below, issued in 2025, can be recovered
		/// from their certificates. Each of them is issued by `emSign Root TLS CA - G3` or `emSign Root CS CA - G3`
		/// and cross-signed by Sectigo `AAA Certificate Services`; the cross-signed certificates have the same keys.
		/// The roots that issued or cross-signed them are distrusted as well.
		/// https://emudhra.we-have-a-problem.com/
		fromHex("EBED6475C2C2D80FCB199F3FE8DD6E6B3CE60B77EB15D4E42C3DEC0C6F5B5105"), /// EM DV TLS CA - G3B
		fromHex("43BFFA19D6EF651451F6841E019931E96F6F2EAEFF28AB4B6F1CE4576DE2717B"), /// EM OV TLS CA - G3B
		fromHex("E0254C7FCDC265E2F0F8A428DABB75AB4AE039B4872D62F5EE57F0877D5A8A41"), /// EM EV TLS CA - G3B
		fromHex("49DD353DC2B919A3770645117D0E60C16115E7D1BC259EEFE734B00EA434FE5F"), /// EM DV TLS CA - G3C
		fromHex("63ECEFEE431D49523BC1136C4E72D0206A477086CAF606CD5CF025686C109CF8"), /// EM OV TLS CA - G3C
		fromHex("5C0660A2B164910D8FF589C18E14552E9E0EC237DCEFE2CB736D41A4811F81A0"), /// EM EV TLS CA - G3C
		fromHex("EC4FFA1AD0AC88081314B7AAFFEF6A91F97CD57291BB5BA686C5415F5EB4F6B6"), /// EM OV CS CA - G3B
		fromHex("92C063D67E8F14DB71D288E11266FFDAF69CBF115F7BAB14F3BC2F68D25E0E30"), /// EM OV CS CA - G3C
		fromHex("C619E4780ED8E0ABEDA24AD732567DE4383A7EA941338F6D1A7D1B49AC792FE9"), /// emSign Root TLS CA - G3
		fromHex("0A6C2B2CA5B364207954171987AC9D2178561569D8205457E77CA90C32EDE282"), /// emSign Root CS CA - G3
		fromHex("8D417DB2DD8BF5E3084D1E3F196D583849D81BDD4C00C70B9D39369E96B8C782"), /// emSign ECC Root CA - G3
	};

	/// `openSSL.distrustedPublicKeys`. Not destroyed: the verify callback can still run on other threads during exit.
	[[clang::no_destroy]] std::mutex configured_keys_mutex;
	[[clang::no_destroy]] std::vector<SPKIHash> configured_keys;
	bool configured_keys_loaded = false;
}


namespace Poco {
namespace Net {


/// A program can verify a certificate before it creates its first Poco context, e.g. `clickhouse local` running `postgresql()`.
static void seedDistrustedPublicKeys()
{
	{
		std::lock_guard lock(configured_keys_mutex);
		if (configured_keys_loaded)
			return;
	}

	/// Without an application (library use) only an explicit load applies.
	if (Poco::Util::Application * application = Poco::Util::Application::instanceRawPtr())
		loadDistrustedPublicKeys(application->config(), /* only_if_not_loaded = */ true);
}


int checkDistrustedCertificate(const X509 * certificate) noexcept
{
	/// An invalid configured list rejects every certificate. A Poco context reports the configuration error itself.
	try
	{
		seedDistrustedPublicKeys();
	}
	catch (...)
	{
		return X509_V_ERR_UNSPECIFIED;
	}

	const X509_PUBKEY * key = X509_get_X509_PUBKEY(certificate);
	if (key == nullptr)
		return X509_V_ERR_UNSPECIFIED;

	/// Not `X509_pubkey_digest`: it hashes only the key bits, without the algorithm identifier.
	unsigned char * der = nullptr;
	int der_size = i2d_X509_PUBKEY(key, &der);
	if (der_size <= 0)
		return X509_V_ERR_OUT_OF_MEM;

	SPKIHash hash;
	unsigned int hash_size = 0;
	int ok = EVP_Digest(der, der_size, hash.data(), &hash_size, EVP_sha256(), nullptr);
	OPENSSL_free(der);
	if (ok != 1 || hash_size != hash.size())
		return X509_V_ERR_UNSPECIFIED;

	if (std::find(std::begin(distrusted_keys), std::end(distrusted_keys), hash) != std::end(distrusted_keys))
		return X509_V_ERR_CERT_REVOKED;

	std::lock_guard lock(configured_keys_mutex);
	if (std::find(configured_keys.begin(), configured_keys.end(), hash) != configured_keys.end())
		return X509_V_ERR_CERT_REVOKED;

	return X509_V_OK;
}


static SSLException fromZooKeeperError(const std::string & path)
{
	return SSLException("Configuration error: " + path + " comes from ZooKeeper (from_zk), which is read over a connection "
		"that the list has to check. Write the key into the configuration file");
}


static std::vector<SPKIHash> parseDistrustedPublicKeys(const Poco::Util::AbstractConfiguration & config)
{
	const std::string prefix = "openSSL.distrustedPublicKeys";
	/// Only an element that was not substituted keeps `from_zk`: `checkDistrustedPublicKeysNotFromZooKeeper` covers the rest.
	if (config.has(prefix + "[@from_zk]"))
		throw fromZooKeeperError(prefix);

	Poco::Util::AbstractConfiguration::Keys names;
	config.keys(prefix, names);
	if (names.empty() && !Poco::trim(config.getString(prefix, "")).empty())
		throw SSLException("Configuration error: " + prefix + " must contain one 'sha256' element per key");

	std::vector<SPKIHash> keys;
	for (const std::string & name : names)
	{
		if (config.has(prefix + "." + name + "[@from_zk]"))
			throw fromZooKeeperError(prefix + "." + name);
		if (config.has(prefix + "." + name + "[@encrypted_by]"))
			throw SSLException("Configuration error: " + prefix + "." + name + " cannot be encrypted (encrypted_by): not every "
				"program that reads the list decrypts its configuration. Write the hash itself");

		if (name != "sha256" && !name.starts_with("sha256["))
			throw SSLException("Configuration error: unknown element " + prefix + "." + name + ", expected 'sha256'");

		const std::string value = Poco::trim(config.getString(prefix + "." + name));
		std::optional<SPKIHash> hash = parseSPKIHash(value);
		if (!hash)
			throw SSLException("Configuration error: " + prefix + "." + name + " must be the SHA-256 of a DER-encoded "
				"SubjectPublicKeyInfo as 64 hexadecimal digits, got '" + value + "'");
		keys.push_back(*hash);
	}
	return keys;
}


/// The elements of `openSSL.distrustedPublicKeys` with their values, in order.
static std::vector<std::pair<std::string, std::string>> distrustedPublicKeysElements(const Poco::Util::AbstractConfiguration & config)
{
	const std::string prefix = "openSSL.distrustedPublicKeys";
	Poco::Util::AbstractConfiguration::Keys names;
	config.keys(prefix, names);
	std::vector<std::pair<std::string, std::string>> elements;
	for (const std::string & name : names)
		elements.emplace_back(name, Poco::trim(config.getString(prefix + "." + name)));
	return elements;
}


void checkDistrustedPublicKeysNotFromZooKeeper(
	const Poco::Util::AbstractConfiguration & without_zookeeper, const Poco::Util::AbstractConfiguration & with_zookeeper)
{
	if (distrustedPublicKeysElements(without_zookeeper) != distrustedPublicKeysElements(with_zookeeper))
		throw SSLException("Configuration error: openSSL.distrustedPublicKeys differs from the one in the configuration files "
			"without ZooKeeper. It cannot come from ZooKeeper (from_zk), which is read over a connection that the list has to "
			"check, or from the preprocessed configuration that the server starts with while ZooKeeper is unavailable. Write "
			"the keys into the configuration file");
}


void validateDistrustedPublicKeys(const Poco::Util::AbstractConfiguration & config)
{
	parseDistrustedPublicKeys(config);
}


void loadDistrustedPublicKeys(const Poco::Util::AbstractConfiguration & config, bool only_if_not_loaded)
{
	if (only_if_not_loaded)
	{
		std::lock_guard lock(configured_keys_mutex);
		if (configured_keys_loaded)
			return;
	}

	std::vector<SPKIHash> keys = parseDistrustedPublicKeys(config);

	std::lock_guard lock(configured_keys_mutex);
	if (only_if_not_loaded && configured_keys_loaded)
		return;
	configured_keys.swap(keys);
	configured_keys_loaded = true;
}


/// Not `noexcept`: the type of the callback that OpenSSL calls.
static int distrustedCertificateCallback(const X509 * certificate)
{
	return checkDistrustedCertificate(certificate);
}


void installDistrustedCertificateCheck()
{
	X509_set_distrusted_cert_cb(&distrustedCertificateCallback);
}


} } // namespace Poco::Net
