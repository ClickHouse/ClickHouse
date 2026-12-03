//
// Utility.cpp
//
// Library: NetSSL_OpenSSL
// Package: SSLCore
// Module:  Utility
//
// Copyright (c) 2006-2009, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//


#include "Poco/Net/Utility.h"
#include "Poco/Net/SSLException.h"
#include "Poco/String.h"
#include "Poco/Util/OptionException.h"
#include <memory>
#include <openssl/err.h>
#include <openssl/x509_vfy.h>


namespace Poco {
namespace Net {


Context::VerificationMode Utility::convertVerificationMode(const std::string& vMode)
{
	std::string mode = Poco::toLower(vMode);
	Context::VerificationMode verMode = Context::VERIFY_STRICT;

	if (mode == "none")
		verMode = Context::VERIFY_NONE;
	else if (mode == "relaxed")
		verMode = Context::VERIFY_RELAXED;
	else if (mode == "strict")
		verMode = Context::VERIFY_STRICT;
	else if (mode == "once")
		verMode = Context::VERIFY_ONCE;
	else
		throw Poco::InvalidArgumentException("Invalid verification mode. Should be relaxed, strict or once but got", vMode);

	return verMode;
}


std::string Utility::convertCertificateError(long errCode)
{
	std::string errMsg(X509_verify_cert_error_string(errCode));
	return errMsg;
}


std::string Utility::getLastError()
{
	unsigned long errCode = ERR_get_error();
	if (errCode != 0)
	{
		char buffer[256];
		ERR_error_string_n(errCode, buffer, sizeof(buffer));
		return std::string(buffer);
	}
	else return "No error";
}


void Utility::clearErrorStack()
{
	ERR_clear_error();
}


namespace
{

bool isIdentityMismatch(int error)
{
	return error == X509_V_ERR_HOSTNAME_MISMATCH || error == X509_V_ERR_IP_ADDRESS_MISMATCH;
}


/// Lets every error of the verification through, except that the certificate is issued for another identity.
int verifyOnlyIdentity(int ok, X509_STORE_CTX * store)
{
	return ok || !isIdentityMismatch(X509_STORE_CTX_get_error(store));
}


/// OpenSSL 4.1 deprecates `X509_check_host` and `X509_check_ip_asc`: an identity is checked only as a part
/// of the verification of a certificate. So the certificate is verified against an empty trust store, with
/// the identity in the parameters of the verification and a callback that ignores every other error.
template <typename SetIdentity>
bool certificateMatchesIdentity(X509 * certificate, SetIdentity && set_identity)
{
	std::unique_ptr<X509_STORE, decltype(&X509_STORE_free)> store(X509_STORE_new(), &X509_STORE_free);
	std::unique_ptr<X509_STORE_CTX, decltype(&X509_STORE_CTX_free)> context(X509_STORE_CTX_new(), &X509_STORE_CTX_free);
	if (!store || !context || X509_STORE_CTX_init(context.get(), store.get(), certificate, nullptr) != 1)
		throw SSLException("Cannot check the names of a certificate", Utility::getLastError());

	if (!set_identity(X509_STORE_CTX_get0_param(context.get())))
		return false;

	X509_STORE_CTX_set_verify_cb(context.get(), verifyOnlyIdentity);
	if (X509_verify_cert(context.get()) == 1)
		return true;

	const int error = X509_STORE_CTX_get_error(context.get());
	if (isIdentityMismatch(error))
		return false;
	throw SSLException("Cannot check the names of a certificate", X509_verify_cert_error_string(error));
}

}


bool Utility::certificateMatchesHost(X509 * certificate, const std::string & host, unsigned int flags)
{
	return certificateMatchesIdentity(certificate, [&](X509_VERIFY_PARAM * param)
	{
		X509_VERIFY_PARAM_set_hostflags(param, flags);
		if (X509_VERIFY_PARAM_set1_host(param, host.data(), host.size()) != 1)
			throw SSLException("Cannot check the names of a certificate", Utility::getLastError());
		return true;
	});
}


bool Utility::certificateMatchesIPAddress(X509 * certificate, const std::string & address)
{
	return certificateMatchesIdentity(certificate, [&](X509_VERIFY_PARAM * param)
	{
		return X509_VERIFY_PARAM_set1_ip_asc(param, address.c_str()) == 1;
	});
}


} } // namespace Poco::Net
