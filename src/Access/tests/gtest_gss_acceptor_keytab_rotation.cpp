#include "config.h"

#if USE_SSL

#include <Access/GSSAcceptor.h>
#include <Common/Kerberos/GSSKerberosContext.h>
#include <Common/Kerberos/GSSReplayCache.h>
#include <Common/Kerberos/KDCClient.h>
#include <Common/Kerberos/Keytab.h>
#include <Common/Kerberos/tests/KerberosFakeKDC.h>
#include <Common/Kerberos/tests/KerberosTestConfig.h>
#include <Common/Logger.h>
#include <base/scope_guard.h>

#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>

using namespace DB;
using namespace DB::Kerberos;

TEST(GSSAcceptorKeytabRotation, NewKeyOfTheKeytabIsUsedByTheNextHandshake)
{
    /// The keytab is read for every handshake: after a rotation of the key of the service, new tickets are accepted.
    const PrincipalName alice = PrincipalName::parse("alice@TEST.REALM");
    const PrincipalName service = PrincipalName::parse("HTTP/host.test@TEST.REALM");
    const EncryptionKey alice_key = generateRandomKey(FakeKDC::AES256);
    const EncryptionKey old_key = generateRandomKey(FakeKDC::AES256);
    const EncryptionKey new_key = generateRandomKey(FakeKDC::AES256);

    FakeKDC::FakeRealm realm{"TEST.REALM"};
    FakeKDC::FakeKDCServer server{[&](std::string_view request) { return realm.handle(request); }};
    const ScopedCurrentKerberosConfig kerberos_config{FakeKDC::makeConfig({{"TEST.REALM", {server.getPort()}}})};
    realm.addClientKey(alice, alice_key);
    realm.addServiceKey(service, old_key);

    String directory = (std::filesystem::temp_directory_path() / "gss_acceptor_keytab_rotation_XXXXXX").string();
    ASSERT_NE(::mkdtemp(directory.data()), nullptr);
    const String keytab_path = directory + "/http.keytab";
    SCOPE_EXIT({
        std::error_code error;
        std::filesystem::remove_all(directory, error);
    });
    std::ofstream(keytab_path, std::ios::binary | std::ios::trunc) << FakeKDC::makeKeytab({{service, {old_key, 1}}});

    const KDCClient kdc_client(Config::getCurrent());
    const Credential ticket_granting_ticket
        = kdc_client.getInitialCredential(Keytab::parse(FakeKDC::makeKeytab({{alice, {alice_key, 1}}})), alice);
    const Credential old_ticket = kdc_client.getServiceTicket(ticket_granting_ticket, service).ticket;

    /// The replay cache of the process refuses authenticators made before it existed.
    GSSReplayCache::getProcessWide();
    const auto log = getLogger("GSSAcceptorKeytabRotation");
    GSSAcceptorContext context({.principal = service.toString(), .realm = "", .keytab = keytab_path});
    context.processToken(GSSKerberosInitiator(old_ticket, GSSFlag::MUTUAL).step(""), log);
    EXPECT_FALSE(context.isFailed());

    realm.addServiceKey(service, new_key);
    std::ofstream(keytab_path, std::ios::binary | std::ios::trunc) << FakeKDC::makeKeytab({{service, {new_key, 1}}});
    const Credential new_ticket = kdc_client.getServiceTicket(ticket_granting_ticket, service).ticket;

    context.processToken(GSSKerberosInitiator(new_ticket, GSSFlag::MUTUAL).step(""), log);
    EXPECT_FALSE(context.isFailed());
    context.processToken(GSSKerberosInitiator(old_ticket, GSSFlag::MUTUAL).step(""), log);
    EXPECT_TRUE(context.isFailed());
}

#endif
