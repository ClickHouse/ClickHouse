#include <Common/Kerberos/SPNEGO.h>

#include <Common/Base64.h>
#include <Common/Exception.h>
#include <Common/Hex.h>
#include <Common/Kerberos/ASN1.h>

#include <gtest/gtest.h>

#include <functional>
#include <optional>
#include <vector>

using namespace DB;
using namespace DB::Kerberos;

namespace DB::ErrorCodes
{
    extern const int KERBEROS_ERROR;
}

namespace
{

String unhexString(std::string_view hex)
{
    String result;
    result.reserve(hex.size() / 2);
    for (size_t i = 0; i + 1 < hex.size(); i += 2)
        result.push_back(static_cast<char>(unhex2(hex.data() + i)));
    return result;
}

String hex(std::string_view data)
{
    return hexString(data.data(), data.size());
}

String fromBase64Header(std::string_view header)
{
    constexpr std::string_view prefix = "Negotiate ";
    EXPECT_TRUE(header.starts_with(prefix));
    return base64Decode(String(header.substr(prefix.size())));
}

/// Samples made with MIT krb5 1.19.2 against the test bed of `tmp/own-kerberos/kdc` (`HTTP/localhost`, client `alice`).
/// Nothing here decrypts the tickets in them, so their expiry does not matter.
/// `gss_tool.py init --spnego` and the reply of `gss_tool.py accept` (MIT acceptor) to it.
/// 668 bytes
const std::string MIT_INIT_TOKEN = unhexString(
    "6082029806062b0601050502a082028c30820288a00d300b06092a864886f712010202a2820275048202716082026d06092a"
    "864886f71201020201006e82025c30820258a003020105a10302010ea20703050020000000a3820166618201623082015ea0"
    "03020105a1171b15544553542e434c49434b484f5553452e4c4f43414ca21c301aa003020101a11330111b04485454501b09"
    "6c6f63616c686f7374a382011e3082011aa003020112a103020101a282010c04820108229a99ef4f267927b3ffc7be283d20"
    "c04ae9e853ffb5d3598d8b1e514257db238ae642d19321fc390d0b52589956646571051316b30f13c0818ba97adf9528bb8a"
    "3426237fe4faa2ea77b7670883c0cfcc67fc5bafa2e1f3c1f47e38f55dad939be83699e0345b21dd038237c4401fcebe199a"
    "f4916ee7aea7717d980e42c28b27e867339e4288c861524b4b49d3a4ebfaf0713e8b381eb1ed7da173ac5ae97a91c0316c26"
    "7ff0646900d3e3226d96666db4bd964db1394385487110e62c78bff13f750664250280bbac56d86905963ba34ad79bf6f130"
    "1f9ce8410fcfad67988ac0e412f7731fad4050d42804ea6daef1ac05d4103e2b461e55872cdab7fa3a82ac7b0aab0df6b5a4"
    "81d83081d5a003020112a281cd0481ca77362845a4ad0f86afa0fb02e7ee17e8754bf7db2fdfff9cb110fced1d7c172a8f39"
    "094584102286becac8dbec4cf9dbee1d42c8eb277e60b4ae6dbef99ef33c5689fe62a201feed9c0bc3e3ef847c3bc8f08363"
    "0c28b9ccbd6558e60b2ef460e59be791fc0bc740b2a8edfb811dd4eeaeb5e65e64a06bd0649bc55a3338319149045cc8b541"
    "6dcbc0ad1507f6644141d5ed3c30dadec723186eea110f79e015366e26db865b4cc38102bf4def5a410a636ecb04155eae79"
    "9c05426cc7cd52a7a9cd73e73741ddfe3f4d")
;

/// 186 bytes
const std::string MIT_INIT_REPLY = unhexString(
    "a181b73081b4a0030a0100a10b06092a864886f712010202a2819f04819c60819906092a864886f71201020202006f818930"
    "8186a003020105a10302010fa27a3078a003020112a271046f87d66bf7243353ca5915cb876ac34cd932eb04b4b85eca6d44"
    "f7b2f82962a56b02fb551de1a182cdd2f538fb591a522b3963718a9cf116112c3f99f9cce97b050f573fc73a365151799242"
    "825e9ce60849613b71f93581f188ad52f2b4821646852d0a48b481bc146697b93ecd8c61")
;

/// `Authorization: Negotiate` header of `curl --negotiate` 7.81.0 and the `WWW-Authenticate` answer of the MIT acceptor
const std::string CURL_AUTHORIZATION = "Negotiate "
    "YIICmAYGKwYBBQUCoIICjDCCAoigDTALBgkqhkiG9xIBAgKiggJ1BIICcWCCAm0GCSqGSIb3EgECAgEAboICXDCCAligAwIBBaED"
    "AgEOogcDBQAgAAAAo4IBZmGCAWIwggFeoAMCAQWhFxsVVEVTVC5DTElDS0hPVVNFLkxPQ0FMohwwGqADAgEBoRMwERsESFRUUBsJ"
    "bG9jYWxob3N0o4IBHjCCARqgAwIBEqEDAgEBooIBDASCAQgimpnvTyZ5J7P/x74oPSDASunoU/+101mNix5RQlfbI4rmQtGTIfw5"
    "DQtSWJlWZGVxBRMWsw8TwIGLqXrflSi7ijQmI3/k+qLqd7dnCIPAz8xn/FuvouHzwfR+OPVdrZOb6DaZ4DRbId0DgjfEQB/Ovhma"
    "9JFu566ncX2YDkLCiyfoZzOeQojIYVJLS0nTpOv68HE+izgese19oXOsWul6kcAxbCZ/8GRpANPjIm2WZm20vZZNsTlDhUhxEOYs"
    "eL/xP3UGZCUCgLusVthpBZY7o0rXm/bxMB+c6EEPz61nmIrA5BL3cx+tQFDUKATqba7xrAXUED4rRh5Vhyzat/o6gqx7CqsN9rWk"
    "gdgwgdWgAwIBEqKBzQSByv8VgtH6WtCpRpv5Zp5kUYd8gchhb2TWGGAD7XO7zVdsS3cBABWstIb498BBF6Usgp5SUA+uvbdLYslx"
    "Ke4hLjOWgaBO5oYUzcUdY5iZRDWI6SKIvg/TvKs/0qF3QUYclq+ZQ93W/GpyBXasrzoR4nzvjZJizaHCKiYT6u8drTUe6BMNAbgw"
    "gFYWfOhkVVVzhbSaUB80rQrNU54ZI87fR7VTZfSRv6CG27i73+2QvxUQNKKHjnyzdEHjrUa0Nho/mt5APL/5kIA0XLs=";
const std::string CURL_WWW_AUTHENTICATE = "Negotiate "
    "oYG3MIG0oAMKAQChCwYJKoZIhvcSAQICooGfBIGcYIGZBgkqhkiG9xIBAgICAG+BiTCBhqADAgEFoQMCAQ+iejB4oAMCARKicQRv"
    "/sLedRYFo4YIF8nkErrmWMgPEVwLkNo3bWww3wo0IA0KtHorafulg6OQL2Y/tgW8G9WKK4M+GxX7LWlS6AfcuflwsPTwzqiXegjE"
    "W2TxdcQfiCYXkJagY3isyzRUGPZzXhP3tM2OQByv7N76l9R7";

/// `RAW_AP_REQ` from `gss_tool.py init --krb5`. `MIT_REPLY_<case>`: the replies of the MIT acceptor to the SPNEGO tokens
/// that `tmp/own-kerberos/spnego/make_samples.py` built around it (the same as the tests build). `MIT_RAW_AP_REP`: to the raw token.
/// 625 bytes
const std::string RAW_AP_REQ = unhexString(
    "6082026d06092a864886f71201020201006e82025c30820258a003020105a10302010ea20703050020000000a38201666182"
    "01623082015ea003020105a1171b15544553542e434c49434b484f5553452e4c4f43414ca21c301aa003020101a11330111b"
    "04485454501b096c6f63616c686f7374a382011e3082011aa003020112a103020101a282010c04820108229a99ef4f267927"
    "b3ffc7be283d20c04ae9e853ffb5d3598d8b1e514257db238ae642d19321fc390d0b52589956646571051316b30f13c0818b"
    "a97adf9528bb8a3426237fe4faa2ea77b7670883c0cfcc67fc5bafa2e1f3c1f47e38f55dad939be83699e0345b21dd038237"
    "c4401fcebe199af4916ee7aea7717d980e42c28b27e867339e4288c861524b4b49d3a4ebfaf0713e8b381eb1ed7da173ac5a"
    "e97a91c0316c267ff0646900d3e3226d96666db4bd964db1394385487110e62c78bff13f750664250280bbac56d86905963b"
    "a34ad79bf6f1301f9ce8410fcfad67988ac0e412f7731fad4050d42804ea6daef1ac05d4103e2b461e55872cdab7fa3a82ac"
    "7b0aab0df6b5a481d83081d5a003020112a281cd0481cae1204ecfd0d0dd587f77dfb9d63574ffbbece6fb0b3a849d76aed5"
    "9ff6287377cb92be74d650a48af125e1a0419005f51369bcf7fb055adef8aebfcbc85e43622173549fae73bc0d39903949cc"
    "6fb9343bc900a708f8833f726dff406152ba74a4b8f2224a5b5d2579d34e835ea96a4163b7185e5e2e4b4ca9ad334448aa77"
    "77c046bc7299d8555a11df1d0ed0f564db703d86cf9a84723e0920283dbada76b964bc76ca715ad07848de5fc91a5be78fff"
    "dd5fc92c8248a816460ef9fde06268b049d5162899f320d369")
;

/// 156 bytes
const std::string MIT_RAW_AP_REP = unhexString(
    "60819906092a864886f71201020202006f8189308186a003020105a10302010fa27a3078a003020112a271046f20dbd9a63d"
    "42ea4cc8feb160a22cb239e83f44de1521714b2c08a5ce3cec09b12f7777ea8a098658885c1a8c9ac500a5e4900b6df32c54"
    "712a748ec582bd9e1ac69852cbe3014061c7c287f16491532de0988beee393415f0d26b0a8b13e84601259ba50cec75abade"
    "effea269cb62")
;

/// 186 bytes
const std::string MIT_REPLY_MS_FIRST = unhexString(
    "a181b73081b4a0030a0100a10b06092a864882f712010202a2819f04819c60819906092a864886f71201020202006f818930"
    "8186a003020105a10302010fa27a3078a003020112a271046f441be6c97a302eccc609f423d7cc080caeff03450e6b2c58ce"
    "05520487d5df35ec10272af7569e4db2bb99bd29f9860f8500eb19b1a8efba4591549e7c1055aaa8d170ddaad48bde528cc3"
    "d6a74398971240959555706c0bb54ec12112c390850a6253d8ee4914a7a85f61f708703d")
;

/// 22 bytes
const std::string MIT_REPLY_NTLM_FIRST = unhexString(
    "a1143012a0030a0103a10b06092a864886f712010202")
;

/// 22 bytes
const std::string MIT_REPLY_NO_TOKEN = unhexString(
    "a1143012a0030a0101a10b06092a864886f712010202")
;

/// 186 bytes
const std::string MIT_REPLY_REQ_FLAGS = unhexString(
    "a181b73081b4a0030a0100a10b06092a864886f712010202a2819f04819c60819906092a864886f71201020202006f818930"
    "8186a003020105a10302010fa27a3078a003020112a271046f18c44e4dcf9aee07bfa9f7f53b76288de9d1b9199df1cb502d"
    "5fc98c44571857f5977b7af360eb1624a9016846c11e9ce16f48e5f5f87f0390741bc5afe4fd375af2ca458441179265a0b2"
    "eac3987dafde146116592152380cc1d0b4dc95548c816a8f3ba26a50bdd0e1d5e37fe1aa")
;

namespace OID
{
    const std::string KRB5{ASN1::ObjectIdentifier::KERBEROS_5};
    const std::string KRB5_MS{ASN1::ObjectIdentifier::KERBEROS_5_MICROSOFT};
    const std::string SPNEGO{ASN1::ObjectIdentifier::SPNEGO};
    const std::string NTLM = unhexString("2b06010401823702020a");
    const std::string NEGOEX = unhexString("2b06010401823702021e");
    const std::string UNKNOWN = unhexString("2a0304");
}

const std::string NTLM_NEGOTIATE = unhexString("4e544c4d5353500001000000078208a2");

/// Builders for initiator tokens.
String encode(ASN1::TagClass tag_class, bool constructed, UInt32 number, std::string_view contents)
{
    ASN1::Writer writer;
    writer.writeElement(ASN1::Tag{tag_class, constructed, number}, contents);
    return writer.release();
}

String context(UInt32 number, std::string_view contents)
{
    return encode(ASN1::TagClass::Context, true, number, contents);
}

String sequence(std::string_view contents)
{
    return encode(ASN1::TagClass::Universal, true, ASN1::UniversalTag::SEQUENCE, contents);
}

String octetString(std::string_view contents)
{
    return encode(ASN1::TagClass::Universal, false, ASN1::UniversalTag::OCTET_STRING, contents);
}

String oid(std::string_view encoded)
{
    return encode(ASN1::TagClass::Universal, false, ASN1::UniversalTag::OBJECT_IDENTIFIER, encoded);
}

String framed(std::string_view mechanism, std::string_view inner)
{
    return encode(ASN1::TagClass::Application, true, 0, oid(mechanism) + String(inner));
}

String mechTypeList(const std::vector<String> & mechanisms)
{
    String list;
    for (const auto & mechanism : mechanisms)
        list += oid(mechanism);
    return sequence(list);
}

struct InitFields
{
    std::vector<String> mechanisms = {};
    std::optional<String> req_flags = {};
    std::optional<String> mech_token = {};
    std::optional<String> mic = {};
    /// `NegTokenInit2`: `negHints` in `[3]`, the MIC in `[4]`.
    std::optional<String> neg_hints = {};
};

String negTokenInitBody(const InitFields & init)
{
    String fields = context(0, mechTypeList(init.mechanisms));
    if (init.req_flags)
        fields += context(1, encode(ASN1::TagClass::Universal, false, ASN1::UniversalTag::BIT_STRING, *init.req_flags));
    if (init.mech_token)
        fields += context(2, octetString(*init.mech_token));
    if (init.neg_hints)
    {
        fields += context(3, *init.neg_hints);
        if (init.mic)
            fields += context(4, octetString(*init.mic));
    }
    else if (init.mic)
    {
        fields += context(3, octetString(*init.mic));
    }
    return context(0, sequence(fields));
}

String negTokenInit(const InitFields & init)
{
    return framed(OID::SPNEGO, negTokenInitBody(init));
}

String negTokenResp(
    std::optional<Int64> negotiation_state, std::optional<String> response_token, std::optional<String> mic,
    std::optional<String> supported_mechanism = {})
{
    String fields;
    if (negotiation_state)
    {
        ASN1::Writer writer;
        writer.writeEnumerated(*negotiation_state);
        fields += context(0, writer.data());
    }
    if (supported_mechanism)
        fields += context(1, oid(*supported_mechanism));
    if (response_token)
        fields += context(2, octetString(*response_token));
    if (mic)
        fields += context(3, octetString(*mic));
    return context(1, sequence(fields));
}

/// An independent decoder of the acceptor's reply, for field by field checks.
struct Reply
{
    std::optional<Int64> negotiation_state;
    std::optional<String> supported_mechanism;
    std::optional<String> response_token;
    std::optional<String> mic;
};

Reply decodeReply(std::string_view token)
{
    ASN1::Reader reader(token);
    ASN1::Reader choice = reader.readContext(1, "reply");
    reader.expectEnd("reply");
    ASN1::Reader fields = choice.readSequence("reply");
    choice.expectEnd("reply");
    ASN1::FieldReader field_reader(fields, "reply");
    Reply reply;
    reply.negotiation_state = field_reader.optional(0, "negState", &ASN1::Reader::readEnumerated);
    reply.supported_mechanism = field_reader.optional(1, "supportedMech",
        [](ASN1::Reader & field) { return String(field.readObjectIdentifier("supportedMech")); });
    reply.response_token = field_reader.optional(2, "responseToken", &ASN1::Reader::readOctetString);
    reply.mic = field_reader.optional(3, "mechListMIC", &ASN1::Reader::readOctetString);
    field_reader.finish();
    return reply;
}

/// The inner mechanism token of an initial SPNEGO token, as an independent check of what reaches the mechanism.
struct DecodedInit
{
    std::vector<String> mechanisms;
    String mech_types_encoding;
    std::optional<String> mech_token;
};

DecodedInit decodeInit(std::string_view token)
{
    ASN1::Reader reader(token);
    ASN1::Reader framing = reader.readApplication(0, "framing");
    reader.expectEnd("framing");
    EXPECT_EQ(hex(framing.readObjectIdentifier("framing")), hex(OID::SPNEGO));
    ASN1::Reader body(framing.readRemaining());
    ASN1::Reader choice = body.readContext(0, "init");
    ASN1::FieldReader fields(choice.readSequence("init"), "init");
    DecodedInit result;
    ASN1::Reader list_field = fields.requiredField(0);
    ASN1::Element list = list_field.readElement("mechTypes");
    result.mech_types_encoding = String(list.encoding);
    ASN1::Reader list_reader = list_field.enter(list, "mechTypes");
    while (!list_reader.empty())
        result.mechanisms.emplace_back(list_reader.readObjectIdentifier("mechTypes"));
    fields.optionalField(1);
    result.mech_token = fields.optional(2, "mechToken", &ASN1::Reader::readOctetString);
    fields.finish();
    return result;
}

constexpr UInt8 ACCEPT_COMPLETED = 0;
constexpr UInt8 ACCEPT_INCOMPLETE = 1;
constexpr UInt8 REQUEST_MIC = 3;

/// A scripted mechanism: returns the replies in order, becomes established after the last one.
/// Its MIC over `m` is `acceptor-mic:` followed by `m`; it accepts `initiator-mic:` followed by `m`.
class FakeMechanism : public SPNEGOMechanism
{
public:
    explicit FakeMechanism(std::vector<String> replies_ = {""}, bool integrity_ = true)
        : replies(std::move(replies_)), integrity(integrity_)
    {
    }

    String acceptToken(std::string_view token) override
    {
        if (established || tokens.size() >= replies.size())
            throw Exception(ErrorCodes::KERBEROS_ERROR, "fake mechanism: unexpected token");
        tokens.emplace_back(token);
        String reply = replies[tokens.size() - 1];
        established = tokens.size() == replies.size();
        return reply;
    }

    bool isEstablished() const override { return established; }
    bool integrityAvailable() const override { return integrity; }

    String getMIC(std::string_view message) override
    {
        EXPECT_TRUE(established);
        mic_messages.emplace_back(message);
        return "acceptor-mic:" + String(message);
    }

    void verifyMIC(std::string_view message, std::string_view mic) override
    {
        EXPECT_TRUE(established);
        verified_messages.emplace_back(message);
        if (mic != "initiator-mic:" + String(message))
            throw Exception(ErrorCodes::KERBEROS_ERROR, "fake mechanism: wrong MIC");
    }

    std::vector<String> replies;
    bool integrity;
    bool established = false;
    std::vector<String> tokens;
    std::vector<String> mic_messages;
    std::vector<String> verified_messages;
};

String initiatorMIC(std::string_view message)
{
    return "initiator-mic:" + String(message);
}

String acceptorMIC(std::string_view message)
{
    return "acceptor-mic:" + String(message);
}

/// A plausible Kerberos mechanism token and reply for synthetic tests.
const String FAKE_AP_REQ = framed(OID::KRB5, String("\x01\x00", 2) + "ap-req");
const String FAKE_AP_REP = framed(OID::KRB5, String("\x02\x00", 2) + "ap-rep");

void expectKerberosError(const std::function<void()> & function, std::string_view message_part)
{
    try
    {
        function();
        ADD_FAILURE() << "expected an exception with: " << message_part;
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::KERBEROS_ERROR) << e.message();
        EXPECT_NE(e.message().find(message_part), String::npos) << e.message();
    }
}

}

TEST(KerberosSPNEGO, MITInitiatorTokenDecoded)
{
    DecodedInit init = decodeInit(MIT_INIT_TOKEN);
    ASSERT_EQ(init.mechanisms.size(), 1);
    EXPECT_EQ(hex(init.mechanisms[0]), hex(OID::KRB5));
    ASSERT_TRUE(init.mech_token);
    /// The optimistic token is a framed Kerberos AP-REQ (`TOK_ID` 01 00, then `0x6e`).
    EXPECT_EQ(hex(init.mech_token->substr(0, 18)), "6082026d06092a864886f71201020201006e");

    Reply mit = decodeReply(MIT_INIT_REPLY);
    EXPECT_EQ(mit.negotiation_state, ACCEPT_COMPLETED);
    EXPECT_EQ(hex(mit.supported_mechanism.value_or("")), hex(OID::KRB5));
    ASSERT_TRUE(mit.response_token);
    EXPECT_FALSE(mit.mic);

    /// The same mechanism reply as MIT's gives the same bytes as MIT's reply.
    FakeMechanism mechanism({*mit.response_token});
    SPNEGOAcceptor acceptor(mechanism);
    String reply = acceptor.processToken(MIT_INIT_TOKEN);
    ASSERT_EQ(mechanism.tokens.size(), 1);
    EXPECT_EQ(mechanism.tokens[0], *init.mech_token);
    EXPECT_EQ(hex(reply), hex(MIT_INIT_REPLY));
    EXPECT_TRUE(acceptor.isEstablished());
    EXPECT_TRUE(acceptor.usesSPNEGO());
    EXPECT_EQ(hex(acceptor.negotiatedMechanism()), hex(OID::KRB5));
    EXPECT_TRUE(mechanism.mic_messages.empty());
}

TEST(KerberosSPNEGO, CurlNegotiateHeader)
{
    String token = fromBase64Header(CURL_AUTHORIZATION);
    String mit_reply = fromBase64Header(CURL_WWW_AUTHENTICATE);
    DecodedInit init = decodeInit(token);
    ASSERT_EQ(init.mechanisms.size(), 1);
    EXPECT_EQ(hex(init.mechanisms[0]), hex(OID::KRB5));
    ASSERT_TRUE(init.mech_token);

    Reply mit = decodeReply(mit_reply);
    ASSERT_TRUE(mit.response_token);
    FakeMechanism mechanism({*mit.response_token});
    SPNEGOAcceptor acceptor(mechanism);
    String reply = acceptor.processToken(token);
    EXPECT_EQ(mechanism.tokens.at(0), *init.mech_token);
    EXPECT_EQ(hex(reply), hex(mit_reply));
    EXPECT_TRUE(acceptor.isEstablished());
}

TEST(KerberosSPNEGO, MicrosoftOIDFirst)
{
    String token = negTokenInit({.mechanisms = {OID::KRB5_MS, OID::KRB5}, .mech_token = RAW_AP_REQ});
    Reply mit = decodeReply(MIT_REPLY_MS_FIRST);
    /// MIT answers with the Microsoft OID, as listed.
    EXPECT_EQ(hex(mit.supported_mechanism.value_or("")), hex(OID::KRB5_MS));
    EXPECT_EQ(mit.negotiation_state, ACCEPT_COMPLETED);

    FakeMechanism mechanism({*mit.response_token});
    SPNEGOAcceptor acceptor(mechanism);
    EXPECT_EQ(hex(acceptor.processToken(token)), hex(MIT_REPLY_MS_FIRST));
    EXPECT_EQ(mechanism.tokens.at(0), RAW_AP_REQ);
    EXPECT_EQ(hex(acceptor.negotiatedMechanism()), hex(OID::KRB5_MS));
    EXPECT_TRUE(acceptor.isEstablished());
}

TEST(KerberosSPNEGO, RequestFlagsIgnored)
{
    String token = negTokenInit({.mechanisms = {OID::KRB5}, .req_flags = String("\x01\x62", 2), .mech_token = RAW_AP_REQ});
    Reply mit = decodeReply(MIT_REPLY_REQ_FLAGS);
    FakeMechanism mechanism({*mit.response_token});
    SPNEGOAcceptor acceptor(mechanism);
    EXPECT_EQ(hex(acceptor.processToken(token)), hex(MIT_REPLY_REQ_FLAGS));
    EXPECT_TRUE(acceptor.isEstablished());
}

TEST(KerberosSPNEGO, PreferredMechanismNotOursThenSecondRound)
{
    /// NTLM first with an optimistic NTLM token: MIT answers `request-mic` with Kerberos and no token.
    std::vector<String> mechanisms{OID::NTLM, OID::KRB5};
    String token = negTokenInit({.mechanisms = mechanisms, .mech_token = NTLM_NEGOTIATE});
    FakeMechanism mechanism({FAKE_AP_REP});
    SPNEGOAcceptor acceptor(mechanism);
    EXPECT_EQ(hex(acceptor.processToken(token)), hex(MIT_REPLY_NTLM_FIRST));
    EXPECT_TRUE(mechanism.tokens.empty());
    EXPECT_FALSE(acceptor.isEstablished());

    /// The Kerberos token comes now. The mechanism completes, our MIC goes with its reply.
    String list = mechTypeList(mechanisms);
    String reply = acceptor.processToken(negTokenResp({}, FAKE_AP_REQ, {}));
    EXPECT_EQ(mechanism.tokens.at(0), FAKE_AP_REQ);
    Reply decoded = decodeReply(reply);
    EXPECT_EQ(decoded.negotiation_state, ACCEPT_INCOMPLETE);
    EXPECT_FALSE(decoded.supported_mechanism);
    EXPECT_EQ(decoded.response_token, FAKE_AP_REP);
    EXPECT_EQ(decoded.mic, acceptorMIC(list));
    EXPECT_FALSE(acceptor.isEstablished());

    /// The initiator's MIC over the list as it sent it completes the negotiation; nothing is left to send.
    EXPECT_EQ(acceptor.processToken(negTokenResp(ACCEPT_INCOMPLETE, {}, initiatorMIC(list))), "");
    EXPECT_TRUE(acceptor.isEstablished());
    ASSERT_EQ(mechanism.verified_messages.size(), 1);
    EXPECT_EQ(hex(mechanism.verified_messages[0]), hex(list));
}

TEST(KerberosSPNEGO, PreferredMechanismNotOursWithoutMutualAuthentication)
{
    /// The mechanism completes without a reply, so the initiator must send its MIC with the token.
    std::vector<String> mechanisms{OID::NEGOEX, OID::KRB5_MS, OID::KRB5};
    String list = mechTypeList(mechanisms);
    FakeMechanism mechanism({""});
    SPNEGOAcceptor acceptor(mechanism);
    Reply first = decodeReply(acceptor.processToken(negTokenInit({.mechanisms = mechanisms})));
    EXPECT_EQ(first.negotiation_state, REQUEST_MIC);
    EXPECT_EQ(hex(first.supported_mechanism.value_or("")), hex(OID::KRB5_MS));

    Reply second = decodeReply(acceptor.processToken(negTokenResp({}, FAKE_AP_REQ, initiatorMIC(list))));
    EXPECT_EQ(second.negotiation_state, ACCEPT_COMPLETED);
    EXPECT_FALSE(second.response_token);
    EXPECT_EQ(second.mic, acceptorMIC(list));
    EXPECT_TRUE(acceptor.isEstablished());
}

TEST(KerberosSPNEGO, RequiredMICMissing)
{
    std::vector<String> mechanisms{OID::NTLM, OID::KRB5};
    FakeMechanism mechanism({""});
    SPNEGOAcceptor acceptor(mechanism);
    acceptor.processToken(negTokenInit({.mechanisms = mechanisms}));
    expectKerberosError([&] { acceptor.processToken(negTokenResp({}, FAKE_AP_REQ, {})); }, "did not send the required mechListMIC");
    EXPECT_FALSE(acceptor.isEstablished());
    expectKerberosError([&] { acceptor.processToken(negTokenResp({}, {}, initiatorMIC(mechTypeList(mechanisms)))); }, "already failed");
}

TEST(KerberosSPNEGO, WrongMIC)
{
    /// A MIC over another list (as if an attacker had removed a mechanism) is refused.
    std::vector<String> mechanisms{OID::NTLM, OID::KRB5};
    FakeMechanism mechanism({FAKE_AP_REP});
    SPNEGOAcceptor acceptor(mechanism);
    acceptor.processToken(negTokenInit({.mechanisms = mechanisms}));
    acceptor.processToken(negTokenResp({}, FAKE_AP_REQ, {}));
    expectKerberosError(
        [&] { acceptor.processToken(negTokenResp({}, {}, initiatorMIC(mechTypeList({OID::KRB5})))); }, "fake mechanism: wrong MIC");
    EXPECT_FALSE(acceptor.isEstablished());
}

TEST(KerberosSPNEGO, WrongMICInOptimisticToken)
{
    FakeMechanism mechanism({FAKE_AP_REP});
    SPNEGOAcceptor acceptor(mechanism);
    expectKerberosError(
        [&] { acceptor.processToken(negTokenInit({.mechanisms = {OID::KRB5}, .mech_token = FAKE_AP_REQ, .mic = "garbage"})); },
        "while verifying the SPNEGO mechListMIC");
}

TEST(KerberosSPNEGO, InitiatorMICInOptimisticToken)
{
    /// The MIC is optional here, but when the initiator sends one we check it and answer with ours.
    std::vector<String> mechanisms{OID::KRB5, OID::NTLM};
    String list = mechTypeList(mechanisms);
    FakeMechanism mechanism({FAKE_AP_REP});
    SPNEGOAcceptor acceptor(mechanism);
    Reply reply = decodeReply(
        acceptor.processToken(negTokenInit({.mechanisms = mechanisms, .mech_token = FAKE_AP_REQ, .mic = initiatorMIC(list)})));
    EXPECT_EQ(reply.negotiation_state, ACCEPT_COMPLETED);
    EXPECT_EQ(reply.response_token, FAKE_AP_REP);
    EXPECT_EQ(reply.mic, acceptorMIC(list));
    EXPECT_TRUE(acceptor.isEstablished());
}

TEST(KerberosSPNEGO, MICBeforeMechanismIsIgnored)
{
    /// MIT ignores a MIC that comes before the mechanism context exists; the exchange still happens later.
    std::vector<String> mechanisms{OID::NTLM, OID::KRB5};
    String list = mechTypeList(mechanisms);
    FakeMechanism mechanism({FAKE_AP_REP});
    SPNEGOAcceptor acceptor(mechanism);
    Reply first = decodeReply(acceptor.processToken(negTokenInit({.mechanisms = mechanisms, .mic = initiatorMIC(list)})));
    EXPECT_EQ(first.negotiation_state, REQUEST_MIC);
    EXPECT_TRUE(mechanism.verified_messages.empty());
    Reply second = decodeReply(acceptor.processToken(negTokenResp({}, FAKE_AP_REQ, {})));
    EXPECT_EQ(second.negotiation_state, ACCEPT_INCOMPLETE);
    EXPECT_EQ(acceptor.processToken(negTokenResp({}, {}, initiatorMIC(list))), "");
    EXPECT_TRUE(acceptor.isEstablished());
}

TEST(KerberosSPNEGO, NoIntegrityNoMIC)
{
    /// Like MIT: without integrity there is no MIC exchange, even when it would be required.
    FakeMechanism mechanism({FAKE_AP_REP}, /*integrity_=*/ false);
    SPNEGOAcceptor acceptor(mechanism);
    acceptor.processToken(negTokenInit({.mechanisms = {OID::NTLM, OID::KRB5}}));
    Reply reply = decodeReply(acceptor.processToken(negTokenResp({}, FAKE_AP_REQ, {})));
    EXPECT_EQ(reply.negotiation_state, ACCEPT_COMPLETED);
    EXPECT_FALSE(reply.mic);
    EXPECT_TRUE(mechanism.mic_messages.empty());
    EXPECT_TRUE(acceptor.isEstablished());
}

TEST(KerberosSPNEGO, NoOptimisticToken)
{
    FakeMechanism mechanism({FAKE_AP_REP});
    SPNEGOAcceptor acceptor(mechanism);
    EXPECT_EQ(hex(acceptor.processToken(negTokenInit({.mechanisms = {OID::KRB5}}))), hex(MIT_REPLY_NO_TOKEN));
    EXPECT_FALSE(acceptor.isEstablished());
    Reply reply = decodeReply(acceptor.processToken(negTokenResp(ACCEPT_INCOMPLETE, FAKE_AP_REQ, {})));
    EXPECT_EQ(reply.negotiation_state, ACCEPT_COMPLETED);
    EXPECT_FALSE(reply.supported_mechanism);
    EXPECT_EQ(reply.response_token, FAKE_AP_REP);
    EXPECT_FALSE(reply.mic);
    EXPECT_TRUE(acceptor.isEstablished());
}

TEST(KerberosSPNEGO, MultiRoundMechanism)
{
    FakeMechanism mechanism({"first reply", "second reply"});
    SPNEGOAcceptor acceptor(mechanism);
    Reply first = decodeReply(acceptor.processToken(negTokenInit({.mechanisms = {OID::KRB5}, .mech_token = FAKE_AP_REQ})));
    EXPECT_EQ(first.negotiation_state, ACCEPT_INCOMPLETE);
    EXPECT_EQ(first.response_token, "first reply");
    Reply second = decodeReply(acceptor.processToken(negTokenResp({}, "more", {})));
    EXPECT_EQ(second.negotiation_state, ACCEPT_COMPLETED);
    EXPECT_EQ(second.response_token, "second reply");
    EXPECT_EQ(mechanism.tokens.at(1), "more");
    expectKerberosError([&] { acceptor.processToken(negTokenResp({}, "again", {})); }, "already complete");
}

TEST(KerberosSPNEGO, TokenAfterMechanismEstablished)
{
    FakeMechanism mechanism({FAKE_AP_REP});
    SPNEGOAcceptor acceptor(mechanism);
    acceptor.processToken(negTokenInit({.mechanisms = {OID::NTLM, OID::KRB5}}));
    acceptor.processToken(negTokenResp({}, FAKE_AP_REQ, {}));
    expectKerberosError([&] { acceptor.processToken(negTokenResp({}, FAKE_AP_REQ, {})); }, "after the mechanism context was established");
}

TEST(KerberosSPNEGO, NegTokenInit2)
{
    /// MIT refuses this form; we accept it and ignore the hints.
    String hints = sequence(context(0, encode(ASN1::TagClass::Universal, false, ASN1::UniversalTag::GENERAL_STRING,
        "not_defined_in_RFC4178@please_ignore")));
    std::vector<String> mechanisms{OID::KRB5};
    String list = mechTypeList(mechanisms);
    FakeMechanism mechanism({FAKE_AP_REP});
    SPNEGOAcceptor acceptor(mechanism);
    Reply reply = decodeReply(acceptor.processToken(
        negTokenInit({.mechanisms = mechanisms, .mech_token = FAKE_AP_REQ, .mic = initiatorMIC(list), .neg_hints = hints})));
    EXPECT_EQ(reply.negotiation_state, ACCEPT_COMPLETED);
    EXPECT_EQ(reply.mic, acceptorMIC(list));

    /// Empty hints, and hints with an address.
    for (const String & other_hints : {sequence(""), sequence(context(1, octetString("address")))})
    {
        FakeMechanism other_mechanism({FAKE_AP_REP});
        SPNEGOAcceptor other(other_mechanism);
        other.processToken(negTokenInit({.mechanisms = mechanisms, .mech_token = FAKE_AP_REQ, .neg_hints = other_hints}));
        EXPECT_TRUE(other.isEstablished());
    }
}

TEST(KerberosSPNEGO, Windows2000DuplicateResponseToken)
{
    std::vector<String> mechanisms{OID::NTLM, OID::KRB5};
    FakeMechanism mechanism({FAKE_AP_REP});
    SPNEGOAcceptor acceptor(mechanism);
    acceptor.processToken(negTokenInit({.mechanisms = mechanisms}));
    Reply reply = decodeReply(acceptor.processToken(negTokenResp({}, FAKE_AP_REQ, FAKE_AP_REQ)));
    EXPECT_TRUE(mechanism.verified_messages.empty());
    EXPECT_EQ(reply.negotiation_state, ACCEPT_INCOMPLETE);
}

TEST(KerberosSPNEGO, FramedNegTokenResp)
{
    /// Old Sun initiators frame later tokens too.
    FakeMechanism mechanism({FAKE_AP_REP});
    SPNEGOAcceptor acceptor(mechanism);
    acceptor.processToken(negTokenInit({.mechanisms = {OID::KRB5}}));
    acceptor.processToken(framed(OID::SPNEGO, negTokenResp({}, FAKE_AP_REQ, {})));
    EXPECT_TRUE(acceptor.isEstablished());

    FakeMechanism other_mechanism({FAKE_AP_REP});
    SPNEGOAcceptor other(other_mechanism);
    other.processToken(negTokenInit({.mechanisms = {OID::KRB5}}));
    expectKerberosError([&] { other.processToken(framed(OID::KRB5, negTokenResp({}, FAKE_AP_REQ, {}))); }, "framed for the mechanism");
}

TEST(KerberosSPNEGO, RawKerberos)
{
    FakeMechanism mechanism({MIT_RAW_AP_REP});
    SPNEGOAcceptor acceptor(mechanism);
    EXPECT_EQ(hex(acceptor.processToken(RAW_AP_REQ)), hex(MIT_RAW_AP_REP));
    EXPECT_EQ(mechanism.tokens.at(0), RAW_AP_REQ);
    EXPECT_TRUE(acceptor.isEstablished());
    EXPECT_FALSE(acceptor.usesSPNEGO());
    EXPECT_EQ(hex(acceptor.negotiatedMechanism()), hex(OID::KRB5));

    /// Framed with the Microsoft OID, and a mechanism that needs two rounds.
    FakeMechanism two_rounds({"one", "two"});
    SPNEGOAcceptor other(two_rounds);
    String token = framed(OID::KRB5_MS, "inner");
    EXPECT_EQ(other.processToken(token), "one");
    EXPECT_FALSE(other.isEstablished());
    EXPECT_EQ(other.processToken("anything"), "two");
    EXPECT_TRUE(other.isEstablished());
    EXPECT_EQ(two_rounds.tokens.at(1), "anything");
}

TEST(KerberosSPNEGO, NTLM)
{
    FakeMechanism mechanism;
    expectKerberosError([&] { SPNEGOAcceptor(mechanism).processToken(NTLM_NEGOTIATE); }, "NTLM is not supported");
    expectKerberosError(
        [&] { SPNEGOAcceptor(mechanism).processToken(negTokenInit({.mechanisms = {OID::NTLM}, .mech_token = NTLM_NEGOTIATE})); },
        "NTLM (1.3.6.1.4.1.311.2.2.10)");
    /// Kerberos listed first, but the token is NTLM.
    expectKerberosError(
        [&] { SPNEGOAcceptor(mechanism).processToken(negTokenInit({.mechanisms = {OID::KRB5}, .mech_token = NTLM_NEGOTIATE})); },
        "NTLM is not supported");
    EXPECT_TRUE(mechanism.tokens.empty());
}

TEST(KerberosSPNEGO, UnknownMechanisms)
{
    FakeMechanism mechanism;
    expectKerberosError(
        [&] { SPNEGOAcceptor(mechanism).processToken(negTokenInit({.mechanisms = {OID::UNKNOWN, OID::NEGOEX}})); },
        "offered: 1.2.3.4, NegoEx (1.3.6.1.4.1.311.2.2.30)");
    expectKerberosError([&] { SPNEGOAcceptor(mechanism).processToken(framed(OID::UNKNOWN, "x")); }, "for the mechanism 1.2.3.4");
    /// The token is framed for another mechanism than the negotiated one.
    expectKerberosError(
        [&] { SPNEGOAcceptor(mechanism).processToken(negTokenInit({.mechanisms = {OID::KRB5}, .mech_token = framed(OID::UNKNOWN, "x")})); },
        "the mechanism token is for 1.2.3.4");
    expectKerberosError(
        [&] { SPNEGOAcceptor(mechanism).processToken(negTokenInit({.mechanisms = {OID::KRB5}, .mech_token = "\x6e\x00"})); },
        "mechanism token");
    EXPECT_TRUE(mechanism.tokens.empty());
}

TEST(KerberosSPNEGO, EmptyTokens)
{
    FakeMechanism mechanism;
    expectKerberosError([&] { SPNEGOAcceptor(mechanism).processToken(""); }, "the initial token is empty");
    expectKerberosError(
        [&] { SPNEGOAcceptor(mechanism).processToken(negTokenInit({.mechanisms = {OID::KRB5}, .mech_token = ""})); },
        "SPNEGO mechToken is empty");
    expectKerberosError(
        [&] { SPNEGOAcceptor(mechanism).processToken(negTokenInit({.mechanisms = {OID::KRB5}, .mech_token = FAKE_AP_REQ, .mic = ""})); },
        "SPNEGO mechListMIC is empty");
    expectKerberosError([&] { SPNEGOAcceptor(mechanism).processToken(negTokenInit({.mechanisms = {}})); }, "list of mechanisms is empty");

    SPNEGOAcceptor acceptor(mechanism);
    acceptor.processToken(negTokenInit({.mechanisms = {OID::KRB5}}));
    expectKerberosError([&] { acceptor.processToken(negTokenResp({}, "", {})); }, "SPNEGO responseToken is empty");
    SPNEGOAcceptor second(mechanism);
    second.processToken(negTokenInit({.mechanisms = {OID::KRB5}}));
    expectKerberosError([&] { second.processToken(negTokenResp(ACCEPT_INCOMPLETE, {}, {})); }, "neither a responseToken nor a mechListMIC");
    SPNEGOAcceptor third(mechanism);
    third.processToken(negTokenInit({.mechanisms = {OID::KRB5}}));
    expectKerberosError([&] { third.processToken(""); }, "Malformed DER");
}

TEST(KerberosSPNEGO, WrongMessages)
{
    FakeMechanism mechanism({FAKE_AP_REP});
    expectKerberosError(
        [&] { SPNEGOAcceptor(mechanism).processToken(framed(OID::SPNEGO, negTokenResp({}, FAKE_AP_REQ, {}))); },
        "the initial token is a NegTokenResp");

    SPNEGOAcceptor acceptor(mechanism);
    acceptor.processToken(negTokenInit({.mechanisms = {OID::KRB5}}));
    expectKerberosError([&] { acceptor.processToken(negTokenInit({.mechanisms = {OID::KRB5}})); }, "a later token is a NegTokenInit");

    SPNEGOAcceptor second(mechanism);
    second.processToken(negTokenInit({.mechanisms = {OID::KRB5}}));
    expectKerberosError([&] { second.processToken(negTokenInitBody({.mechanisms = {OID::KRB5}})); }, "a later token is a NegTokenInit");

    SPNEGOAcceptor third(mechanism);
    third.processToken(negTokenInit({.mechanisms = {OID::KRB5}}));
    expectKerberosError([&] { third.processToken(negTokenResp({}, FAKE_AP_REQ, {}, OID::KRB5)); }, "the initiator sent a supportedMech");

    SPNEGOAcceptor fourth(mechanism);
    fourth.processToken(negTokenInit({.mechanisms = {OID::KRB5}}));
    expectKerberosError([&] { fourth.processToken(negTokenResp(4, FAKE_AP_REQ, {})); }, "invalid negState 4");
}

TEST(KerberosSPNEGO, WrongTags)
{
    String body = negTokenInitBody({.mechanisms = {OID::KRB5}, .mech_token = FAKE_AP_REQ});
    FakeMechanism mechanism({FAKE_AP_REP});
    auto expect_malformed = [&](const String & token)
    {
        SPNEGOAcceptor acceptor(mechanism);
        EXPECT_THROW(acceptor.processToken(token), Exception) << hex(token);
        EXPECT_FALSE(acceptor.isEstablished());
    };

    /// `[APPLICATION 1]` framing, a primitive framing, `[2]` instead of `[0]`, `SET` instead of `SEQUENCE`.
    expect_malformed(encode(ASN1::TagClass::Application, true, 1, oid(OID::SPNEGO) + body));
    expect_malformed(encode(ASN1::TagClass::Application, false, 0, oid(OID::SPNEGO) + body));
    String fields = context(0, mechTypeList({OID::KRB5})) + context(2, octetString(FAKE_AP_REQ));
    expect_malformed(framed(OID::SPNEGO, context(2, sequence(fields))));
    expect_malformed(framed(OID::SPNEGO, context(0, encode(ASN1::TagClass::Universal, true, 17, fields))));
    /// mechTypes not a SEQUENCE, a non-OID inside it, mechToken not an OCTET STRING, fields out of order, unknown field.
    expect_malformed(framed(OID::SPNEGO, context(0, sequence(context(0, oid(OID::KRB5))))));
    expect_malformed(framed(OID::SPNEGO, context(0, sequence(context(0, sequence(octetString(OID::KRB5)))))));
    expect_malformed(framed(OID::SPNEGO, context(0, sequence(context(0, mechTypeList({OID::KRB5})) + context(2, oid(OID::KRB5))))));
    expect_malformed(framed(OID::SPNEGO, context(0, sequence(context(2, octetString(FAKE_AP_REQ)) + context(0, mechTypeList({OID::KRB5}))))));
    expect_malformed(framed(OID::SPNEGO, context(0, sequence(fields + context(5, octetString("x"))))));
    /// Two elements inside a field, and the MIC as `[4]` without `negHints`.
    expect_malformed(framed(OID::SPNEGO, context(0, sequence(context(0, mechTypeList({OID::KRB5}) + mechTypeList({OID::KRB5}))))));
    expect_malformed(framed(OID::SPNEGO, context(0, sequence(fields + context(4, octetString("mic"))))));
    /// reqFlags not a BIT STRING, invalid OID encodings.
    expect_malformed(framed(OID::SPNEGO, context(0, sequence(context(0, mechTypeList({OID::KRB5})) + context(1, octetString("x"))))));
    expect_malformed(framed(OID::SPNEGO, context(0, sequence(context(0, sequence(oid("")))))));
    expect_malformed(framed(OID::SPNEGO, context(0, sequence(context(0, sequence(oid("\x2a\x86")))))));
    expect_malformed(framed(OID::SPNEGO, context(0, sequence(context(0, sequence(oid("\x2a\x80\x01")))))));
    EXPECT_TRUE(mechanism.tokens.empty());
}

TEST(KerberosSPNEGO, TrailingBytes)
{
    FakeMechanism mechanism({FAKE_AP_REP});
    auto expect_malformed = [&](const String & token)
    {
        SPNEGOAcceptor acceptor(mechanism);
        expectKerberosError([&] { acceptor.processToken(token); }, "trailing bytes");
    };
    String fields = context(0, mechTypeList({OID::KRB5})) + context(2, octetString(FAKE_AP_REQ));
    String good = framed(OID::SPNEGO, context(0, sequence(fields)));
    expect_malformed(good + String(1, '\0'));
    expect_malformed(framed(OID::SPNEGO, context(0, sequence(fields)) + String(1, '\0')));
    expect_malformed(framed(OID::SPNEGO, context(0, sequence(fields) + String(1, '\0'))));
    expect_malformed(framed(OID::SPNEGO, context(0, sequence(fields + String("\x00\x00", 2)))));
    expect_malformed(framed(OID::SPNEGO, context(0, sequence(context(0, mechTypeList({OID::KRB5}) + String("\x00\x00", 2))))));
    expect_malformed(RAW_AP_REQ + "x");

    /// The same in a later token.
    SPNEGOAcceptor acceptor(mechanism);
    acceptor.processToken(negTokenInit({.mechanisms = {OID::KRB5}}));
    expectKerberosError([&] { acceptor.processToken(negTokenResp({}, FAKE_AP_REQ, {}) + "x"); }, "trailing bytes");
    EXPECT_TRUE(mechanism.tokens.empty());
}

TEST(KerberosSPNEGO, NonMinimalLength)
{
    /// The framing length in the long form for a short value is not DER.
    String body = negTokenInitBody({.mechanisms = {OID::KRB5}});
    String contents = oid(OID::SPNEGO) + body;
    ASSERT_LT(contents.size(), 0x80);
    String token = "\x60\x81" + String(1, static_cast<char>(contents.size())) + contents;
    FakeMechanism mechanism;
    expectKerberosError([&] { SPNEGOAcceptor(mechanism).processToken(token); }, "non-minimal length");
}

TEST(KerberosSPNEGO, Truncation)
{
    /// Every prefix of real and synthetic tokens is refused, and the mechanism never sees a token.
    std::vector<String> tokens{
        MIT_INIT_TOKEN,
        fromBase64Header(CURL_AUTHORIZATION),
        negTokenInit({.mechanisms = {OID::NTLM, OID::KRB5_MS, OID::KRB5}, .req_flags = String("\x00", 1), .mech_token = FAKE_AP_REQ,
            .mic = "mic"}),
        negTokenInit({.mechanisms = {OID::KRB5}, .mech_token = FAKE_AP_REQ, .mic = "mic", .neg_hints = sequence(context(1, octetString("a")))}),
    };
    for (const String & token : tokens)
    {
        for (size_t size = 0; size < token.size(); ++size)
        {
            FakeMechanism mechanism({FAKE_AP_REP});
            SPNEGOAcceptor acceptor(mechanism);
            EXPECT_THROW(acceptor.processToken(std::string_view(token).substr(0, size)), Exception) << size;
            EXPECT_TRUE(mechanism.tokens.empty()) << size;
        }
    }

    String later = negTokenResp(ACCEPT_INCOMPLETE, FAKE_AP_REQ, "mic");
    for (size_t size = 0; size < later.size(); ++size)
    {
        FakeMechanism mechanism({FAKE_AP_REP});
        SPNEGOAcceptor acceptor(mechanism);
        acceptor.processToken(negTokenInit({.mechanisms = {OID::KRB5}}));
        EXPECT_THROW(acceptor.processToken(std::string_view(later).substr(0, size)), Exception) << size;
        EXPECT_TRUE(mechanism.tokens.empty()) << size;
    }
}

TEST(KerberosSPNEGO, ByteFlips)
{
    /// Each single byte change gives an exception or a result, never anything else (sanitizers check the rest).
    /// The mechanism accepts any token here, so a change inside the optimistic token may succeed.
    String token = negTokenInit({.mechanisms = {OID::NTLM, OID::KRB5}, .mech_token = FAKE_AP_REQ, .mic = "mic"});
    size_t failures = 0;
    for (size_t position = 0; position < token.size(); ++position)
    {
        for (UInt8 mask : {UInt8(0x01), UInt8(0x80), UInt8(0xFF)})
        {
            String changed = token;
            changed[position] = static_cast<char>(static_cast<UInt8>(changed[position]) ^ mask);
            FakeMechanism mechanism({FAKE_AP_REP});
            SPNEGOAcceptor acceptor(mechanism);
            try
            {
                acceptor.processToken(changed);
            }
            catch (const Exception & e)
            {
                EXPECT_EQ(e.code(), ErrorCodes::KERBEROS_ERROR);
                ++failures;
            }
        }
    }
    EXPECT_GT(failures, token.size());
}

TEST(KerberosSPNEGO, HugeLists)
{
    std::vector<String> many(SPNEGOAcceptor::MAX_MECHANISM_TYPES - 1, OID::UNKNOWN);
    many.push_back(OID::KRB5);
    {
        FakeMechanism mechanism({FAKE_AP_REP});
        SPNEGOAcceptor acceptor(mechanism);
        Reply reply = decodeReply(acceptor.processToken(negTokenInit({.mechanisms = many})));
        EXPECT_EQ(reply.negotiation_state, REQUEST_MIC);
    }
    many.insert(many.begin(), OID::UNKNOWN);
    FakeMechanism mechanism;
    expectKerberosError(
        [&] { SPNEGOAcceptor(mechanism).processToken(negTokenInit({.mechanisms = many})); }, "offers more than 32 mechanisms");

    /// Few, but long, object identifiers.
    String long_oid = "\x2a" + String(300, '\x81') + "\x01";
    std::vector<String> long_list(15, long_oid);
    long_list.push_back(OID::KRB5);
    expectKerberosError([&] { SPNEGOAcceptor(mechanism).processToken(negTokenInit({.mechanisms = long_list})); }, "list of mechanisms is too large");
}

TEST(KerberosSPNEGO, DeepNesting)
{
    /// Nested constructed elements where the mechanism list should be.
    String nested = mechTypeList({OID::KRB5});
    for (size_t i = 0; i < 2000; ++i)
        nested = context(0, nested);
    FakeMechanism mechanism;
    EXPECT_THROW(SPNEGOAcceptor(mechanism).processToken(framed(OID::SPNEGO, context(0, sequence(context(0, nested))))), Exception);
    EXPECT_THROW(SPNEGOAcceptor(mechanism).processToken(framed(OID::SPNEGO, nested)), Exception);
    String hints = sequence(nested);
    EXPECT_THROW(
        SPNEGOAcceptor(mechanism).processToken(negTokenInit({.mechanisms = {OID::KRB5}, .mech_token = FAKE_AP_REQ, .neg_hints = hints})),
        Exception);
    EXPECT_TRUE(mechanism.tokens.empty());
}

TEST(KerberosSPNEGO, RoundLimit)
{
    std::vector<String> replies(SPNEGOAcceptor::MAX_ROUNDS + 1, "reply");
    FakeMechanism mechanism(replies);
    SPNEGOAcceptor acceptor(mechanism);
    acceptor.processToken(FAKE_AP_REQ);
    for (size_t round = 1; round < SPNEGOAcceptor::MAX_ROUNDS; ++round)
        acceptor.processToken("more");
    expectKerberosError([&] { acceptor.processToken("more"); }, "too many rounds");
}

TEST(KerberosSPNEGO, MechanismFailure)
{
    /// An exception of the mechanism fails the negotiation.
    FakeMechanism mechanism(std::vector<String>{});
    SPNEGOAcceptor acceptor(mechanism);
    expectKerberosError(
        [&] { acceptor.processToken(negTokenInit({.mechanisms = {OID::KRB5}, .mech_token = FAKE_AP_REQ})); }, "unexpected token");
    expectKerberosError([&] { acceptor.processToken(negTokenResp({}, FAKE_AP_REQ, {})); }, "already failed");
}

TEST(KerberosSPNEGO, InitialTokenCheckWithoutKeytab)
{
    /// The tokens of real initiators pass: SPNEGO and plain Kerberos.
    checkInitialNegotiateToken(MIT_INIT_TOKEN);
    checkInitialNegotiateToken(RAW_AP_REQ);
    expectKerberosError([] { checkInitialNegotiateToken(""); }, "the initial token is empty");
    expectKerberosError([] { checkInitialNegotiateToken(NTLM_NEGOTIATE); }, "NTLM is not supported");
    expectKerberosError([] { checkInitialNegotiateToken("garbage"); }, "");
    /// Another mechanism, and a long OID that is not copied into the message.
    expectKerberosError([] { checkInitialNegotiateToken(framed(unhexString("2b06010401823702020a"), "x")); }, "NTLM");
    expectKerberosError([] { checkInitialNegotiateToken(framed(String(100, '\x01'), "x")); }, "an object identifier of 100 bytes");
    /// A supported mechanism without a token after the OID.
    expectKerberosError([] { checkInitialNegotiateToken(framed(OID::SPNEGO, "")); }, "no mechanism token");
    expectKerberosError([] { checkInitialNegotiateToken(framed(OID::KRB5, "")); }, "no mechanism token");
}
