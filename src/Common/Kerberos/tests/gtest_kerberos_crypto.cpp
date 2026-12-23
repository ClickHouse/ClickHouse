#include <gtest/gtest.h>

#include <Common/Exception.h>
#include <Common/Kerberos/Crypto.h>
#include <Common/Kerberos/CryptoInternal.h>

#include <boost/algorithm/hex.hpp>

#include <functional>
#include <vector>

using namespace DB;
using namespace DB::Kerberos;

namespace DB::ErrorCodes
{
    extern const int KERBEROS_ERROR;
}

namespace
{

String unhex(std::string_view hex)
{
    return boost::algorithm::unhex(String(hex));
}

String hex(std::string_view data)
{
    return boost::algorithm::hex(String(data));
}

EncryptionKey makeKey(Int32 type, std::string_view hex_value)
{
    return EncryptionKey{.type = type, .value = unhex(hex_value)};
}

constexpr Int32 supported_types[] = {17, 18, 19, 20};

/// Returns the message of the `KERBEROS_ERROR` exception thrown by `function`, fails the test otherwise.
String expectKerberosError(const std::function<void()> & function)
{
    try
    {
        function();
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::KERBEROS_ERROR) << e.message();
        return e.message();
    }
    ADD_FAILURE() << "No exception";
    return {};
}

}

/// RFC 3961, appendix A.1, and `t_nfold.c` of MIT.
TEST(KerberosCrypto, NFold)
{
    struct Vector
    {
        std::string_view input;
        size_t bits;
        std::string_view expected;
    };
    const Vector vectors[] = {
        {"012345", 64, "BE072631276B1955"},
        {"password", 56, "78A07B6CAF85FA"},
        {"Rough Consensus, and Running Code", 64, "BB6ED30870B7F0E0"},
        {"password", 168, "59E4A8CA7C0385C3C37B3F6D2000247CB6E6BD5B3E"},
        {"MASSACHVSETTS INSTITVTE OF TECHNOLOGY", 192, "DB3B0D8F0B061E603282B308A50841229AD798FAB9540C1B"},
        {"Q", 168, "518A54A215A8452A518A54A215A8452A518A54A215"},
        {"ba", 168, "FB25D531AE8974499F52FD92EA9857C4BA24CF297E"},
        {"kerberos", 64, "6B65726265726F73"},
        {"kerberos", 128, "6B65726265726F737B9B5B2B93132B93"},
        {"kerberos", 168, "8372C236344E5F1550CD0747E15D62CA7A5A3BCEA4"},
        {"kerberos", 256, "6B65726265726F737B9B5B2B93132B935C9BDCDAD95C9899C4CAE4DEE6D6CAE4"},
        {"basch", 192, "1AAB6B42964B98B21F8CDE2D2448BA3455D7862C9731643F"},
        {"eichin", 192, "65696368696E4B732B4B1B43DA1A5B995A58D2C6D0D2DCCA"},
        {"sommerfeld", 192, "2F7A98557C6EE4ABADF4E71192DD442BD4FF5325A5DEF75C"},
    };
    for (const auto & vector : vectors)
        EXPECT_EQ(hex(CryptoInternal::nfold(vector.input, vector.bits / 8)), vector.expected) << vector.input << " " << vector.bits;
}

/// RFC 3962, appendix B: AES-128 with ciphertext stealing and a zero initial vector.
TEST(KerberosCrypto, CiphertextStealing)
{
    const String key = "chicken teriyaki";
    const std::string_view input = "I would like the General Gau's Chicken, please, and wonton soup.";
    struct Vector
    {
        size_t size;
        std::string_view expected;
    };
    const Vector vectors[] = {
        {17, "C6353568F2BF8CB4D8A580362DA7FF7F97"},
        {31, "FC00783E0EFDB2C1D445D4C8EFF7ED2297687268D6ECCCC0C07B25E25ECFE5"},
        {32, "39312523A78662D5BE7FCBCC98EBF5A897687268D6ECCCC0C07B25E25ECFE584"},
        {47, "97687268D6ECCCC0C07B25E25ECFE584B3FFFD940C16A18C1B5549D2F838029E39312523A78662D5BE7FCBCC98EBF5"},
        {48, "97687268D6ECCCC0C07B25E25ECFE5849DAD8BBB96C4CDC03BC103E1A194BBD839312523A78662D5BE7FCBCC98EBF5A8"},
        {64,
         "97687268D6ECCCC0C07B25E25ECFE58439312523A78662D5BE7FCBCC98EBF5A8"
         "4807EFE836EE89A526730DBC2F7BC8409DAD8BBB96C4CDC03BC103E1A194BBD8"},
    };
    for (const auto & vector : vectors)
    {
        const std::string_view plaintext = input.substr(0, vector.size);
        const String ciphertext = CryptoInternal::encryptCTS(key, plaintext);
        EXPECT_EQ(hex(ciphertext), vector.expected) << vector.size;
        EXPECT_EQ(CryptoInternal::decryptCTS(key, ciphertext), plaintext) << vector.size;
    }

    /// A single block is plain CBC, which is the first block of the longer vectors.
    EXPECT_EQ(hex(CryptoInternal::encryptCTS(key, input.substr(0, 16))), "97687268D6ECCCC0C07B25E25ECFE584");

    /// Every length from one block to five, with both key sizes.
    const String key256 = "chicken teriyaki chicken teriyak";
    for (size_t size = 16; size <= 80; ++size)
    {
        String data;
        for (size_t i = 0; i < size; ++i)
            data.push_back(static_cast<char>(i * 7 + 3));
        EXPECT_EQ(CryptoInternal::decryptCTS(key, CryptoInternal::encryptCTS(key, data)), data) << size;
        EXPECT_EQ(CryptoInternal::decryptCTS(key256, CryptoInternal::encryptCTS(key256, data)), data) << size;
        EXPECT_EQ(CryptoInternal::encryptCTS(key, data).size(), size);
    }
}

/// `t_derive.c` of MIT and RFC 8009, appendix A (`Kc`, `Ke`, `Ki` for usage 2).
TEST(KerberosCrypto, DeriveKey)
{
    struct Vector
    {
        Int32 type;
        Int32 usage;
        UInt8 purpose;
        std::string_view key;
        std::string_view expected;
    };
    const Vector vectors[] = {
        {17, 2, 0x99, "42263C6E89F4FC28B8DF68EE09799F15", "34280A382BC92769B2DA2F9EF066854B"},
        {17, 2, 0xAA, "42263C6E89F4FC28B8DF68EE09799F15", "5B14FC4E250E14DDF9DCCF1AF6674F53"},
        {17, 2, 0x55, "42263C6E89F4FC28B8DF68EE09799F15", "4ED31063621684F09AE8D89991AF3E8F"},
        {18, 2, 0x99, "FE697B52BC0D3CE14432BA036A92E65BBB52280990A2FA27883998D72AF30161",
         "BFAB388BDCB238E9F9C98D6A878304F04D30C82556375AC507A7A852790F4674"},
        {18, 2, 0xAA, "FE697B52BC0D3CE14432BA036A92E65BBB52280990A2FA27883998D72AF30161",
         "C7CFD9CD75FE793A586A542D87E0D1396F1134A104BB1A9190B8C90ADA3DDF37"},
        {18, 2, 0x55, "FE697B52BC0D3CE14432BA036A92E65BBB52280990A2FA27883998D72AF30161",
         "97151B4C76945063E2EB0529DC067D97D7BBA90776D8126D91F34F3101AEA8BA"},
        {19, 2, 0x99, "3705D96080C17728A0E800EAB6E0D23C", "B31A018A48F54776F403E9A396325DC3"},
        {19, 2, 0xAA, "3705D96080C17728A0E800EAB6E0D23C", "9B197DD1E8C5609D6E67C3E37C62C72E"},
        {19, 2, 0x55, "3705D96080C17728A0E800EAB6E0D23C", "9FDA0E56AB2D85E1569A688696C26A6C"},
        {20, 2, 0x99, "6D404D37FAF79F9DF0D33568D320669800EB4836472EA8A026D16B7182460C52",
         "EF5718BE86CC84963D8BBB5031E9F5C4BA41F28FAF69E73D"},
        {20, 2, 0xAA, "6D404D37FAF79F9DF0D33568D320669800EB4836472EA8A026D16B7182460C52",
         "56AB22BEE63D82D7BC5227F6773F8EA7A5EB1C825160C38312980C442E5C7E49"},
        {20, 2, 0x55, "6D404D37FAF79F9DF0D33568D320669800EB4836472EA8A026D16B7182460C52",
         "69B16514E3CD8E56B82010D5C73012B622C4D00FFC23ED1F"},
    };
    for (const auto & vector : vectors)
    {
        EXPECT_EQ(hex(CryptoInternal::deriveKey(makeKey(vector.type, vector.key), vector.usage, vector.purpose)), vector.expected)
            << vector.type << " " << int(vector.purpose);
    }
}

namespace
{

struct EncryptionVector
{
    Int32 type;
    Int32 usage;
    std::string_view plaintext;
    std::string_view key;
    std::string_view ciphertext;
};

/// `t_decrypt.c` of MIT; the vectors of 19 and 20 are those of RFC 8009, appendix A.
const EncryptionVector encryption_vectors[] = {
    {17, 0, "", "5A5C0F0BA54F3828B2195E66CA24A289", "49FF8E11C173D9583A3254FBE7B1F1DF36C538E8416784A1672E6676"},
    {17, 1, "31", "98450E3F3BAA13F5C99BEB936981B06F", "F86742F537B35DC2174A4DBAA920FAF9042090B065E1EBB1CAD9A65394"},
    {17, 2, "392062797465737373", "9062430C8CDA3388922E6D6A509F5B7A",
     "68FB9679601F45C78857B2BF820FD6E53ECA8D42FD4B1D7024A09205ABB7CD2EC26C355D2F"},
    {17, 3, "31332062797465732062797465", "033EE6502C54FD23E27791E987983827",
     "EC366D0327A933BF49330E650E49BC6B974637FE80BF532FE51795B4809718E6194724DB948D1FD637"},
    {17, 4, "333020627974657320627974657320627974657320627974657320627974", "DCEEB70B3DE76562E689226C76429148",
     "C96081032D5D8EEB7E32B4089F789D0FAA481DEA74C0F97CBF3146DDFCF8E800156ECB532FC203E30FF600B63B350939FECE510F02D7FF1E7BAC"},
    {18, 0, "", "17F275F2954F2ED1F90C377BA7F4D6A369AA0136E0BF0C927AD6133C693759A9",
     "E5094C55EE7B38262E2B044280B069379A95BF95BD8376FB3281B435"},
    {18, 1, "31", "B9477E1FF0329C0050E20CE6C72D2DFF27E8FE541AB0954429A9CB5B4F7B1E2A",
     "406150B97AEB76D43B36B62CC1ECDFBE6F40E95755E0BEB5C27825F3A4"},
    {18, 2, "392062797465737373", "B1AE4CD8462AFF1677053CC9279AAC30B796FB81CE21474DD3DDBCFEA4EC76D7",
     "09957AA25FCAF88F7B39E4406E633012D5FEA21853F6478DA7065CAEF41FD454A40824EEC5"},
    {18, 3, "31332062797465732062797465", "E5A72BE9B7926C1225BAFEF9C1872E7BA4CDB2B17893D84ABD90ACDD8764D966",
     "D8F1AAFEEC84587CC3E700A774E56651A6D693E174EC4473B5E6D96F80297A653FB818AD893E719F96"},
    {18, 4, "333020627974657320627974657320627974657320627974657320627974",
     "F1C795E9248A09338D82C3F8D5B567040B0110736845041347235B1404231398",
     "D1137A4D634CFECE924DBC3BF6790648BD5CFF7DE0E7B99460211D0DAEF3D79A295C688858F3B34B9CBD6EEBAE81DAF6B734D4D498B6714F1C1D"},
    {19, 2, "", "3705D96080C17728A0E800EAB6E0D23C", "EF85FB890BB8472F4DAB20394DCA781DAD877EDA39D50C870C0D5A0A8E48C718"},
    {19, 2, "000102030405", "3705D96080C17728A0E800EAB6E0D23C",
     "84D7F30754ED987BAB0BF3506BEB09CFB55402CEF7E6877CE99E247E52D16ED4421DFDF8976C"},
    {19, 2, "000102030405060708090A0B0C0D0E0F", "3705D96080C17728A0E800EAB6E0D23C",
     "3517D640F50DDC8AD3628722B3569D2AE07493FA8263254080EA65C1008E8FC295FB4852E7D83E1E7C48C37EEBE6B0D3"},
    {19, 2, "000102030405060708090A0B0C0D0E0F1011121314", "3705D96080C17728A0E800EAB6E0D23C",
     "720F73B18D9859CD6CCB4346115CD336C70F58EDC0C4437C5573544C31C813BCE1E6D072C186B39A413C2F92CA9B8334A287FFCBFC"},
    {20, 2, "", "6D404D37FAF79F9DF0D33568D320669800EB4836472EA8A026D16B7182460C52",
     "41F53FA5BFE7026D91FAF9BE959195A058707273A96A40F0A01960621AC612748B9BBFBE7EB4CE3C"},
    {20, 2, "000102030405", "6D404D37FAF79F9DF0D33568D320669800EB4836472EA8A026D16B7182460C52",
     "4ED7B37C2BCAC8F74F23C1CF07E62BC7B75FB3F637B9F559C7F664F69EAB7B6092237526EA0D1F61CB20D69D10F2"},
    {20, 2, "000102030405060708090A0B0C0D0E0F", "6D404D37FAF79F9DF0D33568D320669800EB4836472EA8A026D16B7182460C52",
     "BC47FFEC7998EB91E8115CF8D19DAC4BBBE2E163E87DD37F49BECA92027764F68CF51F14D798C2273F35DF574D1F932E40C4FF255B36A266"},
    {20, 2, "000102030405060708090A0B0C0D0E0F1011121314", "6D404D37FAF79F9DF0D33568D320669800EB4836472EA8A026D16B7182460C52",
     "40013E2DF58E8751957D2878BCD2D6FE101CCFD556CB1EAE79DB3C3EE86429F2B2A602AC86FEF6ECB647D6295FAE077A1FEB517508D2C16B4192E01F62"},
};

/// Ciphertexts made by `krb5_c_encrypt` of the installed MIT krb5 1.19.2 (`libk5crypto`), each one decrypted back by
/// `krb5_c_decrypt` there. They cover the plaintext sizes missing in `t_decrypt.c`: exactly one block (16), one block
/// and one byte (17), two blocks (32) for the SHA-1 types, and one byte and two blocks for the SHA-2 types.
const EncryptionVector mit_generated_vectors[] = {
    {17, 7, "01060B10151A1F24292E33383D42474C", "8B7F2A5B9C1D4E6F00112233445566A7",
     "AD4319F3C981BC56F8D2701CB4F6559E41C85E297FAE74C4B8995ACEAE6056676D8727E9229B00DDD2E33EEA"},
    {17, 7, "01060B10151A1F24292E33383D42474C51", "8B7F2A5B9C1D4E6F00112233445566A7",
     "197B6172D02E95F071DDFA5467427FAA010C76626EF113B9320876C2B407864240F02D7D1F45FC6FDA60B73F19"},
    {17, 7, "01060B10151A1F24292E33383D42474C51565B60656A6F74797E83888D92979C", "8B7F2A5B9C1D4E6F00112233445566A7",
     "39DC97A3C9AFFC8AD402E712449DA801C4E52AB418221913054BCAF7D2F15B42F0055BBF1BB79824E3380086F6D8941CCC8406551F5830A20D6AFEB0"},
    {18, 7, "01060B10151A1F24292E33383D42474C", "0A1B2C3D4E5F60718293A4B5C6D7E8F900112233445566778899AABBCCDDEEFF",
     "14F26C41FC7FF5952783F15A3DB026752924C5A22CC18641FF6E0F19EB130DD7361E40DE442A570C88E5DBDC"},
    {18, 7, "01060B10151A1F24292E33383D42474C51", "0A1B2C3D4E5F60718293A4B5C6D7E8F900112233445566778899AABBCCDDEEFF",
     "E123E54288EE81EA397F45501716A265897F6E0C4BDA8035FAE2D31E187FF49528D9973E3F40583C390B0F5316"},
    {18, 7, "01060B10151A1F24292E33383D42474C51565B60656A6F74797E83888D92979C", "0A1B2C3D4E5F60718293A4B5C6D7E8F900112233445566778899AABBCCDDEEFF",
     "0A1C8F8F8E16D64AF8B93621C2EDE145660CF6AE9B66164BF0E05A5487E84F50B59B0E1359F5ADD05133790FE11788A12B9A743CB5DBD0AD8488A397"},
    {19, 7, "01", "F0E1D2C3B4A5968778695A4B3C2D1E0F",
     "CD9309344B14E92A35BEEBBDA01F9A18B9F07F467A9A26BAE6355CE62743D2C099"},
    {19, 7, "01060B10151A1F24292E33383D42474C51565B60656A6F74797E83888D92979C", "F0E1D2C3B4A5968778695A4B3C2D1E0F",
     "1D259110901D976B8295F2FAE7C2038429FA6B434D67BBC15B197758AD97A6976D6AD74DBBD60DCF578263C0B4183C448FF967FE7A89F3074364E42F267CAC25"},
    {20, 7, "01", "1F2E3D4C5B6A79888796A5B4C3D2E1F00F1E2D3C4B5A69788796A5B4C3D2E1F0",
     "03F3A72800D04874AB984F1DF96150475E20CFA20F7FABE69C283A7D78270B15AC501D8B2199806424"},
    {20, 7, "01060B10151A1F24292E33383D42474C51565B60656A6F74797E83888D92979C", "1F2E3D4C5B6A79888796A5B4C3D2E1F00F1E2D3C4B5A69788796A5B4C3D2E1F0",
     "AD0EC0D49A7118801FA2D440993F61E41710D30C90FC1C882174893F66835FC07F98898AE49DA9019334E4E419D5F2A09849F96725435B80952D440079FE1A816362B991DF01A86E"},
};

/// Decrypts the ciphertext, then encrypts again with the confounder found inside and expects the same bytes.
void checkKnownAnswer(const EncryptionVector & vector)
{
    const EncryptionKey key = makeKey(vector.type, vector.key);
    const String ciphertext = unhex(vector.ciphertext);
    EXPECT_EQ(hex(decrypt(key, vector.usage, ciphertext)), vector.plaintext) << vector.type << " " << vector.ciphertext;
    EXPECT_EQ(ciphertextSize(vector.type, vector.plaintext.size() / 2), ciphertext.size());

    const String encryption_key = CryptoInternal::deriveKey(key, vector.usage, CryptoInternal::ENCRYPTION_KEY);
    const size_t encrypted_size = ciphertext.size() - checksumSize(vector.type);
    const std::string_view encrypted = std::string_view(ciphertext).substr(0, encrypted_size);
    const String confounder = CryptoInternal::decryptCTS(encryption_key, encrypted).substr(0, 16);
    EXPECT_EQ(hex(encryptWithConfounder(key, vector.usage, unhex(vector.plaintext), confounder)), vector.ciphertext);

    /// Another key usage does not decrypt.
    expectKerberosError([&] { decrypt(key, vector.usage + 1, ciphertext); });
}

}

TEST(KerberosCrypto, DecryptKnownAnswers)
{
    for (const auto & vector : encryption_vectors)
        checkKnownAnswer(vector);
}

TEST(KerberosCrypto, DecryptMitGenerated)
{
    for (const auto & vector : mit_generated_vectors)
        checkKnownAnswer(vector);
}

/// Every known answer ciphertext is rejected after one change, with the same message for all of them.
TEST(KerberosCrypto, KnownAnswerNegativeCases)
{
    const auto check = [](const EncryptionVector & vector)
    {
        const EncryptionKey key = makeKey(vector.type, vector.key);
        const String ciphertext = unhex(vector.ciphertext);
        const String reference_message = expectKerberosError([&] { decrypt(key, vector.usage, ""); });
        const size_t checksum_offset = ciphertext.size() - checksumSize(vector.type);

        /// Flip one bit in the encrypted part: first byte, middle and last byte before the HMAC.
        for (size_t position : {size_t(0), checksum_offset / 2, checksum_offset - 1})
        {
            String tampered = ciphertext;
            tampered[position] = static_cast<char>(tampered[position] ^ 0x01);
            EXPECT_EQ(expectKerberosError([&] { decrypt(key, vector.usage, tampered); }), reference_message);
        }

        /// Flip one bit in the HMAC: first and last byte.
        for (size_t position : {checksum_offset, ciphertext.size() - 1})
        {
            String tampered = ciphertext;
            tampered[position] = static_cast<char>(tampered[position] ^ 0x80);
            EXPECT_EQ(expectKerberosError([&] { decrypt(key, vector.usage, tampered); }), reference_message);
        }

        /// Shorter than the confounder plus the HMAC, and exactly that size with zeroes.
        const size_t overhead = encryptionOverhead(vector.type);
        EXPECT_EQ(expectKerberosError([&] { decrypt(key, vector.usage, std::string_view(ciphertext).substr(0, overhead - 1)); }),
                  reference_message);
        EXPECT_EQ(expectKerberosError([&] { decrypt(key, vector.usage, String(overhead - 1, '\0')); }), reference_message);
        expectKerberosError([&] { decrypt(key, vector.usage, String(overhead, '\0')); });

        /// Wrong key usage and wrong key.
        EXPECT_EQ(expectKerberosError([&] { decrypt(key, vector.usage + 1, ciphertext); }), reference_message);
        EXPECT_EQ(expectKerberosError([&] { decrypt(key, vector.usage ^ 0x100, ciphertext); }), reference_message);
        String other_key_value = key.value;
        other_key_value[0] = static_cast<char>(other_key_value[0] ^ 0x01);
        EXPECT_EQ(expectKerberosError([&] { decrypt({.type = vector.type, .value = other_key_value}, vector.usage, ciphertext); }),
                  reference_message);
    };
    for (const auto & vector : encryption_vectors)
        check(vector);
    for (const auto & vector : mit_generated_vectors)
        check(vector);
}

/// RFC 8009, appendix A: the encryption vectors with the confounders given there.
TEST(KerberosCrypto, EncryptRFC8009)
{
    const std::string_view confounders[] = {
        "7E5895EAF2672435BAD817F545A37148",
        "7BCA285E2FD4130FB55B1A5C83BC5B24",
        "56AB21713FF62C0A1457200F6FA9948F",
        "A7A4E29A4728CE10664FB64E49AD3FAC",
        "F764E9FA15C276478B2C7D0C4E5F58E4",
        "B80D3251C1F6471494256FFE712D0B9A",
        "53BF8A0D105265D4E276428624CE5E63",
        "763E65367E864F02F55153C7E3B58AF1",
    };
    size_t index = 0;
    for (const auto & vector : encryption_vectors)
    {
        if (vector.type < 19)
            continue;
        ASSERT_LT(index, std::size(confounders));
        const EncryptionKey key = makeKey(vector.type, vector.key);
        EXPECT_EQ(hex(encryptWithConfounder(key, vector.usage, unhex(vector.plaintext), unhex(confounders[index]))), vector.ciphertext);
        ++index;
    }
    EXPECT_EQ(index, std::size(confounders));
}

/// `t_cksums.c` of MIT; the vectors of 19 and 20 are those of RFC 8009, appendix A.
TEST(KerberosCrypto, ChecksumKnownAnswers)
{
    struct Vector
    {
        Int32 type;
        Int32 usage;
        std::string_view data;
        std::string_view key;
        std::string_view expected;
    };
    const Vector vectors[] = {
        {17, 3, "6569676874206E696E652074656E20656C6576656E207477656C766520746869727465656E", "9062430C8CDA3388922E6D6A509F5B7A",
         "01A4B088D45628F6946614E3"},
        {18, 4, "666F75727465656E", "B1AE4CD8462AFF1677053CC9279AAC30B796FB81CE21474DD3DDBCFEA4EC76D7", "E08739E3279E2903EC8E3836"},
        {19, 2, "000102030405060708090A0B0C0D0E0F1011121314", "3705D96080C17728A0E800EAB6E0D23C", "D78367186643D67B411CBA9139FC1DEE"},
        {20, 2, "000102030405060708090A0B0C0D0E0F1011121314", "6D404D37FAF79F9DF0D33568D320669800EB4836472EA8A026D16B7182460C52",
         "45EE791567EEFCA37F4AC1E0222DE80D43C3BFA06699672A"},
    };
    for (const auto & vector : vectors)
    {
        const EncryptionKey key = makeKey(vector.type, vector.key);
        const String data = unhex(vector.data);
        EXPECT_EQ(hex(checksum(key, vector.usage, data)), vector.expected);
        EXPECT_TRUE(verifyChecksum(key, vector.usage, data, unhex(vector.expected)));
        EXPECT_FALSE(verifyChecksum(key, vector.usage + 1, data, unhex(vector.expected)));
        EXPECT_FALSE(verifyChecksum(key, vector.usage, data + "x", unhex(vector.expected)));
    }
}

TEST(KerberosCrypto, Sizes)
{
    EXPECT_EQ(keySize(17), 16);
    EXPECT_EQ(keySize(18), 32);
    EXPECT_EQ(keySize(19), 16);
    EXPECT_EQ(keySize(20), 32);
    EXPECT_EQ(checksumSize(17), 12);
    EXPECT_EQ(checksumSize(18), 12);
    EXPECT_EQ(checksumSize(19), 16);
    EXPECT_EQ(checksumSize(20), 24);
    EXPECT_EQ(checksumType(17), 15);
    EXPECT_EQ(checksumType(18), 16);
    EXPECT_EQ(checksumType(19), 19);
    EXPECT_EQ(checksumType(20), 20);
    for (Int32 type : supported_types)
    {
        EXPECT_EQ(confounderSize(type), 16);
        EXPECT_EQ(encryptionOverhead(type), 16 + checksumSize(type));
        EXPECT_EQ(ciphertextSize(type, 5), 21 + checksumSize(type));
        const EncryptionKey key = generateRandomKey(type);
        EXPECT_EQ(key.type, type);
        EXPECT_EQ(key.value.size(), keySize(type));
        EXPECT_NE(generateRandomKey(type).value, key.value);
    }
    EXPECT_EQ(randomBytes(0).size(), 0);
    EXPECT_EQ(randomBytes(37).size(), 37);
}

TEST(KerberosCrypto, RoundTrip)
{
    for (Int32 type : supported_types)
    {
        const EncryptionKey key = generateRandomKey(type);
        for (size_t size = 0; size <= 100; ++size)
        {
            const String plaintext = randomBytes(size);
            const String ciphertext = encrypt(key, KeyUsage::AP_REQ_AUTHENTICATOR, plaintext);
            EXPECT_EQ(ciphertext.size(), ciphertextSize(type, size));
            EXPECT_EQ(decrypt(key, KeyUsage::AP_REQ_AUTHENTICATOR, ciphertext), plaintext) << type << " " << size;
            /// The confounder is random.
            EXPECT_NE(encrypt(key, KeyUsage::AP_REQ_AUTHENTICATOR, plaintext), ciphertext);

            const String sum = checksum(key, KeyUsage::GSS_INITIATOR_SIGN, plaintext);
            EXPECT_EQ(sum.size(), checksumSize(type));
            EXPECT_TRUE(verifyChecksum(key, KeyUsage::GSS_INITIATOR_SIGN, plaintext, sum));
            EXPECT_FALSE(verifyChecksum(key, KeyUsage::GSS_ACCEPTOR_SIGN, plaintext, sum));
        }
    }
}

TEST(KerberosCrypto, TamperingIsDetected)
{
    for (Int32 type : supported_types)
    {
        const EncryptionKey key = generateRandomKey(type);
        for (size_t size : {0, 1, 15, 16, 17, 40})
        {
            const String plaintext = randomBytes(size);
            const String ciphertext = encrypt(key, KeyUsage::GSS_ACCEPTOR_SEAL, plaintext);
            const String reference_message = expectKerberosError([&] { decrypt(key, KeyUsage::GSS_ACCEPTOR_SEAL, ""); });

            for (size_t position = 0; position < ciphertext.size(); ++position)
            {
                for (int mask : {0x01, 0x80})
                {
                    String tampered = ciphertext;
                    tampered[position] = static_cast<char>(tampered[position] ^ mask);
                    const String message = expectKerberosError([&] { decrypt(key, KeyUsage::GSS_ACCEPTOR_SEAL, tampered); });
                    EXPECT_EQ(message, reference_message);
                }
            }

            /// Every truncation and an appended byte.
            for (size_t length = 0; length < ciphertext.size(); ++length)
            {
                const std::string_view truncated = std::string_view(ciphertext).substr(0, length);
                const String message = expectKerberosError([&] { decrypt(key, KeyUsage::GSS_ACCEPTOR_SEAL, truncated); });
                EXPECT_EQ(message, reference_message);
            }
            expectKerberosError([&] { decrypt(key, KeyUsage::GSS_ACCEPTOR_SEAL, ciphertext + "x"); });
            expectKerberosError([&] { decrypt(key, KeyUsage::GSS_ACCEPTOR_SEAL, std::string_view(ciphertext).substr(1)); });

            /// Another key of the same type.
            expectKerberosError([&] { decrypt(generateRandomKey(type), KeyUsage::GSS_ACCEPTOR_SEAL, ciphertext); });

            const String sum = checksum(key, KeyUsage::GSS_ACCEPTOR_SIGN, plaintext);
            for (size_t position = 0; position < sum.size(); ++position)
            {
                String tampered = sum;
                tampered[position] = static_cast<char>(tampered[position] ^ 0x01);
                EXPECT_FALSE(verifyChecksum(key, KeyUsage::GSS_ACCEPTOR_SIGN, plaintext, tampered));
            }
            for (size_t length = 0; length < sum.size(); ++length)
                EXPECT_FALSE(verifyChecksum(key, KeyUsage::GSS_ACCEPTOR_SIGN, plaintext, sum.substr(0, length)));
            EXPECT_FALSE(verifyChecksum(key, KeyUsage::GSS_ACCEPTOR_SIGN, plaintext, sum + "x"));
            if (!plaintext.empty())
            {
                String tampered = plaintext;
                tampered[0] = static_cast<char>(tampered[0] ^ 0x01);
                EXPECT_FALSE(verifyChecksum(key, KeyUsage::GSS_ACCEPTOR_SIGN, tampered, sum));
            }
        }
    }
}

TEST(KerberosCrypto, WrongKeyLength)
{
    for (Int32 type : supported_types)
    {
        for (size_t length : {0, 1, 15, 17, 24, 31, 33, 64})
        {
            if (length == keySize(type))
                continue;
            const EncryptionKey key{.type = type, .value = String(length, 'k')};
            const String data(40, 'd');
            expectKerberosError([&] { checkKey(key); });
            expectKerberosError([&] { encrypt(key, 1, data); });
            expectKerberosError([&] { encryptWithConfounder(key, 1, data, String(16, 'c')); });
            expectKerberosError([&] { decrypt(key, 1, data); });
            expectKerberosError([&] { checksum(key, 1, data); });
            expectKerberosError([&] { verifyChecksum(key, 1, data, String(checksumSize(type), 'c')); });
        }
    }
}

TEST(KerberosCrypto, WrongConfounderLength)
{
    const EncryptionKey key = generateRandomKey(18);
    EXPECT_THROW(encryptWithConfounder(key, 1, "data", String(15, 'c')), Exception);
    EXPECT_THROW(encryptWithConfounder(key, 1, "data", String(17, 'c')), Exception);
}

TEST(KerberosCrypto, UnsupportedEncryptionTypes)
{
    for (Int32 type : {1, 3, 16, 23, 25, 26, 0, -1})
    {
        const String message = expectKerberosError([&] { checkEncryptionType(type); });
        EXPECT_NE(message.find(encryptionTypeName(type)), String::npos) << message;
        expectKerberosError([&] { keySize(type); });
        expectKerberosError([&] { confounderSize(type); });
        expectKerberosError([&] { checksumSize(type); });
        expectKerberosError([&] { checksumType(type); });
        expectKerberosError([&] { encryptionOverhead(type); });
        expectKerberosError([&] { ciphertextSize(type, 10); });
        expectKerberosError([&] { generateRandomKey(type); });
        for (size_t length : {16, 32})
        {
            const EncryptionKey key{.type = type, .value = String(length, 'k')};
            const String data(64, 'd');
            expectKerberosError([&] { checkKey(key); });
            expectKerberosError([&] { encrypt(key, 1, data); });
            expectKerberosError([&] { encryptWithConfounder(key, 1, data, String(16, 'c')); });
            expectKerberosError([&] { decrypt(key, 1, data); });
            expectKerberosError([&] { checksum(key, 1, data); });
            expectKerberosError([&] { verifyChecksum(key, 1, data, String(12, 'c')); });
        }
    }
}

TEST(KerberosCrypto, NFoldSizesAreBounded)
{
    EXPECT_EQ(CryptoInternal::nfold(String(64, 'a'), 64).size(), 64U);
    EXPECT_ANY_THROW(CryptoInternal::nfold(String(65, 'a'), 16));
    EXPECT_ANY_THROW(CryptoInternal::nfold("a", 65));
    EXPECT_ANY_THROW(CryptoInternal::nfold("", 16));
    EXPECT_ANY_THROW(CryptoInternal::nfold("a", 0));
}

TEST(KerberosCrypto, MessageSizeLimit)
{
    for (Int32 type : supported_types)
    {
        const EncryptionKey key = generateRandomKey(type);
        const size_t overhead = encryptionOverhead(type);
        /// A ciphertext one byte over the limit is refused before anything is allocated for it.
        const String too_large(MAX_CRYPTO_MESSAGE_SIZE + overhead + 1, '\0');
        String message = expectKerberosError([&] { decrypt(key, KeyUsage::GSS_ACCEPTOR_SEAL, too_large); });
        EXPECT_NE(message.find("larger than the limit"), String::npos) << message;
        message = expectKerberosError(
            [&] { encrypt(key, KeyUsage::GSS_ACCEPTOR_SEAL, std::string_view(too_large).substr(0, MAX_CRYPTO_MESSAGE_SIZE + 1)); });
        EXPECT_NE(message.find("larger than the limit"), String::npos) << message;
    }
}
