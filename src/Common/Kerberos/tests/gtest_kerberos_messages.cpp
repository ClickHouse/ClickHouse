#include <gtest/gtest.h>

#include <Common/Exception.h>
#include <Common/Kerberos/ASN1.h>
#include <Common/Kerberos/Messages.h>

namespace DB::ErrorCodes
{
    extern const int KERBEROS_ERROR;
}

/// Tests set only the fields that matter for them.
#pragma clang diagnostic ignored "-Wmissing-designated-field-initializers"

using namespace DB;
using namespace DB::Kerberos;
using DB::Kerberos::ASN1::FieldReader;
using DB::Kerberos::ASN1::Reader;
using DB::Kerberos::ASN1::Writer;

namespace
{

/// Reference encodings of MIT krb5 (`src/tests/asn.1/reference_encode.out`) of the sample values of `ktest.c`.
/// `encode_krb5_authenticator`
constexpr std::string_view MIT_AUTHENTICATOR =
    "6281A130819EA003020105A1101B0E415448454E412E4D49542E454455A21A3018A003020101A111300F1B066866747361691B0565787472"
    "61A30F300DA003020101A106040431323334A405020301E240A511180F31393934303631303036303331375AA6133011A003020101A10A04"
    "083132333435363738A703020111A8243022300FA003020101A1080406666F6F626172300FA003020101A1080406666F6F626172";
/// `encode_krb5_authenticator(optionals empty)`
constexpr std::string_view MIT_AUTHENTICATOR_OPTIONALS_EMPTY =
    "624F304DA003020105A1101B0E415448454E412E4D49542E454455A21A3018A003020101A111300F1B066866747361691B056578747261A4"
    "05020301E240A511180F31393934303631303036303331375A";
/// `encode_krb5_ticket`
constexpr std::string_view MIT_TICKET =
    "615C305AA003020105A1101B0E415448454E412E4D49542E454455A21A3018A003020101A111300F1B066866747361691B056578747261A3"
    "253023A003020100A103020105A21704156B726241534E2E312074657374206D657373616765";
/// `encode_krb5_enc_tkt_part`
constexpr std::string_view MIT_ENC_TICKET_PART =
    "6382011430820110A007030500FEDCBA98A1133011A003020101A10A04083132333435363738A2101B0E415448454E412E4D49542E454455"
    "A31A3018A003020101A111300F1B066866747361691B056578747261A42E302CA003020101A12504234544552C4D49542E2C415448454E41"
    "2E2C57415348494E47544F4E2E4544552C43532EA511180F31393934303631303036303331375AA611180F31393934303631303036303331"
    "375AA711180F31393934303631303036303331375AA811180F31393934303631303036303331375AA920301E300DA003020102A106040412"
    "D00023300DA003020102A106040412D00023AA243022300FA003020101A1080406666F6F626172300FA003020101A1080406666F6F626172";
/// `encode_krb5_enc_tkt_part(optionals NULL)`
constexpr std::string_view MIT_ENC_TICKET_PART_OPTIONALS_NULL =
    "6381A53081A2A007030500FEDCBA98A1133011A003020101A10A04083132333435363738A2101B0E415448454E412E4D49542E454455A31A"
    "3018A003020101A111300F1B066866747361691B056578747261A42E302CA003020101A12504234544552C4D49542E2C415448454E412E2C"
    "57415348494E47544F4E2E4544552C43532EA511180F31393934303631303036303331375AA711180F31393934303631303036303331375A";
/// `encode_krb5_enc_kdc_rep_part`
constexpr std::string_view MIT_ENC_KDC_REP_PART =
    "7A82010E3082010AA0133011A003020101A10A04083132333435363738A13630343018A0030201FBA111180F313939343036313030363033"
    "31375A3018A0030201FBA111180F31393934303631303036303331375AA20302012AA311180F31393934303631303036303331375AA40703"
    "0500FEDCBA98A511180F31393934303631303036303331375AA611180F31393934303631303036303331375AA711180F3139393430363130"
    "3036303331375AA811180F31393934303631303036303331375AA9101B0E415448454E412E4D49542E454455AA1A3018A003020101A11130"
    "0F1B066866747361691B056578747261AB20301E300DA003020102A106040412D00023300DA003020102A106040412D00023";
/// `encode_krb5_enc_kdc_rep_part(optionals NULL)`
constexpr std::string_view MIT_ENC_KDC_REP_PART_OPTIONALS_NULL =
    "7A81B23081AFA0133011A003020101A10A04083132333435363738A13630343018A0030201FBA111180F3139393430363130303630333137"
    "5A3018A0030201FBA111180F31393934303631303036303331375AA20302012AA407030500FE5CBA98A511180F3139393430363130303630"
    "3331375AA711180F31393934303631303036303331375AA9101B0E415448454E412E4D49542E454455AA1A3018A003020101A111300F1B06"
    "6866747361691B056578747261";
/// `encode_krb5_as_rep`
constexpr std::string_view MIT_AS_REP =
    "6B81EA3081E7A003020105A10302010BA22630243010A10302010DA209040770612D646174613010A10302010DA209040770612D64617461"
    "A3101B0E415448454E412E4D49542E454455A41A3018A003020101A111300F1B066866747361691B056578747261A55E615C305AA0030201"
    "05A1101B0E415448454E412E4D49542E454455A21A3018A003020101A111300F1B066866747361691B056578747261A3253023A003020100"
    "A103020105A21704156B726241534E2E312074657374206D657373616765A6253023A003020100A103020105A21704156B726241534E2E31"
    "2074657374206D657373616765";
/// `encode_krb5_as_rep(optionals NULL)`
constexpr std::string_view MIT_AS_REP_OPTIONALS_NULL =
    "6B81C23081BFA003020105A10302010BA3101B0E415448454E412E4D49542E454455A41A3018A003020101A111300F1B066866747361691B"
    "056578747261A55E615C305AA003020105A1101B0E415448454E412E4D49542E454455A21A3018A003020101A111300F1B06686674736169"
    "1B056578747261A3253023A003020100A103020105A21704156B726241534E2E312074657374206D657373616765A6253023A003020100A1"
    "03020105A21704156B726241534E2E312074657374206D657373616765";
/// `encode_krb5_tgs_rep`
constexpr std::string_view MIT_TGS_REP =
    "6D81EA3081E7A003020105A10302010DA22630243010A10302010DA209040770612D646174613010A10302010DA209040770612D64617461"
    "A3101B0E415448454E412E4D49542E454455A41A3018A003020101A111300F1B066866747361691B056578747261A55E615C305AA0030201"
    "05A1101B0E415448454E412E4D49542E454455A21A3018A003020101A111300F1B066866747361691B056578747261A3253023A003020100"
    "A103020105A21704156B726241534E2E312074657374206D657373616765A6253023A003020100A103020105A21704156B726241534E2E31"
    "2074657374206D657373616765";
/// `encode_krb5_tgs_rep(optionals NULL)`
constexpr std::string_view MIT_TGS_REP_OPTIONALS_NULL =
    "6D81C23081BFA003020105A10302010DA3101B0E415448454E412E4D49542E454455A41A3018A003020101A111300F1B066866747361691B"
    "056578747261A55E615C305AA003020105A1101B0E415448454E412E4D49542E454455A21A3018A003020101A111300F1B06686674736169"
    "1B056578747261A3253023A003020100A103020105A21704156B726241534E2E312074657374206D657373616765A6253023A003020100A1"
    "03020105A21704156B726241534E2E312074657374206D657373616765";
/// `encode_krb5_ap_req`
constexpr std::string_view MIT_AP_REQ =
    "6E819D30819AA003020105A10302010EA207030500FEDCBA98A35E615C305AA003020105A1101B0E415448454E412E4D49542E454455A21A"
    "3018A003020101A111300F1B066866747361691B056578747261A3253023A003020100A103020105A21704156B726241534E2E3120746573"
    "74206D657373616765A4253023A003020100A103020105A21704156B726241534E2E312074657374206D657373616765";
/// `encode_krb5_ap_rep`
constexpr std::string_view MIT_AP_REP =
    "6F333031A003020105A10302010FA2253023A003020100A103020105A21704156B726241534E2E312074657374206D657373616765";
/// `encode_krb5_ap_rep_enc_part`
constexpr std::string_view MIT_ENC_AP_REP_PART =
    "7B363034A011180F31393934303631303036303331375AA105020301E240A2133011A003020101A10A04083132333435363738A303020111";
/// `encode_krb5_ap_rep_enc_part(optionals NULL)`
constexpr std::string_view MIT_ENC_AP_REP_PART_OPTIONALS_NULL =
    "7B1C301AA011180F31393934303631303036303331375AA105020301E240";
/// `encode_krb5_as_req(optionals NULL except server)`
constexpr std::string_view MIT_AS_REQ_ONLY_SERVER =
    "6A693067A103020105A20302010AA45B3059A007030500FEDCBA90A2101B0E415448454E412E4D49542E454455A31A3018A003020101A111"
    "300F1B066866747361691B056578747261A511180F31393934303631303036303331375AA70302012AA8083006020100020101";
/// `encode_krb5_tgs_req(optionals NULL except server)`
constexpr std::string_view MIT_TGS_REQ_ONLY_SERVER =
    "6C693067A103020105A20302010CA45B3059A007030500FEDCBA90A2101B0E415448454E412E4D49542E454455A31A3018A003020101A111"
    "300F1B066866747361691B056578747261A511180F31393934303631303036303331375AA70302012AA8083006020100020101";
/// `encode_krb5_kdc_req_body(optionals NULL except server)`
constexpr std::string_view MIT_KDC_REQ_BODY_ONLY_SERVER =
    "3059A007030500FEDCBA90A2101B0E415448454E412E4D49542E454455A31A3018A003020101A111300F1B066866747361691B0565787472"
    "61A511180F31393934303631303036303331375AA70302012AA8083006020100020101";
/// `encode_krb5_error`
constexpr std::string_view MIT_ERROR =
    "7E81BA3081B7A003020105A10302011EA211180F31393934303631303036303331375AA305020301E240A411180F31393934303631303036"
    "303331375AA505020301E240A60302013CA7101B0E415448454E412E4D49542E454455A81A3018A003020101A111300F1B06686674736169"
    "1B056578747261A9101B0E415448454E412E4D49542E454455AA1A3018A003020101A111300F1B066866747361691B056578747261AB0A1B"
    "086B72623564617461AC0A04086B72623564617461";
/// `encode_krb5_error(optionals NULL)`
constexpr std::string_view MIT_ERROR_OPTIONALS_NULL =
    "7E60305EA003020105A10302011EA305020301E240A411180F31393934303631303036303331375AA505020301E240A60302013CA9101B0E"
    "415448454E412E4D49542E454455AA1A3018A003020101A111300F1B066866747361691B056578747261";
/// `encode_krb5_padata_sequence`
constexpr std::string_view MIT_PADATA_SEQUENCE =
    "30243010A10302010DA209040770612D646174613010A10302010DA209040770612D64617461";
/// `encode_krb5_padata_sequence(empty)`
constexpr std::string_view MIT_PADATA_SEQUENCE_EMPTY =
    "3000";
/// `encode_krb5_etype_info2`
constexpr std::string_view MIT_ETYPE_INFO2 =
    "3051301EA003020100A10D1B0B4D6F72746F6E2773202330A208040673326B3A2030300FA003020101A208040673326B3A2031301EA00302"
    "0102A10D1B0B4D6F72746F6E2773202332A208040673326B3A2032";
/// `encode_krb5_etype_info2(only 1)`
constexpr std::string_view MIT_ETYPE_INFO2_ONLY_1 =
    "3020301EA003020100A10D1B0B4D6F72746F6E2773202330A208040673326B3A2030";
/// `encode_krb5_pa_enc_ts`
constexpr std::string_view MIT_PA_ENC_TS =
    "301AA011180F31393934303631303036303331375AA105020301E240";
/// `encode_krb5_pa_enc_ts (no usec)`
constexpr std::string_view MIT_PA_ENC_TS_NO_USEC =
    "3013A011180F31393934303631303036303331375A";
/// `encode_krb5_enc_data`
constexpr std::string_view MIT_ENC_DATA =
    "3023A003020100A103020105A21704156B726241534E2E312074657374206D657373616765";
/// `encode_krb5_enc_data(MSB-set kvno)`
constexpr std::string_view MIT_ENC_DATA_MSB_SET_KVNO =
    "3026A003020100A1060204FF000000A21704156B726241534E2E312074657374206D657373616765";
/// `encode_krb5_enc_data(kvno=-1)`
constexpr std::string_view MIT_ENC_DATA_KVNO_MINUS_1 =
    "3023A003020100A1030201FFA21704156B726241534E2E312074657374206D657373616765";

/// Captured from the local MIT KDC 1.19.2 test bed: `kinit` of `alice` with a password, then `kvno HTTP/localhost`,
/// and errors for an unknown client and an unknown server. Raw messages without the TCP length prefix.
/// `exchange_alice_password_tgs_cross_realm/001_TEST_request.bin`, 216 bytes.
constexpr std::string_view KDC_AS_REQ =
    "6A81D53081D2A103020105A20302010AA31A3018300AA10402020096A2020400300AA10402020095A2020400A481A93081A6A00703050040"
    "800000A1123010A003020101A10930071B05616C696365A2171B15544553542E434C49434B484F5553452E4C4F43414CA32A3028A0030201"
    "02A121301F1B066B72627467741B15544553542E434C49434B484F5553452E4C4F43414CA511180F32303236313232333130303233375AA6"
    "11180F32303236313233303030303233375AA706020428B9343EA814301202011202011102011402011302011702011A";

/// `exchange_alice_password_tgs_cross_realm/002_TEST_reply.bin`, 819 bytes.
constexpr std::string_view KDC_AS_REP =
    "6B82032F3082032BA003020105A10302010BA23430323030A103020113A229042730253023A003020112A11C1B1A544553542E434C49434B"
    "484F5553452E4C4F43414C616C696365A3171B15544553542E434C49434B484F5553452E4C4F43414CA4123010A003020101A10930071B05"
    "616C696365A5820174618201703082016CA003020105A1171B15544553542E434C49434B484F5553452E4C4F43414CA22A3028A003020102"
    "A121301F1B066B72627467741B15544553542E434C49434B484F5553452E4C4F43414CA382011E3082011AA003020112A103020101A28201"
    "0C048201084EF422A4A2A4A71EFD6D5DC6588DE21E9EE03EA9DEDFDA384BE54021859A0787F19843F44DE2DEFEC553DCC96FA940077BAA2E"
    "427248531C58831FB9FFF00835C03A074FD34078861420E54BF31C2A6FDB912AFB98860B06C527262E997FDA4FE24FB49148BD10C56C4B4C"
    "356D022764307743A0781A86124CFEE8F8766A23E11B9D04C2D7308409A0F47AD0326A3DCBF92A9E3A85C4B79AFA776CF94CC308AE69AB99"
    "77D0FD5833F2BC913C871C3DDD40426A5B75C0E616AE774E11C8093476D027983A54C88C970A846B2C03DEC4CA3261C1E1560326F2EDE5E4"
    "6D9B5391C641D81062092274A305092741A3E4740C5D856FEB1E6A198CEF8A67337BDB247727B0ED936C971DB9A68201423082013EA00302"
    "0112A28201350482013168B012D0246DCB1947FA45B750ED7F1D24FB3D1A4EB549632D9392819358CA15FCB64CD498887EE1D7FD5A14EC46"
    "84C8E4FB11E8A77348A172D85101C6F27665C8DCEB45748E3D86D6ED747FB49A3D4F80559AA9BB3CCAA8ACF8C5D297C8F39F07E6A5CAA454"
    "BC253ECB9AF64BA8ACCA7C683C3FE459AD6EFC92E393CAA5AB79C94AB7DAC3E8DBAC9132E6C3821FFA31156FCBDE98AC4560B53158538881"
    "BE2D1583E6C0BC529D7E53588B52E4605937003DCD284B5566CB39E507EECDBA2B0932F99FF0687B6C2481D42D95E918849952110D420023"
    "63EE7E27AF629667BF2C3BD8932135A0BC09A74F7412F36CA149146F952CF8343B4D95221085CDD060971B249FFAE91F4DCF477E64598C55"
    "BDB3912F7AF570CD48827571D6D6D1CD96BB4111258D20B7B9E58ABF688F93A22E3FDA";

/// `exchange_alice_password_tgs_cross_realm/003_TEST_request.bin`, 984 bytes.
constexpr std::string_view KDC_TGS_REQ =
    "6C8203D4308203D0A103020105A20302010CA382034D3082034930820265A103020101A282025C048202586E82025430820250A003020105"
    "A10302010EA20703050000000000A3820174618201703082016CA003020105A1171B15544553542E434C49434B484F5553452E4C4F43414C"
    "A22A3028A003020102A121301F1B066B72627467741B15544553542E434C49434B484F5553452E4C4F43414CA382011E3082011AA0030201"
    "12A103020101A282010C048201084EF422A4A2A4A71EFD6D5DC6588DE21E9EE03EA9DEDFDA384BE54021859A0787F19843F44DE2DEFEC553"
    "DCC96FA940077BAA2E427248531C58831FB9FFF00835C03A074FD34078861420E54BF31C2A6FDB912AFB98860B06C527262E997FDA4FE24F"
    "B49148BD10C56C4B4C356D022764307743A0781A86124CFEE8F8766A23E11B9D04C2D7308409A0F47AD0326A3DCBF92A9E3A85C4B79AFA77"
    "6CF94CC308AE69AB9977D0FD5833F2BC913C871C3DDD40426A5B75C0E616AE774E11C8093476D027983A54C88C970A846B2C03DEC4CA3261"
    "C1E1560326F2EDE5E46D9B5391C641D81062092274A305092741A3E4740C5D856FEB1E6A198CEF8A67337BDB247727B0ED936C971DB9A481"
    "C23081BFA003020112A281B70481B47037CAB82E92C742E665166F04D086358C138DCB0303D1331A5D72F8BE5990A6CDE2D9438C5CCE1F61"
    "284CFF4BE369B47FC6ED3968A46C11F9016F75A31D0C2C678E05A42AC73419C472A099C03CE888A72DEC8EE1B6B3B81CDE2A695D2242D98F"
    "1648FF1E5B67F4E6A5AD0AA24097B89B74F6FD8DE7BEA3F5A077E0E4FB99B608CC245FF86E510DE149236A6434086AB3B7659C6538948521"
    "C16F87556DC6D76797B8CD75783900901E66AF1A5FE64BA3AB7DFF3081DDA10402020088A281D40481D1A081CE3081CBA1173015A0030201"
    "10A10E040C536E0A386CB67A132EB38515A281AF3081ACA003020112A281A40481A1E488EB3DC006C3F38233E5824CB5B568515BE04D8D9E"
    "4A0C29716BDC7310D24D673B8690170042183B18D646414B068636597E5258B11D56CC1014AB6308E475019816787BFF3106D986BDF4671E"
    "568BC8CFEF5CBECCCF5D5E98A6BA2327C5BE183DAA9123EB43050EFFE3AB4BBAE8C2B37F4DDA4DD09C52A506571EE90928DBFBDA93E56FCF"
    "F07A0A2ED8AAB6B86FFFE550A64693AD4E2FBFF3370492CF8672D4A4733071A00703050040810000A2171B15544553542E434C49434B484F"
    "5553452E4C4F43414CA31C301AA003020101A11330111B04485454501B096C6F63616C686F7374A511180F32303236313232333130303233"
    "375AA7060204534BDA9AA814301202011202011102011402011302011702011A";

/// `exchange_alice_password_tgs_cross_realm/004_TEST_reply.bin`, 912 bytes.
constexpr std::string_view KDC_TGS_REP =
    "6D82038C30820388A003020105A10302010DA281E53081E23081DFA10402020088A281D60481D3A081D03081CDA081CA3081C7A003020112"
    "A281BF0481BC45D5B87096D890335E1480F007E4B4E6000E29761FC176D6C55F5B9188D9010AE133538C48B62014F9B6A78226585DAA0CF9"
    "BF974D295531B9EBB6527961F53ABF501B2C51726D958B6AAFDB07C585DC46E0AEDF6EEE983BE01C605973E71ECB2F7EF61BD5A96AA1E612"
    "C833BC7CC84723DC3E70CA3555F094E7BC19E4296EB7EA934F1688EEF242541601E29BAD2C1B293A4D66A1EBE52B5A28728263DC84CE03D0"
    "873FC6AEAE592D9056039A56054B84E2888C079037FA7546132BA3171B15544553542E434C49434B484F5553452E4C4F43414CA4123010A0"
    "03020101A10930071B05616C696365A5820166618201623082015EA003020105A1171B15544553542E434C49434B484F5553452E4C4F4341"
    "4CA21C301AA003020101A11330111B04485454501B096C6F63616C686F7374A382011E3082011AA003020112A103020101A282010C048201"
    "082B8CC9C5E4EC747A29209FC0B34CC89E7DB52473E9A3261524AC46C3E35EE1C56C3F560E356B05A0D64FB2428958688A0F6758BE98FAA6"
    "6787005389A45803F70D227C239C512FE7F8B11130486C0C67E8AF87C137CCA26CDEF998C40E1B9B1D1C4A02A0172F129D6F793663C372DD"
    "7C6EAF8708E830C161FF215ADFD0044CD96F8FFA4B260802B6C295CB6DEEA459AC1A98979D599DC63DEB7CD65F6E9CA72617B1B09AB6B149"
    "3027B2DB3224E76D46FEF1665C62B2D6CCDB9917F181B07EA98162D84DC15EB33B5D9813083AA0FBEBE2557ED8B7C327FA78C869BC8C7877"
    "4FC2E67EE2C576B1C54F819B34ED40A763B0152161B5CB28CEBBDA2A9564E59068DF2FC139CF8FFA91A681FC3081F9A003020112A281F104"
    "81EE23C673A18A75A4253FFBA49B5D05914199ADC58A0C0249AEF56A5FAD5EC6E4A188E6E331FAE32CAE93043B39294CF2A03EF3FED9D391"
    "19E7C4C3C21EF577DB186C5F04A413C4E50425B7557FD1E5036CD130EFB7334809F677466C2B97B82310959D13CA5BAE5A84DBAB19FE9F84"
    "7E874FC1D432D917FC5D2843CA91CEF596239A8A108453484CB62AE9241503AD0B314186E466226F639410053EFA17527E21B4F94B24EED2"
    "94F1F2B4EE41B7BA5781D06ABAA8CB74F6EAFCCBE277ED6BFF40AD6504DF3AC086AB38FF8F873C86FD157F9D1B9DA07C1F773D633215A6CA"
    "C83E1EF46C552BA0BE294F59BB9CD00B";

/// `exchange_errors/002_TEST_reply.bin`, 186 bytes.
constexpr std::string_view KDC_ERROR_CLIENT_UNKNOWN =
    "7E81B73081B4A003020105A10302011EA411180F32303236313232333030303234375AA5050203032BF5A603020106A7171B15544553542E"
    "434C49434B484F5553452E4C4F43414CA8173015A003020101A10E300C1B0A6E6F7375636875736572A9171B15544553542E434C49434B48"
    "4F5553452E4C4F43414CAA2A3028A003020102A121301F1B066B72627467741B15544553542E434C49434B484F5553452E4C4F43414CAB12"
    "1B10434C49454E545F4E4F545F464F554E44";

/// `exchange_errors/006_TEST_reply.bin`, 454 bytes.
constexpr std::string_view KDC_ERROR_SERVER_UNKNOWN =
    "7E8201C2308201BEA003020105A10302011EA411180F32303236313232333030303234375AA5050203032BF8A603020107A7171B15544553"
    "542E434C49434B484F5553452E4C4F43414CA8123010A003020101A10930071B05616C696365A9171B15544553542E434C49434B484F5553"
    "452E4C4F43414CAA1E301CA003020101A11530131B066E6F737563681B096C6F63616C686F7374AB131B114C4F4F4B494E475F55505F5345"
    "52564552AC820116048201123082010E3082010AA10402020088A28201000481FDA081FA3081F7A081F43081F1A003020112A281E90481E6"
    "CB114815197E5ADB236294113DA5EF1D3111293A8F1F557341BDB96CB1A4AAD2A3D088B85F2A925B2A39B8E175CF427F215ED284B510E0EF"
    "9748E440782548F07E01AB7AF1760DA6A85C6E746884CD8EC4DF2E6065BB6B875197A7A36D93ECF57A2C8F3A218EE59B543E0AD11018DFBD"
    "87DBE478DB3183438442CE47CE5F8D6760CD9763F30E74C46EB53762576F0AEB950D6C35392164FF2E42D858FEC994C62B89C0E83D5C4B86"
    "684462ED855AF43D7EA8567381C9906B5A8CE7DD2A5B50A4B4B4B44814443A5A5EF8CDCF482472FBEB39CA54225775F42ECC4088F3D4E58F"
    "1B6F71246D96";

constexpr Int64 SAMPLE_TIME = 771228197;
constexpr Int32 SAMPLE_MICROSECONDS = 123456;
constexpr UInt32 SAMPLE_FLAGS = 0xFEDCBA98;
constexpr std::string_view SAMPLE_CIPHER = "krbASN.1 test message";

String fromHex(std::string_view hex)
{
    String result;
    int high = -1;
    for (char c : hex)
    {
        int value;
        if (c >= '0' && c <= '9')
            value = c - '0';
        else if (c >= 'a' && c <= 'f')
            value = c - 'a' + 10;
        else if (c >= 'A' && c <= 'F')
            value = c - 'A' + 10;
        else
            continue;
        if (high < 0)
        {
            high = value;
        }
        else
        {
            result.push_back(static_cast<char>(high * 16 + value));
            high = -1;
        }
    }
    EXPECT_EQ(high, -1);
    return result;
}

String toHex(std::string_view bytes)
{
    static constexpr char digits[] = "0123456789ABCDEF";
    String result;
    for (char c : bytes)
    {
        auto byte = static_cast<UInt8>(c);
        result.push_back(digits[byte >> 4]);
        result.push_back(digits[byte & 0xF]);
    }
    return result;
}

template <typename F>
void expectKerberosError(F && f)
{
    try
    {
        f();
        ADD_FAILURE() << "expected an exception";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::KERBEROS_ERROR) << e.message();
    }
}

/// Every proper prefix and the message with a trailing byte must be refused.
template <typename Decode>
void expectTruncationsThrow(std::string_view hex, Decode && decode)
{
    const String encoded = fromHex(hex);
    decode(encoded);
    for (size_t size = 0; size < encoded.size(); ++size)
    {
        /// A copy of exactly this size, so that sanitizers catch reads past the end.
        String truncated(encoded.data(), size);
        expectKerberosError([&] { decode(truncated); });
    }
    expectKerberosError([&] { decode(encoded + '\0'); });
    expectKerberosError([&] { decode(encoded + encoded); });
}

/// Changing any byte must either throw `KERBEROS_ERROR` or decode, never anything else.
template <typename Decode>
void expectCorruptionsHandled(std::string_view hex, Decode && decode)
{
    const String encoded = fromHex(hex);
    for (size_t position = 0; position < encoded.size(); ++position)
    {
        for (UInt8 value : {UInt8(0x00), UInt8(0x01), UInt8(0x7F), UInt8(0x80), UInt8(0x84), UInt8(0xFF)})
        {
            String corrupted = encoded;
            corrupted[position] = static_cast<char>(value);
            try
            {
                decode(corrupted);
            }
            catch (const Exception & e)
            {
                EXPECT_EQ(e.code(), ErrorCodes::KERBEROS_ERROR) << e.message();
            }
        }
    }
}

PrincipalName samplePrincipal()
{
    return PrincipalName{.type = NameType::PRINCIPAL, .components = {"hftsai", "extra"}, .realm = "ATHENA.MIT.EDU"};
}

void expectSamplePrincipal(const PrincipalName & name)
{
    EXPECT_EQ(name.type, NameType::PRINCIPAL);
    EXPECT_EQ(name.toString(), "hftsai/extra@ATHENA.MIT.EDU");
}

EncryptedData sampleEncryptedData()
{
    return EncryptedData{.encryption_type = 0, .key_version = 5, .cipher = String(SAMPLE_CIPHER)};
}

void expectSampleEncryptedData(const EncryptedData & data)
{
    EXPECT_EQ(data.encryption_type, 0);
    EXPECT_EQ(data.key_version, 5U);
    EXPECT_EQ(data.cipher, SAMPLE_CIPHER);
}

void expectSampleKey(const EncryptionKey & key)
{
    EXPECT_EQ(key.type, 1);
    EXPECT_EQ(key.value, "12345678");
}

/// A test-only decoder of KDC requests, to compare our encoder with requests of MIT clients.
KDCRequest decodeKDCRequestForTest(std::string_view der, Int32 message_type, String & body_der)
{
    Reader top(der);
    Reader application = top.readApplication(message_type, "KDC-REQ");
    top.expectEnd("KDC-REQ");
    FieldReader fields(application.readSequence("KDC-REQ"), "KDC-REQ");
    EXPECT_EQ(fields.required(1, "pvno", &Reader::readInteger), 5);
    EXPECT_EQ(fields.required(2, "msg-type", &Reader::readInteger), message_type);
    KDCRequest request;
    if (auto padata = fields.optional(3, "padata", [](Reader & field)
        {
            PreauthenticationDataList list;
            Reader sequence = field.readSequence("padata");
            while (!sequence.empty())
            {
                FieldReader element(sequence.readSequence("PA-DATA"), "PA-DATA");
                PreauthenticationData data;
                data.type = element.required(1, "padata-type", &Reader::readInt32);
                data.value = element.required(2, "padata-value", &Reader::readOctetString);
                element.finish();
                list.push_back(data);
            }
            return list;
        }))
        request.preauthentication_data = *padata;

    auto read_name = [](Reader & field)
    {
        FieldReader name_fields(field.readSequence("PrincipalName"), "PrincipalName");
        PrincipalName name;
        name.type = name_fields.required(0, "name-type", &Reader::readInt32);
        name.components = name_fields.required(1, "name-string", [](Reader & strings)
        {
            Reader sequence = strings.readSequence("name-string");
            VectorWithMemoryTracking<String> components;
            while (!sequence.empty())
                components.push_back(sequence.readGeneralString("name-string"));
            return components;
        });
        name_fields.finish();
        return name;
    };

    body_der = fields.required(4, "req-body", [&](Reader & field)
    {
        auto element = field.readElement("req-body");
        Reader contents = field.enter(element, "req-body");
        FieldReader body_fields(contents, "KDC-REQ-BODY");
        KDCRequestBody & body = request.body;
        body.options = body_fields.required(0, "kdc-options", &Reader::readFlags);
        body.client = body_fields.optional(1, "cname", read_name);
        body.realm = body_fields.required(2, "realm", &Reader::readGeneralString);
        body.server = body_fields.optional(3, "sname", read_name);
        body.from = body_fields.optional(4, "from", &Reader::readGeneralizedTime);
        body.till = body_fields.required(5, "till", &Reader::readGeneralizedTime);
        body.renew_till = body_fields.optional(6, "rtime", &Reader::readGeneralizedTime);
        body.nonce = body_fields.required(7, "nonce", &Reader::readUInt32);
        body.encryption_types = body_fields.required(8, "etype", [](Reader & types_field)
        {
            Reader sequence = types_field.readSequence("etype");
            VectorWithMemoryTracking<Int32> types;
            while (!sequence.empty())
                types.push_back(sequence.readInt32("etype"));
            return types;
        });
        body_fields.finish();
        return String(element.encoding);
    });
    fields.finish();
    return request;
}

/// Builds a `Ticket` with one changed part, for negative tests.
struct TicketBuilder
{
    Int64 version = 5;
    std::optional<std::string_view> name_hex;
    std::optional<std::string_view> encrypted_data_hex;
    std::string_view extra_fields_hex;

    String build() const
    {
        Writer writer;
        writer.writeApplication(1, [&](Writer & application)
        {
            application.writeSequence([&](Writer & sequence)
            {
                sequence.writeContext(0, [&](Writer & field) { field.writeInteger(version); });
                sequence.writeContext(1, [&](Writer & field) { field.writeGeneralString("ATHENA.MIT.EDU"); });
                sequence.writeContext(2, [&](Writer & field)
                {
                    if (name_hex)
                        field.writeRaw(fromHex(*name_hex));
                    else
                        field.writeRaw(fromHex("3018A003020101A111300F1B066866747361691B056578747261"));
                });
                sequence.writeContext(3, [&](Writer & field)
                {
                    field.writeRaw(fromHex(encrypted_data_hex.value_or(MIT_ENC_DATA)));
                });
                sequence.writeRaw(fromHex(extra_fields_hex));
            });
        });
        return writer.release();
    }
};

}

TEST(KerberosMessages, Ticket)
{
    Ticket ticket = decodeTicket(fromHex(MIT_TICKET));
    expectSamplePrincipal(ticket.server);
    expectSampleEncryptedData(ticket.encrypted_part);

    Ticket sample{.server = samplePrincipal(), .encrypted_part = sampleEncryptedData()};
    EXPECT_EQ(toHex(encodeTicket(sample)), MIT_TICKET);
    EXPECT_EQ(TicketBuilder{}.build(), fromHex(MIT_TICKET));

    expectTruncationsThrow(MIT_TICKET, [](std::string_view der) { decodeTicket(der); });
    expectCorruptionsHandled(MIT_TICKET, [](std::string_view der) { decodeTicket(der); });

    /// Unknown trailing fields are skipped, unknown fields in the middle and wrong versions are refused.
    EXPECT_EQ(decodeTicket(TicketBuilder{.extra_fields_hex = "A4020500 BF6403020101"}.build()).server.realm, "ATHENA.MIT.EDU");
    expectKerberosError([] { decodeTicket(TicketBuilder{.extra_fields_hex = "A303020101"}.build()); });
    expectKerberosError([] { decodeTicket(TicketBuilder{.extra_fields_hex = "020101"}.build()); });
    expectKerberosError([] { decodeTicket(TicketBuilder{.version = 4}.build()); });
    expectKerberosError([] { decodeTicket(TicketBuilder{.version = 0x105}.build()); });
    /// A principal name without components, with a NUL byte, with a wrong string type.
    expectKerberosError([] { decodeTicket(TicketBuilder{.name_hex = "3009A003020101A1023000"}.build()); });
    expectKerberosError([] { decodeTicket(TicketBuilder{.name_hex = "300CA003020101A1053003" "1B0100"}.build()); });
    expectKerberosError([] { decodeTicket(TicketBuilder{.name_hex = "300CA003020101A1053003" "0C0161"}.build()); });
    EXPECT_EQ(decodeTicket(TicketBuilder{.name_hex = "300CA003020102A1053003" "1B0161"}.build()).server.toString(), "a@ATHENA.MIT.EDU");
    /// Wrong outer tag and garbage.
    expectKerberosError([] { decodeTicket(fromHex("625C" + String(MIT_TICKET.substr(4)))); });
    expectKerberosError([] { decodeTicket(fromHex("305A" + String(MIT_TICKET.substr(8)))); });
    expectKerberosError([] { decodeTicket(""); });
    expectKerberosError([] { encodeTicket(Ticket{}); });
}

TEST(KerberosMessages, EncryptedData)
{
    auto decode = [](std::string_view encrypted_data_hex)
    {
        return decodeTicket(TicketBuilder{.encrypted_data_hex = encrypted_data_hex}.build()).encrypted_part;
    };
    expectSampleEncryptedData(decode(MIT_ENC_DATA));
    EXPECT_EQ(decode(MIT_ENC_DATA_MSB_SET_KVNO).key_version, 0xFF000000U);
    EXPECT_EQ(decode(MIT_ENC_DATA_KVNO_MINUS_1).key_version, 0xFFFFFFFFU);
    /// The key version as an unsigned integer, as RFC 4120 says.
    EXPECT_EQ(decode("3027A003020100A107020500FF000000A21704156B726241534E2E312074657374206D657373616765").key_version, 0xFF000000U);
    EXPECT_FALSE(decode("301EA003020111A21704156B726241534E2E312074657374206D657373616765").key_version.has_value());
    expectKerberosError([&] { decode("3019A103020105A21704156B726241534E2E312074657374206D657373616765"); });
    expectKerberosError([&] { decode("3008A003020100A103020105"); });

    /// Key versions are written as `Int32` like MIT does, so MIT decodes them.
    Ticket ticket{.server = samplePrincipal(), .encrypted_part = sampleEncryptedData()};
    ticket.encrypted_part.key_version = 0xFF000000;
    EXPECT_EQ(encodeTicket(ticket), TicketBuilder{.encrypted_data_hex = MIT_ENC_DATA_MSB_SET_KVNO}.build());
    ticket.encrypted_part.key_version = 0xFFFFFFFF;
    EXPECT_EQ(encodeTicket(ticket), TicketBuilder{.encrypted_data_hex = MIT_ENC_DATA_KVNO_MINUS_1}.build());
}

TEST(KerberosMessages, EncTicketPart)
{
    for (auto hex : {MIT_ENC_TICKET_PART, MIT_ENC_TICKET_PART_OPTIONALS_NULL})
    {
        EncTicketPart part = decodeEncTicketPart(fromHex(hex));
        EXPECT_EQ(part.flags, SAMPLE_FLAGS);
        expectSampleKey(part.key);
        expectSamplePrincipal(part.client);
        EXPECT_EQ(part.auth_time, SAMPLE_TIME);
        EXPECT_EQ(part.end_time, SAMPLE_TIME);
        bool full = hex == MIT_ENC_TICKET_PART;
        EXPECT_EQ(part.start_time, full ? std::optional<Int64>(SAMPLE_TIME) : std::nullopt);
        EXPECT_EQ(part.renew_till, full ? std::optional<Int64>(SAMPLE_TIME) : std::nullopt);
        EXPECT_EQ(part.transited.type, 1);
        EXPECT_EQ(part.transited.contents, "EDU,MIT.,ATHENA.,WASHINGTON.EDU,CS.");
        ASSERT_EQ(part.addresses.size(), full ? 2U : 0U);
        for (const auto & address : part.addresses)
        {
            EXPECT_EQ(address.type, 2);
            EXPECT_EQ(address.address, fromHex("12D00023"));
        }
        ASSERT_EQ(part.authorization_data.size(), full ? 2U : 0U);
        for (const auto & entry : part.authorization_data)
        {
            EXPECT_EQ(entry.type, AuthorizationDataType::IF_RELEVANT);
            EXPECT_EQ(entry.data, "foobar");
        }
        checkAuthorizationDataIsIgnorable(part.authorization_data, "ticket");
        expectTruncationsThrow(hex, [](std::string_view der) { decodeEncTicketPart(der); });
    }
    expectCorruptionsHandled(MIT_ENC_TICKET_PART, [](std::string_view der) { decodeEncTicketPart(der); });
}

TEST(KerberosMessages, AuthorizationDataCheck)
{
    checkAuthorizationDataIsIgnorable({}, "ticket");
    checkAuthorizationDataIsIgnorable({{AuthorizationDataType::IF_RELEVANT, "anything"}}, "ticket");

    /// Every other top-level type is critical, also the known containers we do not interpret.
    for (Int32 type : {AuthorizationDataType::KDC_ISSUED, AuthorizationDataType::AND_OR, AuthorizationDataType::MANDATORY_FOR_KDC,
             128, 0, -1})
    {
        AuthorizationData data{{AuthorizationDataType::IF_RELEVANT, "x"}, {type, "y"}};
        expectKerberosError([&] { checkAuthorizationDataIsIgnorable(data, "ticket"); });
    }

    /// The type of the second element of the sample changed to `AD-AND-OR` is decoded, then refused by the check.
    String der = fromHex(MIT_ENC_TICKET_PART);
    size_t position = der.rfind(fromHex("A003020101A1080406666F6F626172"));
    ASSERT_NE(position, String::npos);
    der[position + 4] = '\x05';
    EncTicketPart part = decodeEncTicketPart(der);
    ASSERT_EQ(part.authorization_data.size(), 2U);
    EXPECT_EQ(part.authorization_data[1].type, AuthorizationDataType::AND_OR);
    expectKerberosError([&] { checkAuthorizationDataIsIgnorable(part.authorization_data, "ticket"); });
}

TEST(KerberosMessages, DecodedListsAreBounded)
{
    /// A `HostAddresses` of `count` empty addresses inside an `EncKDCRepPart` with the other fields of the sample.
    auto build = [](size_t count)
    {
        EncKDCReplyPart sample = decodeEncKDCReplyPart(fromHex(MIT_ENC_KDC_REP_PART_OPTIONALS_NULL));
        Writer writer;
        writer.writeApplication(MessageType::ENC_AS_REP_PART, [&](Writer & application)
        {
            application.writeSequence([&](Writer & sequence)
            {
                sequence.writeContext(0, [&](Writer & field)
                {
                    field.writeSequence([&](Writer & key)
                    {
                        key.writeContext(0, [&](Writer & value) { value.writeInteger(sample.key.type); });
                        key.writeContext(1, [&](Writer & value) { value.writeOctetString(sample.key.value); });
                    });
                });
                sequence.writeContext(1, [&](Writer & field) { field.writeSequence([](Writer &) {}); });
                sequence.writeContext(2, [&](Writer & field) { field.writeInteger(42); });
                sequence.writeContext(4, [&](Writer & field) { field.writeFlags(0); });
                sequence.writeContext(5, [&](Writer & field) { field.writeGeneralizedTime(SAMPLE_TIME); });
                sequence.writeContext(7, [&](Writer & field) { field.writeGeneralizedTime(SAMPLE_TIME); });
                sequence.writeContext(9, [&](Writer & field) { field.writeGeneralString("R"); });
                sequence.writeContext(10, [&](Writer & field)
                {
                    field.writeSequence([&](Writer & name)
                    {
                        name.writeContext(0, [&](Writer & value) { value.writeInteger(1); });
                        name.writeContext(1, [&](Writer & value) { value.writeSequence([](Writer & list) { list.writeGeneralString("a"); }); });
                    });
                });
                sequence.writeContext(11, [&](Writer & field)
                {
                    field.writeSequence([&](Writer & list)
                    {
                        for (size_t i = 0; i < count; ++i)
                        {
                            list.writeSequence([&](Writer & address)
                            {
                                address.writeContext(0, [&](Writer & value) { value.writeInteger(2); });
                                address.writeContext(1, [&](Writer & value) { value.writeOctetString(""); });
                            });
                        }
                    });
                });
            });
        });
        return writer.release();
    };

    EXPECT_EQ(decodeEncKDCReplyPart(build(MAX_DECODED_LIST_SIZE)).addresses.size(), MAX_DECODED_LIST_SIZE);
    expectKerberosError([&] { decodeEncKDCReplyPart(build(MAX_DECODED_LIST_SIZE + 1)); });

    /// Principal names with too many components.
    auto principal = [](size_t count)
    {
        Ticket ticket = decodeTicket(fromHex(MIT_TICKET));
        ticket.server.components.assign(count, "x");
        return encodeTicket(ticket);
    };
    EXPECT_EQ(decodeTicket(principal(MAX_DECODED_LIST_SIZE)).server.components.size(), MAX_DECODED_LIST_SIZE);
    expectKerberosError([&] { decodeTicket(principal(MAX_DECODED_LIST_SIZE + 1)); });
}

TEST(KerberosMessages, EncKDCReplyPart)
{
    for (auto hex : {MIT_ENC_KDC_REP_PART, MIT_ENC_KDC_REP_PART_OPTIONALS_NULL})
    {
        EncKDCReplyPart part = decodeEncKDCReplyPart(fromHex(hex));
        expectSampleKey(part.key);
        EXPECT_EQ(part.nonce, 42U);
        EXPECT_EQ(part.auth_time, SAMPLE_TIME);
        EXPECT_EQ(part.end_time, SAMPLE_TIME);
        expectSamplePrincipal(part.server);
        bool full = hex == MIT_ENC_KDC_REP_PART;
        EXPECT_EQ(part.flags, full ? SAMPLE_FLAGS : 0xFE5CBA98);
        EXPECT_EQ(part.start_time, full ? std::optional<Int64>(SAMPLE_TIME) : std::nullopt);
        EXPECT_EQ(part.renew_till, full ? std::optional<Int64>(SAMPLE_TIME) : std::nullopt);
        ASSERT_EQ(part.addresses.size(), full ? 2U : 0U);
        for (const auto & address : part.addresses)
        {
            EXPECT_EQ(address.type, 2);
            EXPECT_EQ(address.address, fromHex("12D00023"));
        }
        expectTruncationsThrow(hex, [](std::string_view der) { decodeEncKDCReplyPart(der); });
    }
    expectCorruptionsHandled(MIT_ENC_KDC_REP_PART, [](std::string_view der) { decodeEncKDCReplyPart(der); });

    /// `EncASRepPart` has tag 25, `EncTGSRepPart` 26; both are accepted. Others are not.
    String as_part = fromHex(MIT_ENC_KDC_REP_PART);
    as_part[0] = '\x79';
    EXPECT_EQ(decodeEncKDCReplyPart(as_part).nonce, 42U);
    for (char tag : {'\x7B', '\x5A', '\x3A', '\xBA'})
    {
        String other = as_part;
        other[0] = tag;
        expectKerberosError([&] { decodeEncKDCReplyPart(other); });
    }
}

TEST(KerberosMessages, KDCReply)
{
    for (auto [hex, type] : {std::pair{MIT_AS_REP, MessageType::AS_REP}, std::pair{MIT_AS_REP_OPTIONALS_NULL, MessageType::AS_REP},
             std::pair{MIT_TGS_REP, MessageType::TGS_REP}, std::pair{MIT_TGS_REP_OPTIONALS_NULL, MessageType::TGS_REP}})
    {
        String der = fromHex(hex);
        EXPECT_EQ(peekMessageType(der), type);
        KDCReply reply = decodeKDCReply(der, type);
        bool with_padata = hex == MIT_AS_REP || hex == MIT_TGS_REP;
        ASSERT_EQ(reply.preauthentication_data.size(), with_padata ? 2 : 0);
        for (const auto & data : reply.preauthentication_data)
        {
            EXPECT_EQ(data.type, 13);
            EXPECT_EQ(data.value, "pa-data");
        }
        expectSamplePrincipal(reply.client);
        expectSamplePrincipal(reply.ticket.server);
        expectSampleEncryptedData(reply.ticket.encrypted_part);
        EXPECT_EQ(toHex(reply.ticket_der), MIT_TICKET);
        expectSampleEncryptedData(reply.encrypted_part);

        Int32 other_type = type == MessageType::AS_REP ? MessageType::TGS_REP : MessageType::AS_REP;
        expectKerberosError([&] { decodeKDCReply(der, other_type); });
        expectTruncationsThrow(hex, [type](std::string_view bytes) { decodeKDCReply(bytes, type); });
    }
    expectCorruptionsHandled(MIT_AS_REP, [](std::string_view der) { decodeKDCReply(der, MessageType::AS_REP); });

    /// The `msg-type` field must agree with the tag.
    String wrong_type = fromHex(MIT_AS_REP);
    size_t position = wrong_type.find(fromHex("A10302010B"));
    ASSERT_NE(position, String::npos);
    wrong_type[position + 4] = '\x0D';
    expectKerberosError([&] { decodeKDCReply(wrong_type, MessageType::AS_REP); });
}

TEST(KerberosMessages, APRequest)
{
    APRequest request = decodeAPRequest(fromHex(MIT_AP_REQ));
    EXPECT_EQ(request.options, SAMPLE_FLAGS);
    expectSamplePrincipal(request.ticket.server);
    EXPECT_EQ(toHex(request.ticket_der), MIT_TICKET);
    expectSampleEncryptedData(request.authenticator);
    EXPECT_EQ(peekMessageType(fromHex(MIT_AP_REQ)), MessageType::AP_REQ);

    EXPECT_EQ(toHex(encodeAPRequest(SAMPLE_FLAGS, fromHex(MIT_TICKET), sampleEncryptedData())), MIT_AP_REQ);
    expectKerberosError([] { encodeAPRequest(0, fromHex(MIT_TICKET) + '\0', sampleEncryptedData()); });
    expectKerberosError([] { encodeAPRequest(0, "", sampleEncryptedData()); });

    expectTruncationsThrow(MIT_AP_REQ, [](std::string_view der) { decodeAPRequest(der); });
    expectCorruptionsHandled(MIT_AP_REQ, [](std::string_view der) { decodeAPRequest(der); });
}

TEST(KerberosMessages, Authenticator)
{
    Authenticator authenticator = decodeAuthenticator(fromHex(MIT_AUTHENTICATOR));
    expectSamplePrincipal(authenticator.client);
    ASSERT_TRUE(authenticator.checksum.has_value());
    EXPECT_EQ(authenticator.checksum->type, 1);
    EXPECT_EQ(authenticator.checksum->value, "1234");
    EXPECT_EQ(authenticator.microseconds, SAMPLE_MICROSECONDS);
    EXPECT_EQ(authenticator.time, SAMPLE_TIME);
    ASSERT_TRUE(authenticator.subkey.has_value());
    expectSampleKey(*authenticator.subkey);
    EXPECT_EQ(authenticator.sequence_number, 17U);

    ASSERT_EQ(authenticator.authorization_data.size(), 2U);
    EXPECT_EQ(authenticator.authorization_data[1].type, AuthorizationDataType::IF_RELEVANT);
    EXPECT_EQ(authenticator.authorization_data[1].data, "foobar");

    /// Authorization data is written when present, so the full sample encodes back to itself.
    EXPECT_EQ(toHex(encodeAuthenticator(authenticator)), MIT_AUTHENTICATOR);
    Authenticator without_authorization_data = authenticator;
    without_authorization_data.authorization_data.clear();
    String full = fromHex(MIT_AUTHENTICATOR);
    String encoded = encodeAuthenticator(without_authorization_data);
    ASSERT_EQ(encoded.substr(0, 4), fromHex("627A3078"));
    EXPECT_EQ(encoded.substr(4), full.substr(6, full.size() - 6 - 38));
    Authenticator decoded = decodeAuthenticator(encoded);
    EXPECT_EQ(decoded.client, authenticator.client);
    EXPECT_EQ(decoded.checksum->value, "1234");
    EXPECT_EQ(decoded.sequence_number, 17U);
    EXPECT_TRUE(decoded.authorization_data.empty());

    Authenticator minimal = decodeAuthenticator(fromHex(MIT_AUTHENTICATOR_OPTIONALS_EMPTY));
    EXPECT_FALSE(minimal.checksum || minimal.subkey || minimal.sequence_number);
    EXPECT_EQ(toHex(encodeAuthenticator(Authenticator{
        .client = samplePrincipal(), .microseconds = SAMPLE_MICROSECONDS, .time = SAMPLE_TIME})), MIT_AUTHENTICATOR_OPTIONALS_EMPTY);

    /// Microseconds out of range are refused in both directions.
    expectKerberosError([] { encodeAuthenticator(Authenticator{.client = samplePrincipal(), .microseconds = 1000000}); });
    expectKerberosError([] { encodeAuthenticator(Authenticator{.client = samplePrincipal(), .microseconds = -1}); });
    String bad_microseconds = fromHex(MIT_AUTHENTICATOR_OPTIONALS_EMPTY);
    size_t position = bad_microseconds.find(fromHex("A405020301E240"));
    ASSERT_NE(position, String::npos);
    bad_microseconds.replace(position, 7, fromHex("A4050203 0F4240"));
    expectKerberosError([&] { decodeAuthenticator(bad_microseconds); });

    /// Sequence numbers above 2^31 are written unsigned; negative ones are accepted.
    Authenticator large{.client = samplePrincipal(), .microseconds = 0, .time = 0, .sequence_number = 0xFFFFFFFF};
    String large_encoded = encodeAuthenticator(large);
    EXPECT_NE(large_encoded.find(fromHex("A707020500FFFFFFFF")), String::npos);
    EXPECT_EQ(decodeAuthenticator(large_encoded).sequence_number, 0xFFFFFFFFU);

    expectTruncationsThrow(MIT_AUTHENTICATOR, [](std::string_view der) { decodeAuthenticator(der); });
    expectCorruptionsHandled(MIT_AUTHENTICATOR, [](std::string_view der) { decodeAuthenticator(der); });
}

TEST(KerberosMessages, APReply)
{
    expectSampleEncryptedData(decodeAPReply(fromHex(MIT_AP_REP)));
    EXPECT_EQ(toHex(encodeAPReply(sampleEncryptedData())), MIT_AP_REP);
    expectTruncationsThrow(MIT_AP_REP, [](std::string_view der) { decodeAPReply(der); });

    EncAPReplyPart part = decodeEncAPReplyPart(fromHex(MIT_ENC_AP_REP_PART));
    EXPECT_EQ(part.time, SAMPLE_TIME);
    EXPECT_EQ(part.microseconds, SAMPLE_MICROSECONDS);
    ASSERT_TRUE(part.subkey.has_value());
    expectSampleKey(*part.subkey);
    EXPECT_EQ(part.sequence_number, 17U);
    EXPECT_EQ(toHex(encodeEncAPReplyPart(part)), MIT_ENC_AP_REP_PART);

    EncAPReplyPart minimal = decodeEncAPReplyPart(fromHex(MIT_ENC_AP_REP_PART_OPTIONALS_NULL));
    EXPECT_FALSE(minimal.subkey || minimal.sequence_number);
    EXPECT_EQ(toHex(encodeEncAPReplyPart(minimal)), MIT_ENC_AP_REP_PART_OPTIONALS_NULL);

    expectTruncationsThrow(MIT_ENC_AP_REP_PART, [](std::string_view der) { decodeEncAPReplyPart(der); });
    expectCorruptionsHandled(MIT_ENC_AP_REP_PART, [](std::string_view der) { decodeEncAPReplyPart(der); });
}

TEST(KerberosMessages, KDCRequest)
{
    KDCRequestBody body{
        .options = 0xFEDCBA90,
        .realm = "ATHENA.MIT.EDU",
        .server = samplePrincipal(),
        .till = SAMPLE_TIME,
        .nonce = 42,
        .encryption_types = {0, 1},
    };
    EXPECT_EQ(toHex(encodeKDCRequestBody(body)), MIT_KDC_REQ_BODY_ONLY_SERVER);
    EXPECT_EQ(toHex(encodeASRequest(KDCRequest{.body = body})), MIT_AS_REQ_ONLY_SERVER);
    EXPECT_EQ(toHex(encodeTGSRequest(KDCRequest{.body = body})), MIT_TGS_REQ_ONLY_SERVER);

    /// All optional fields, and the body inside the request is exactly the separately encoded body.
    body.client = samplePrincipal();
    body.from = SAMPLE_TIME;
    body.renew_till = SAMPLE_TIME + 1;
    KDCRequest request{.preauthentication_data = {{.type = 2, .value = "abc"}, {.type = 149, .value = ""}}, .body = body};
    String encoded = encodeTGSRequest(request);
    String body_der;
    KDCRequest decoded = decodeKDCRequestForTest(encoded, MessageType::TGS_REQ, body_der);
    EXPECT_EQ(body_der, encodeKDCRequestBody(body));
    ASSERT_EQ(decoded.preauthentication_data.size(), 2);
    EXPECT_EQ(decoded.preauthentication_data[1].type, 149);
    /// The realm of the client is not encoded, only `realm`.
    EXPECT_EQ(decoded.body.client->components, body.client->components);
    EXPECT_EQ(decoded.body.from, SAMPLE_TIME);
    EXPECT_EQ(decoded.body.renew_till, SAMPLE_TIME + 1);

    /// Nonces must fit into `Int32`, MIT KDCs refuse others.
    body.nonce = 0x80000000;
    EXPECT_ANY_THROW(encodeKDCRequestBody(body));
    body.nonce = 0x7FFFFFFF;
    EXPECT_NO_THROW(encodeKDCRequestBody(body));
    body.realm = String("A\0B", 3);
    expectKerberosError([&] { encodeKDCRequestBody(body); });
}

TEST(KerberosMessages, KRBError)
{
    String der = fromHex(MIT_ERROR);
    EXPECT_EQ(peekMessageType(der), MessageType::KRB_ERROR);
    KRBError error = decodeKRBError(der);
    EXPECT_EQ(error.client_time, SAMPLE_TIME);
    EXPECT_EQ(error.client_microseconds, SAMPLE_MICROSECONDS);
    EXPECT_EQ(error.server_time, SAMPLE_TIME);
    EXPECT_EQ(error.server_microseconds, SAMPLE_MICROSECONDS);
    EXPECT_EQ(error.error_code, ErrorCode::KRB_ERR_GENERIC);
    ASSERT_TRUE(error.client.has_value());
    expectSamplePrincipal(*error.client);
    expectSamplePrincipal(error.server);
    EXPECT_EQ(error.text, "krb5data");
    EXPECT_EQ(error.data, "krb5data");

    KRBError minimal = decodeKRBError(fromHex(MIT_ERROR_OPTIONALS_NULL));
    EXPECT_FALSE(minimal.client_time || minimal.client || minimal.text || minimal.data);
    EXPECT_EQ(minimal.client_microseconds, SAMPLE_MICROSECONDS);
    expectSamplePrincipal(minimal.server);

    expectTruncationsThrow(MIT_ERROR, [](std::string_view bytes) { decodeKRBError(bytes); });
    expectTruncationsThrow(MIT_ERROR_OPTIONALS_NULL, [](std::string_view bytes) { decodeKRBError(bytes); });
    expectCorruptionsHandled(MIT_ERROR, [](std::string_view bytes) { decodeKRBError(bytes); });
    expectKerberosError([] { decodeKRBError(fromHex(MIT_AP_REP)); });
    expectKerberosError([] { peekMessageType(fromHex(MIT_PADATA_SEQUENCE)); });
    expectKerberosError([] { peekMessageType(""); });

    EXPECT_EQ(errorCodeText(ErrorCode::KDC_ERR_C_PRINCIPAL_UNKNOWN), "Client not found in Kerberos database");
    EXPECT_EQ(errorCodeText(ErrorCode::KDC_ERR_PREAUTH_REQUIRED), "Additional pre-authentication required");
    EXPECT_EQ(errorCodeText(ErrorCode::KDC_ERR_PREAUTH_FAILED), "Preauthentication failed");
    EXPECT_EQ(errorCodeText(ErrorCode::KRB_AP_ERR_SKEW), "Clock skew too great");
    EXPECT_EQ(errorCodeText(ErrorCode::KDC_ERR_WRONG_REALM), "Realm not local to KDC");
    EXPECT_EQ(errorCodeText(ErrorCode::KDC_ERR_KEY_EXPIRED), "Password has expired");
    EXPECT_EQ(errorCodeText(30), "KRB5 error code 30");
    EXPECT_EQ(errorCodeText(-1), "KRB5 error code -1");
}

TEST(KerberosMessages, Preauthentication)
{
    PreauthenticationDataList list = decodeMethodData(fromHex(MIT_PADATA_SEQUENCE));
    ASSERT_EQ(list.size(), 2);
    EXPECT_EQ(list[0].type, 13);
    EXPECT_EQ(list[1].value, "pa-data");
    EXPECT_TRUE(decodeMethodData(fromHex(MIT_PADATA_SEQUENCE_EMPTY)).empty());
    expectTruncationsThrow(MIT_PADATA_SEQUENCE, [](std::string_view der) { decodeMethodData(der); });
    /// The first tag of `PA-DATA` is 1.
    expectKerberosError([] { decodeMethodData(fromHex("30123010A00302010DA209040770612D64617461")); });

    auto entries = decodeETypeInfo2(fromHex(MIT_ETYPE_INFO2));
    ASSERT_EQ(entries.size(), 3);
    for (Int32 i = 0; i < 3; ++i)
    {
        EXPECT_EQ(entries[i].encryption_type, i);
        EXPECT_EQ(entries[i].s2k_parameters, fmt::format("s2k: {}", i));
        EXPECT_EQ(entries[i].salt, i == 1 ? std::nullopt : std::optional<String>(fmt::format("Morton's #{}", i)));
    }
    EXPECT_EQ(decodeETypeInfo2(fromHex(MIT_ETYPE_INFO2_ONLY_1)).size(), 1);
    expectKerberosError([] { decodeETypeInfo2(fromHex("3000")); });
    expectTruncationsThrow(MIT_ETYPE_INFO2, [](std::string_view der) { decodeETypeInfo2(der); });
    expectCorruptionsHandled(MIT_ETYPE_INFO2, [](std::string_view der) { decodeETypeInfo2(der); });

    EXPECT_EQ(toHex(encodePAEncTimestamp(SAMPLE_TIME, SAMPLE_MICROSECONDS)), MIT_PA_ENC_TS);
    EXPECT_EQ(toHex(encodePAEncTimestamp(SAMPLE_TIME, std::nullopt)), MIT_PA_ENC_TS_NO_USEC);
    expectKerberosError([] { encodePAEncTimestamp(SAMPLE_TIME, 1000000); });
}

TEST(KerberosMessages, RealASExchange)
{
    /// Our encoder produces exactly what MIT `kinit` sent.
    String body_der;
    KDCRequest request = decodeKDCRequestForTest(fromHex(KDC_AS_REQ), MessageType::AS_REQ, body_der);
    EXPECT_EQ(request.body.client->toStringWithoutRealm(), "alice");
    EXPECT_EQ(request.body.realm, "TEST.CLICKHOUSE.LOCAL");
    EXPECT_EQ(request.body.options, KDCOption::FORWARDABLE | KDCOption::RENEWABLE);
    EXPECT_EQ(request.body.encryption_types, (VectorWithMemoryTracking<Int32>{18, 17, 20, 19, 23, 26}));
    EXPECT_EQ(toHex(encodeASRequest(request)), KDC_AS_REQ);
    EXPECT_EQ(encodeKDCRequestBody(request.body), body_der);

    String reply_der = fromHex(KDC_AS_REP);
    EXPECT_EQ(peekMessageType(reply_der), MessageType::AS_REP);
    KDCReply reply = decodeKDCReply(reply_der, MessageType::AS_REP);
    EXPECT_EQ(reply.client.toString(), "alice@TEST.CLICKHOUSE.LOCAL");
    EXPECT_EQ(reply.ticket.server.toString(), "krbtgt/TEST.CLICKHOUSE.LOCAL@TEST.CLICKHOUSE.LOCAL");
    EXPECT_EQ(reply.ticket.server.type, NameType::SRV_INST);
    EXPECT_EQ(reply.ticket.encrypted_part.encryption_type, 18);
    EXPECT_EQ(reply.ticket.encrypted_part.key_version, 1U);
    EXPECT_EQ(reply.encrypted_part.encryption_type, 18);
    EXPECT_FALSE(reply.encrypted_part.key_version.has_value());
    EXPECT_NE(reply_der.find(reply.ticket_der), String::npos);
    EXPECT_EQ(decodeTicket(reply.ticket_der).server, reply.ticket.server);
    EXPECT_EQ(encodeTicket(reply.ticket), reply.ticket_der);

    ASSERT_EQ(reply.preauthentication_data.size(), 1);
    EXPECT_EQ(reply.preauthentication_data[0].type, PreauthenticationType::ETYPE_INFO2);
    auto entries = decodeETypeInfo2(reply.preauthentication_data[0].value);
    ASSERT_EQ(entries.size(), 1);
    EXPECT_EQ(entries[0].encryption_type, 18);
    EXPECT_EQ(entries[0].salt, "TEST.CLICKHOUSE.LOCALalice");
    EXPECT_FALSE(entries[0].s2k_parameters.has_value());

    expectTruncationsThrow(KDC_AS_REP, [](std::string_view der) { decodeKDCReply(der, MessageType::AS_REP); });
}

TEST(KerberosMessages, RealTGSExchange)
{
    String body_der;
    KDCRequest request = decodeKDCRequestForTest(fromHex(KDC_TGS_REQ), MessageType::TGS_REQ, body_der);
    EXPECT_EQ(toHex(encodeTGSRequest(request)), KDC_TGS_REQ);
    EXPECT_EQ(request.body.server->toStringWithoutRealm(), "HTTP/localhost");
    EXPECT_EQ(request.body.options, KDCOption::FORWARDABLE | KDCOption::RENEWABLE | KDCOption::CANONICALIZE);

    /// The AP-REQ in `PA-TGS-REQ` carries the TGT of the AS reply verbatim.
    ASSERT_GE(request.preauthentication_data.size(), 1);
    EXPECT_EQ(request.preauthentication_data[0].type, PreauthenticationType::TGS_REQ);
    APRequest ap_request = decodeAPRequest(request.preauthentication_data[0].value);
    EXPECT_EQ(ap_request.options, 0U);
    KDCReply as_reply = decodeKDCReply(fromHex(KDC_AS_REP), MessageType::AS_REP);
    EXPECT_EQ(ap_request.ticket_der, as_reply.ticket_der);
    EXPECT_EQ(ap_request.authenticator.encryption_type, 18);
    EXPECT_EQ(encodeAPRequest(ap_request.options, ap_request.ticket_der, ap_request.authenticator),
        request.preauthentication_data[0].value);

    KDCReply reply = decodeKDCReply(fromHex(KDC_TGS_REP), MessageType::TGS_REP);
    EXPECT_EQ(reply.client.toString(), "alice@TEST.CLICKHOUSE.LOCAL");
    EXPECT_EQ(reply.ticket.server.toString(), "HTTP/localhost@TEST.CLICKHOUSE.LOCAL");
    EXPECT_EQ(reply.encrypted_part.encryption_type, 18);
    ASSERT_EQ(reply.preauthentication_data.size(), 1);
    EXPECT_EQ(reply.preauthentication_data[0].type, 136);
    expectKerberosError([] { decodeKDCReply(fromHex(KDC_TGS_REP), MessageType::AS_REP); });

    expectTruncationsThrow(KDC_TGS_REP, [](std::string_view der) { decodeKDCReply(der, MessageType::TGS_REP); });
    expectCorruptionsHandled(KDC_TGS_REP, [](std::string_view der) { decodeKDCReply(der, MessageType::TGS_REP); });
}

TEST(KerberosMessages, RealErrors)
{
    KRBError client_unknown = decodeKRBError(fromHex(KDC_ERROR_CLIENT_UNKNOWN));
    EXPECT_EQ(client_unknown.error_code, ErrorCode::KDC_ERR_C_PRINCIPAL_UNKNOWN);
    EXPECT_EQ(client_unknown.text, "CLIENT_NOT_FOUND");
    ASSERT_TRUE(client_unknown.client.has_value());
    EXPECT_EQ(client_unknown.client->toString(), "nosuchuser@TEST.CLICKHOUSE.LOCAL");
    EXPECT_EQ(client_unknown.server.toString(), "krbtgt/TEST.CLICKHOUSE.LOCAL@TEST.CLICKHOUSE.LOCAL");
    EXPECT_FALSE(client_unknown.data.has_value());
    EXPECT_FALSE(client_unknown.client_time.has_value());

    KRBError server_unknown = decodeKRBError(fromHex(KDC_ERROR_SERVER_UNKNOWN));
    EXPECT_EQ(server_unknown.error_code, ErrorCode::KDC_ERR_S_PRINCIPAL_UNKNOWN);
    EXPECT_EQ(server_unknown.server.toString(), "nosuch/localhost@TEST.CLICKHOUSE.LOCAL");
    ASSERT_TRUE(server_unknown.data.has_value());
    PreauthenticationDataList data = decodeMethodData(*server_unknown.data);
    ASSERT_EQ(data.size(), 1);
    EXPECT_EQ(data[0].type, 136);

    expectTruncationsThrow(KDC_ERROR_SERVER_UNKNOWN, [](std::string_view der) { decodeKRBError(der); });
}
