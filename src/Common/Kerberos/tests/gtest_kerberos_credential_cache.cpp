#include <base/clickhouseGetEnv.h>
#include <Common/Kerberos/Config.h>
#include <Common/Kerberos/CredentialCache.h>
#include <Common/Kerberos/FileLock.h>

#include <Common/Exception.h>
#include <Common/Stopwatch.h>
#include <base/scope_guard.h>

#include <gtest/gtest.h>
#include <Common/tests/gtest_unset_environment_variable.h>

#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <fstream>
#include <future>
#include <latch>
#include <limits>
#include <memory>
#include <thread>
#include <tuple>
#include <vector>

#include <csignal>
#include <cerrno>
#include <fcntl.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <unistd.h>

#if defined(OS_LINUX)
#include <sys/xattr.h>
#endif

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int KERBEROS_ERROR;
}

using namespace DB;
using namespace DB::Kerberos;

namespace
{

/// Files of MIT `kinit` (the version 4 one has a configuration entry `fast_avail`, which is not a credential).
constexpr std::string_view MIT_CACHE_V4_HEX =
    "0504000c000100080000000000000000000000010000000100000015544553542e434c49434b484f5553452e4c4f43414c00"
    "000005616c696365000000010000000100000015544553542e434c49434b484f5553452e4c4f43414c00000005616c696365"
    "000000020000000200000015544553542e434c49434b484f5553452e4c4f43414c000000066b726274677400000015544553"
    "542e434c49434b484f5553452e4c4f43414c0012000000201f5f650bd9d630405c8c786bb9e87a13d3d2882029b015840966"
    "683a94d579756b2b0f9c6b2b0f9c6b2b9c3c6b344a1c0040c10000000000000000000000000174618201703082016ca00302"
    "0105a1171b15544553542e434c49434b484f5553452e4c4f43414ca22a3028a003020102a121301f1b066b72627467741b15"
    "544553542e434c49434b484f5553452e4c4f43414ca382011e3082011aa003020112a103020101a282010c04820108b0f224"
    "7beba8132eb5c9cd398a06c4551712f7e93f95b3362165ce8000bd5ed41384525dc1d05c851a6f49b444ead8c715c58a4302"
    "a3e07bae05885c28a681a9b051d60ff0c1353abf263c28676ea65b61f8924f76d2f1285b9558e25732d57bbf1b5294d8c009"
    "c13d9a8270b7eff53f4f93d04ff779e75d73d9c1521abea0bc8845c78589c9446205e0e6428e549ef44a2a87bad884b09ac4"
    "c98db205adcfe599eed9b8ef347ead96b106621c0ff0a16fe5de429eb75400431476be43cd897ac8aec77282fb90a4c8710b"
    "e1866f10a32bce272409014cb708e898a0f60d5255c9fe189035a85a127ee37ca441dc2bcfdb9811133959a5604a3ada0d2b"
    "c8a719764d1a9b94ca5e3500000000000000010000000100000015544553542e434c49434b484f5553452e4c4f43414c0000"
    "0005616c69636500000000000000030000000c582d4341434845434f4e463a000000156b7262355f6363616368655f636f6e"
    "665f646174610000000a666173745f617661696c000000326b72627467742f544553542e434c49434b484f5553452e4c4f43"
    "414c40544553542e434c49434b484f5553452e4c4f43414c0000000000000000000000000000000000000000000000000000"
    "0000000000000000000000000379657300000000000000010000000100000015544553542e434c49434b484f5553452e4c4f"
    "43414c00000005616c696365000000010000000200000015544553542e434c49434b484f5553452e4c4f43414c0000000448"
    "545450000000096c6f63616c686f7374001200000020b5d6be5ffc6c7750d2e9923c0e45f477739e857cac440460210684d8"
    "e997b9356b2b0f9c6b2b0f9c6b2b9c3c6b344a1c0040890000000000000000000000000166618201623082015ea003020105"
    "a1171b15544553542e434c49434b484f5553452e4c4f43414ca21c301aa003020101a11330111b04485454501b096c6f6361"
    "6c686f7374a382011e3082011aa003020112a103020101a282010c04820108082e10a14c1dd3728d503a3fd31e016cf3b187"
    "893f3d87dc9bf72bbdeb6f667ebc5a5f78ab1ea290f7cf63ed977181d50bb3e4c4260b49c21ecf63808d2c1e5ac30f16e03c"
    "741e64d8d03e8c5a19fab80903deb63bb13d1d3fc0e364dfb4ecb74c60546310f1f6bb6b53142dd25b73da2dc2e610fd6f1a"
    "35223480177b67bc75999066a89254fa395008c1214e66edf03e84fb20160f097ac031c67f9ba07b66f4c86609f5e571f340"
    "ccdcd30c6978abedfd6228e624143753d245716e84cc9665090f4c425c43f46fe4828f91c15915dc51d160d35311c5496ae7"
    "e078485265d24a25ba3a31b5873dea3ba247c4d3a46d08dc3d0ab67b16e999d54cb355e0aa1f600b8792e28d5a0000000000"
    "0000010000000100000015544553542e434c49434b484f5553452e4c4f43414c00000005616c696365000000010000000200"
    "000015544553542e434c49434b484f5553452e4c4f43414c000000056b61666b61000000096c6f63616c686f737400120000"
    "0020dc0ca7f27250031998ad0e121e40a42238f5c618aa2adf77256a4a7e151462006b2b0f9c6b2b0f9c6b2b9c3c6b344a1c"
    "0040890000000000000000000000000167618201633082015fa003020105a1171b15544553542e434c49434b484f5553452e"
    "4c4f43414ca21d301ba003020101a11430121b056b61666b611b096c6f63616c686f7374a382011e3082011aa003020112a1"
    "03020101a282010c048201082bacc268874d0dd5e7d5450107c62d3fcd3f70dd806bed9ec77f40c284cd81963ab525964b52"
    "dd35b1facf25df4f458bdf0b819a1439335435e8e9e0e64cd47b97cc5da382a46f2543fa8dafee79d03d933b70be52aae82f"
    "4f4c043d3c018c054559140a08e67addf4e967c0eda93742a1aa23a5b11c05f151553e7aa48333f59c624e4f56ea44ad737e"
    "e84b1c598bf88cca0275e4f6197a624cd8fa6af28e1a0abe43fb1532fe0332760d14dab9e15e8508ffac761c27401e722127"
    "97ef7549b25ac5a39097df120f2b9c94c0601c3b7ab67543f4c3fcb31c4b069be0ab0bb5a36ce21fe7f8417359a0ac4d161e"
    "c965698b2b8345bc3ab372f4cccd228ba2f16306525c4a1e930400000000000000010000000100000015544553542e434c49"
    "434b484f5553452e4c4f43414c00000005616c696365000000020000000200000015544553542e434c49434b484f5553452e"
    "4c4f43414c000000066b7262746774000000164f544845522e434c49434b484f5553452e4c4f43414c001200000020fd27cc"
    "91801064002e3bfacbc1df9e070c554b56f0e50e9bdce11de802910e716b2b0f9c6b2b0f9c6b2b9c3c6b344a1c0040890000"
    "000000000000000000000134618201303082012ca003020105a1171b15544553542e434c49434b484f5553452e4c4f43414c"
    "a22b3029a003020102a12230201b066b72627467741b164f544845522e434c49434b484f5553452e4c4f43414ca381de3081"
    "dba003020112a103020101a281ce0481cbc655302892418d6721f51a5a3b7b7edc82a585f61cadd4c82cf96403210ca77c0a"
    "84e4301cb34c698d6f589d72963f0a82e00ae0aaadbbd3438938db66c6b53f2e9adecf5f472a8b271a2dca36b4c320cc8dac"
    "26a912492a8f8b42c754f238a4cbe1d6fe8999f8afc8b6ae6de5aa886b7568881ccfc152d35cb8130535d52dbe0702ed3e95"
    "c720bcc836729f4fcdcb8d83508c15b1f2b65ea0157c3b8c05e69fcf7f67b8fccfe1a702c96064fd25bfcadd5d8dbb1fe7d5"
    "14a674b6c3591ab8cdeea15216213b6bfd8b72f700000000000000010000000100000015544553542e434c49434b484f5553"
    "452e4c4f43414c00000005616c6963650000000100000002000000164f544845522e434c49434b484f5553452e4c4f43414c"
    "000000056b61666b610000000f6f746865722e6c6f63616c686f73740012000000206e3933f03e229d94c08467f392514158"
    "a2620661128bc7bf300b319e7eb333d86b2b0f9c6b2b0f9c6b2b9c3c6b344a1c004089000000000000000000000000016e61"
    "82016a30820166a003020105a1181b164f544845522e434c49434b484f5553452e4c4f43414ca2233021a003020101a11a30"
    "181b056b61666b611b0f6f746865722e6c6f63616c686f7374a382011e3082011aa003020112a103020101a282010c048201"
    "08cf047a44b476ffef14932017979c65d27338958cf974824afad1deede31fd4cd309acb672901aefa54776cc30110e71703"
    "d34c6334f5a736be64db030389728d65d971a8133d376699c2b23d6be7d41f05014c740b3de0ec7a19a7a9a17d09328a8410"
    "6393b4b88d7a7917d0a7fb1593a5a6490436743ccc7caaa7b66a9d9b9a3d27a219fd59e3ee4a2bc03a6478aee9b40c5fa2e4"
    "d56bef5454b99eee3f23ed0099438ad7e87d5ad8ebea33e08680404d88ab4dadadb0c67a7e016b91484051e7c4d76876759a"
    "51bdec424de438989e2f5d1db442171434154066a14d4030c6d76ec2f11b15e631da7bcb45022446765a9da59f8db5f05839"
    "27565f5b3484e528211f7b3700f5d700000000";

constexpr std::string_view MIT_CACHE_V3_HEX =
    "0503000000010000000100000015544553542e434c49434b484f5553452e4c4f43414c00000005616c696365000000010000"
    "000100000015544553542e434c49434b484f5553452e4c4f43414c00000005616c6963650000000200000002000000155445"
    "53542e434c49434b484f5553452e4c4f43414c000000066b726274677400000015544553542e434c49434b484f5553452e4c"
    "4f43414c0012001200000020644e1069f9609008a93746ba1da183cf8314a37a2212bcb475c441b7d2fe73916b2b0f9c6b2b"
    "0f9c6b2b9c3c6b344a1c0040c10000000000000000000000000174618201703082016ca003020105a1171b15544553542e43"
    "4c49434b484f5553452e4c4f43414ca22a3028a003020102a121301f1b066b72627467741b15544553542e434c49434b484f"
    "5553452e4c4f43414ca382011e3082011aa003020112a103020101a282010c04820108bcfe24fb673fb7890665aadc0a3d3c"
    "f550b242ba9cbedfabb10a9a0f90e8d61d20f0001c8cb22b5c5826b44eba2e352a0518dcccbe9f2087ae817879c302a5b1c1"
    "59ee2c74495af23356164f4cef521f5290b9c908e5a0d3397f1249a10d15c847422163b24d478a7b83428e70f7cfbab7f276"
    "c95243419ecd00910c75782132c98a0a01c0e67b5cbaee5f113d9e58fa2a686ca256605bf369898e5bcec2b6d1c529e07c16"
    "a0a8bf75ae8bc0bf9f60a51d69f3fac57cf0c0e2d1fdd1bf4954bd06b9038b0efbb761198ff468267175cc485b040046336c"
    "a8bab87b9ad8bbf403ba5a6ca418cbaf7b85e799659fda7ed9c42287b0601d8b77a759faa01522f22ed93d603e94be58aa00"
    "000000000000010000000100000015544553542e434c49434b484f5553452e4c4f43414c00000005616c6963650000000000"
    "0000030000000c582d4341434845434f4e463a000000156b7262355f6363616368655f636f6e665f646174610000000a6661"
    "73745f617661696c000000326b72627467742f544553542e434c49434b484f5553452e4c4f43414c40544553542e434c4943"
    "4b484f5553452e4c4f43414c0000000000000000000000000000000000000000000000000000000000000000000000000000"
    "00000379657300000000000000010000000100000015544553542e434c49434b484f5553452e4c4f43414c00000005616c69"
    "6365000000010000000200000015544553542e434c49434b484f5553452e4c4f43414c0000000448545450000000096c6f63"
    "616c686f737400120012000000203139f2d23810b99e0394ca6f63d9e1943991631c87c55dd61388222a7237fa2c6b2b0f9c"
    "6b2b0f9c6b2b9c3c6b344a1c0040890000000000000000000000000166618201623082015ea003020105a1171b1554455354"
    "2e434c49434b484f5553452e4c4f43414ca21c301aa003020101a11330111b04485454501b096c6f63616c686f7374a38201"
    "1e3082011aa003020112a103020101a282010c0482010849858052f5e01dc6b2e197f41e44d249ee9a89ac5115051be96418"
    "0c6431220c36dcb35ffdb66bb5e8c9e9989d8a0302aebd093f60a3b41d63fd7976acdc158eddd7ed92d1267ab5f1f65b3f80"
    "24ff16d1ef32e95be0717cadba68133c0fb11359a79fb0e8f273e8ee5792e6632c1700b7f20a8e8c555ec8c3ede183f1d14f"
    "3be324ea4edb8588c1109bd107ed7f4846b42197e9f6372845e897b2d06d261043335f570cc6e1f2bdcf25e953b4cc5a8716"
    "105ce38f63cdef579d6b465520f3bbccee103a53de2b5f540466aa056c0994934e29b48cd3edd6b6c8d88e018bf9b3cea575"
    "3eacda7c811c11a6c4d4f0ce56679ff4fd88e4618e8fa7be241742bc668b1ed0e67555fa7800000000000000010000000100"
    "000015544553542e434c49434b484f5553452e4c4f43414c00000005616c696365000000010000000200000015544553542e"
    "434c49434b484f5553452e4c4f43414c000000056b61666b61000000096c6f63616c686f73740012001200000020e415a72e"
    "d0f9ed712a884c6f90af072f2999eafce78035d5728563debf2ef79c6b2b0f9c6b2b0f9c6b2b9c3c6b344a1c004089000000"
    "0000000000000000000167618201633082015fa003020105a1171b15544553542e434c49434b484f5553452e4c4f43414ca2"
    "1d301ba003020101a11430121b056b61666b611b096c6f63616c686f7374a382011e3082011aa003020112a103020101a282"
    "010c04820108c5cda715c8a463334f4a4f16dd7c4749a214194ac78ae9af144ffdb7393be4564c2684c7282cf89eddf695f0"
    "160281e7732b5f76bb911c0e881e5ef3c52baba4ad8f257cf6f1e8fd15effd7d560da680b32f0d7f97c2b77c0ef54ebc718c"
    "58f3240458e1974de406758df1c740e8b71ab0c9d736de4c220e5249ee6163deecbd1e88ef3fcb85ee6153db356922585314"
    "0797f844bb71833c356d96000660750999b65d2c1d92809501a2a1e44426e1812dd82f6ea6d7f798143a00a04afd2cc09a77"
    "aa92d1cf62c823faf9a96d0a5251ab5aa6b77f210db70270b516a8d0f92a71a9ac78998a22a80c1dc49d318eb8f8cbdf10e6"
    "d28f47be1c3c1f15eac23f4bd7157c269a4b756800000000000000010000000100000015544553542e434c49434b484f5553"
    "452e4c4f43414c00000005616c696365000000020000000200000015544553542e434c49434b484f5553452e4c4f43414c00"
    "0000066b7262746774000000164f544845522e434c49434b484f5553452e4c4f43414c00120012000000205225d79c2e633b"
    "f8849155ddec4e228e40c48c267a55d36805fbf3750d076ea96b2b0f9c6b2b0f9c6b2b9c3c6b344a1c004089000000000000"
    "0000000000000134618201303082012ca003020105a1171b15544553542e434c49434b484f5553452e4c4f43414ca22b3029"
    "a003020102a12230201b066b72627467741b164f544845522e434c49434b484f5553452e4c4f43414ca381de3081dba00302"
    "0112a103020101a281ce0481cbb7f852484881d9f6e9f77915377fafdbc3f58c842137f198002b3b0225092507e4f73c98f4"
    "df10cdf072130e2dfc3dfbb20fff9649b96a2f74b948e77c6c4ac99ae12fb20fbf4616ef48fde27b258275d59f968636f278"
    "fc1cd38451b65c1e5aafe4d438568213bb7b227463d97d87f0d743ef9ef037e0cd44fb96aacf7ecd6e46dc153e25ae0935b6"
    "56a6100996bba28454af62b21bc119d573f0c5bb4f26abf58640d653eabca97b40cff549215031518e80cf6a76a7035a9b30"
    "872c74521801671792fb3a02223ba5cf00000000000000010000000100000015544553542e434c49434b484f5553452e4c4f"
    "43414c00000005616c6963650000000100000002000000164f544845522e434c49434b484f5553452e4c4f43414c00000005"
    "6b61666b610000000f6f746865722e6c6f63616c686f737400120012000000203cf1f8065b6499eef4f048f98c6dc02a91a4"
    "dee607c7c4d9bfdc30a8b6dc37bb6b2b0f9c6b2b0f9c6b2b9c3c6b344a1c004089000000000000000000000000016e618201"
    "6a30820166a003020105a1181b164f544845522e434c49434b484f5553452e4c4f43414ca2233021a003020101a11a30181b"
    "056b61666b611b0f6f746865722e6c6f63616c686f7374a382011e3082011aa003020112a103020101a282010c048201083d"
    "256f467337569239cd720f314d64f8743566838d612f82bd0f478e240d5d497b49c01578ed55d3dd411286550a16e0d01073"
    "3ea78c1a7b9d7be788c590d2480e1302c08165a244535bc8ff4cfdab92e4d0d7a9089ab8051cd9d0aa08b7ff24179709c15e"
    "18364732a178d9a2f6e15c8a485228eb35f92f663a66ef9b147315644b15050e1b340fe76c2e790e58bc1398984dad8d5e48"
    "5de96be8de09b345ec0e97ce5a7724baace73076230164a40ee710c3e8f7ca685d9c4d9602d17163577612595f5b3a58dfc0"
    "0147373df37a6cebc830969cfe40ae9482126a6f1d7138c94a48ad7a0c8d95eb78a2d090083c9f5810d9f66c6dd5f7c685c5"
    "0f11f3a2f43ed96d0a28480a0b00000000";

constexpr std::string_view MIT_CACHE_V4_SMALL_HEX =
    "0504000c000100080000000000000000000000010000000100000015544553542e434c49434b484f5553452e4c4f43414c00"
    "00000e636c69636b686f7573652d726334000000010000000100000015544553542e434c49434b484f5553452e4c4f43414c"
    "0000000e636c69636b686f7573652d726334000000020000000200000015544553542e434c49434b484f5553452e4c4f4341"
    "4c000000066b726274677400000015544553542e434c49434b484f5553452e4c4f43414c001200000020619a575498780e2e"
    "af7a7c3389454cd6b98f1418559a650033ee696dcf2cf1456b2b0f9c6b2b0f9c6b2b9c3c6b344a1c0040c100000000000000"
    "0000000000017d6182017930820175a003020105a1171b15544553542e434c49434b484f5553452e4c4f43414ca22a3028a0"
    "03020102a121301f1b066b72627467741b15544553542e434c49434b484f5553452e4c4f43414ca382012730820123a00302"
    "0112a103020101a2820115048201115461427fe0b3f019f2e77e5370e302202a0b098d9528240e22c8246ee69b9d707e709c"
    "fe6bb492dd560cab990e6e82af080aad40783fe6424f96902e76a217931bb8bb5465746032894aa26e59d14d02f103f9e135"
    "5e64fe9b8ba1c12d2038fee652ffc5340563014e624a21d371a5ca9dfeb0ab5297c7b89cb57b6235a83721e387af77bbd51c"
    "2bb02d3d07ddcc1f65e4c387d1f206ad82840d930a8e07fd450113bf706b2fec57a0eac36a0d3d018355ccf57d0ec1eb0751"
    "23731e977ef444489f99f4e21f08bc2a4372c49fa3ae29ac136a498e3b0dca72c3fd6817ca6638f6ea734c409ec5a9d147ad"
    "bf42c597e3a0918d523c95b7bfe7a3342942f000cee56c19f6d53cb2e3ea538077c6247515eb000000000000000100000001"
    "00000015544553542e434c49434b484f5553452e4c4f43414c0000000e636c69636b686f7573652d72633400000000000000"
    "030000000c582d4341434845434f4e463a000000156b7262355f6363616368655f636f6e665f646174610000000a66617374"
    "5f617661696c000000326b72627467742f544553542e434c49434b484f5553452e4c4f43414c40544553542e434c49434b48"
    "4f5553452e4c4f43414c00000000000000000000000000000000000000000000000000000000000000000000000000000379"
    "657300000000";


String fromHex(std::string_view hex)
{
    auto digit = [](char c) { return c <= '9' ? c - '0' : c - 'a' + 10; };
    String result;
    for (size_t i = 0; i + 1 < hex.size(); i += 2)
        result.push_back(static_cast<char>(digit(hex[i]) * 16 + digit(hex[i + 1])));
    return result;
}

struct EnvironmentGuard
{
    EnvironmentGuard(const char * name_, const char * value) : name(name_)
    {
        if (const char * old = clickhouseGetEnv(name_))
            saved = old;
        if (value)
            ::setenv(name_, value, 1); // NOLINT(concurrency-mt-unsafe)
        else
            unsetEnvironmentVariable(name_);
    }

    ~EnvironmentGuard()
    {
        if (saved)
            ::setenv(name, saved->c_str(), 1); // NOLINT(concurrency-mt-unsafe)
        else
            unsetEnvironmentVariable(name);
    }

    const char * name;
    std::optional<String> saved;
};

void expectEqual(const PrincipalName & left, const PrincipalName & right)
{
    EXPECT_EQ(left.toString(), right.toString());
    EXPECT_EQ(left.type, right.type);
}

void expectEqual(const Credential & left, const Credential & right)
{
    expectEqual(left.client, right.client);
    expectEqual(left.server, right.server);
    EXPECT_EQ(left.session_key.type, right.session_key.type);
    EXPECT_EQ(left.session_key.value, right.session_key.value);
    EXPECT_EQ(left.auth_time, right.auth_time);
    EXPECT_EQ(left.start_time, right.start_time);
    EXPECT_EQ(left.end_time, right.end_time);
    EXPECT_EQ(left.renew_till, right.renew_till);
    EXPECT_EQ(left.ticket_flags, right.ticket_flags);
    EXPECT_EQ(left.ticket, right.ticket);
    EXPECT_EQ(left.is_user_to_user, right.is_user_to_user);
}

void expectEqual(const CredentialCacheContents & left, const CredentialCacheContents & right)
{
    expectEqual(left.default_principal, right.default_principal);
    ASSERT_EQ(left.credentials.size(), right.credentials.size());
    for (size_t i = 0; i < left.credentials.size(); ++i)
        expectEqual(left.credentials[i], right.credentials[i]);
}

Credential makeCredential(const String & client, const String & server, Int64 end_time)
{
    Credential credential;
    credential.client = PrincipalName::parse(client);
    credential.server = PrincipalName::parse(server);
    credential.session_key.type = 18;
    credential.session_key.value = String(32, 'k');
    credential.auth_time = 1000;
    credential.start_time = 1000;
    credential.end_time = end_time;
    credential.renew_till = end_time + 100;
    credential.ticket_flags = TicketFlag::FORWARDABLE | TicketFlag::RENEWABLE | TicketFlag::INITIAL;
    credential.ticket = String("\x61\x03\x02\x01\x05", 5);
    return credential;
}

/// A new directory with an unpredictable name.
std::filesystem::path makeTestDirectory()
{
    String pattern = (std::filesystem::temp_directory_path() / "kerberos_ccache_test_XXXXXX").string();
    if (::mkdtemp(pattern.data()) == nullptr)
        throw std::runtime_error("mkdtemp failed");
    return pattern;
}

void writeFile(const std::filesystem::path & path, std::string_view data, mode_t mode)
{
    {
        std::ofstream out(path, std::ios::binary);
        out.write(data.data(), static_cast<std::streamsize>(data.size()));
    }
    /// Independent of the umask.
    std::filesystem::permissions(path, static_cast<std::filesystem::perms>(mode));
}

}

TEST(KerberosCredentialCache, ParseMitVersion4)
{
    auto contents = parseCredentialCache(fromHex(MIT_CACHE_V4_HEX));
    EXPECT_EQ(contents.default_principal.toString(), "alice@TEST.CLICKHOUSE.LOCAL");

    /// The configuration entry is not a credential.
    ASSERT_EQ(contents.credentials.size(), 5u);
    for (const auto & credential : contents.credentials)
        EXPECT_NE(credential.server.realm, "X-CACHECONF:");

    const auto & tgt = contents.credentials[0];
    EXPECT_EQ(tgt.client.toString(), "alice@TEST.CLICKHOUSE.LOCAL");
    EXPECT_EQ(tgt.server.toString(), "krbtgt/TEST.CLICKHOUSE.LOCAL@TEST.CLICKHOUSE.LOCAL");
    EXPECT_EQ(tgt.session_key.type, 18);
    EXPECT_EQ(tgt.session_key.value.size(), 32u);
    EXPECT_EQ(tgt.ticket_flags & (TicketFlag::FORWARDABLE | TicketFlag::RENEWABLE | TicketFlag::INITIAL),
              TicketFlag::FORWARDABLE | TicketFlag::RENEWABLE | TicketFlag::INITIAL);
    EXPECT_EQ(tgt.end_time - tgt.start_time, 36000);
    EXPECT_EQ(tgt.renew_till - tgt.start_time, 7 * 24 * 3600);
    ASSERT_FALSE(tgt.ticket.empty());
    EXPECT_EQ(static_cast<UInt8>(tgt.ticket[0]), 0x61);

    EXPECT_EQ(contents.credentials[1].server.toString(), "HTTP/localhost@TEST.CLICKHOUSE.LOCAL");
    EXPECT_EQ(contents.credentials[4].server.toString(), "kafka/other.localhost@OTHER.CLICKHOUSE.LOCAL");
}

TEST(KerberosCredentialCache, ParseMitVersion3)
{
    auto version3 = parseCredentialCache(fromHex(MIT_CACHE_V3_HEX));
    auto version4 = parseCredentialCache(fromHex(MIT_CACHE_V4_HEX));
    ASSERT_EQ(version3.credentials.size(), 5u);
    ASSERT_EQ(version3.credentials.size(), version4.credentials.size());
    EXPECT_EQ(version3.default_principal.toString(), "alice@TEST.CLICKHOUSE.LOCAL");
    EXPECT_EQ(version3.credentials[0].session_key.type, 18);
    EXPECT_EQ(version3.credentials[1].server.toString(), "HTTP/localhost@TEST.CLICKHOUSE.LOCAL");
}

TEST(KerberosCredentialCache, ParseSmallFile)
{
    auto contents = parseCredentialCache(fromHex(MIT_CACHE_V4_SMALL_HEX));
    EXPECT_EQ(contents.default_principal.toString(), "clickhouse-rc4@TEST.CLICKHOUSE.LOCAL");
    ASSERT_GE(contents.credentials.size(), 1u);
    EXPECT_TRUE(contents.credentials[0].server.isTicketGrantingService());
}

TEST(KerberosCredentialCache, RoundTrip)
{
    auto contents = parseCredentialCache(fromHex(MIT_CACHE_V4_HEX));
    String bytes = serializeCredentialCache(contents);
    /// The header field of MIT (the KDC time offset) is kept.
    EXPECT_EQ(bytes.substr(0, 4), String("\x05\x04\x00\x0c", 4));
    expectEqual(parseCredentialCache(bytes), contents);
    /// A second round gives the same bytes.
    EXPECT_EQ(serializeCredentialCache(parseCredentialCache(bytes)), bytes);

    CredentialCacheContents empty;
    empty.default_principal = PrincipalName::parse("user@EXAMPLE.COM");
    auto parsed = parseCredentialCache(serializeCredentialCache(empty));
    EXPECT_TRUE(parsed.credentials.empty());
    EXPECT_EQ(parsed.default_principal.toString(), "user@EXAMPLE.COM");
}

TEST(KerberosCredentialCache, RewriteKeepsHeaderFieldsAndConfigurationEntriesOfMIT)
{
    const String original = fromHex(MIT_CACHE_V4_HEX);
    auto contents = parseCredentialCache(original);
    ASSERT_EQ(contents.header_fields.size(), 12u);
    ASSERT_EQ(contents.configuration_entries.size(), 1u);
    const String & entry = contents.configuration_entries[0];
    EXPECT_NE(entry.find("X-CACHECONF:"), String::npos);
    EXPECT_NE(entry.find("fast_avail"), String::npos);
    /// The raw entry is a substring of the file of MIT.
    EXPECT_NE(original.find(entry), String::npos);

    /// Through an update of a file, as when a service ticket is stored.
    std::filesystem::path directory = makeTestDirectory();
    String path = (directory / "cc").string();
    writeFile(path, original, 0600);
    Credential added = makeCredential("alice@TEST.CLICKHOUSE.LOCAL", "svc/added@TEST.CLICKHOUSE.LOCAL", 2000000000);
    updateCredentialCache(
        path,
        [&](std::optional<CredentialCacheContents> & current)
        {
            current->addOrReplace(added);
            return true;
        });
    std::ifstream file(path, std::ios::binary);
    const String written((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());
    EXPECT_EQ(written.substr(0, 4 + 12), original.substr(0, 4 + 12));
    EXPECT_NE(written.find(entry), String::npos);
    auto reread = parseCredentialCache(written);
    EXPECT_EQ(reread.configuration_entries, contents.configuration_entries);
    EXPECT_EQ(reread.credentials.size(), contents.credentials.size() + 1);
    std::filesystem::remove_all(directory);

    /// A cache of the version 3 has no header fields, and its configuration entries are not kept.
    auto version3 = parseCredentialCache(fromHex(MIT_CACHE_V3_HEX));
    EXPECT_TRUE(version3.header_fields.empty());
    EXPECT_TRUE(version3.configuration_entries.empty());
}

TEST(KerberosCredentialCache, RejectsTimesThatDoNotFit)
{
    CredentialCacheContents contents;
    contents.default_principal = PrincipalName::parse("user@EXAMPLE.COM");
    contents.credentials.push_back(makeCredential("user@EXAMPLE.COM", "krbtgt/EXAMPLE.COM@EXAMPLE.COM", 5000000000));
    EXPECT_THROW(serializeCredentialCache(contents), Exception);
    contents.credentials[0].end_time = -1;
    EXPECT_THROW(serializeCredentialCache(contents), Exception);
}

TEST(KerberosCredentialCache, HeaderFieldsAreSkipped)
{
    /// Version 4 with a header of a time offset field and an unknown field, then an empty cache.
    String bytes("\x05\x04", 2);
    bytes += String("\x00\x14", 2);
    bytes += String("\x00\x01\x00\x08\x00\x00\x00\x05\x00\x00\x00\x07", 12);
    bytes += String("\x00\x63\x00\x04\xde\xad\xbe\xef", 8);
    bytes += String("\x00\x00\x00\x01\x00\x00\x00\x01\x00\x00\x00\x01R\x00\x00\x00\x01u", 18);
    auto contents = parseCredentialCache(bytes);
    EXPECT_EQ(contents.default_principal.toString(), "u@R");

    /// A field longer than the header.
    String bad("\x05\x04\x00\x08\x00\x01\x00\x09", 8);
    bad += String(20, '\0');
    EXPECT_THROW(parseCredentialCache(bad), Exception);
    /// A header size that is not a multiple of fields.
    EXPECT_THROW(parseCredentialCache(String("\x05\x04\x00\x03\x00\x01\x00", 7)), Exception);
}

TEST(KerberosCredentialCache, WrongVersionsAndGarbage)
{
    EXPECT_THROW(parseCredentialCache(""), Exception);
    EXPECT_THROW(parseCredentialCache("\x05"), Exception);
    EXPECT_THROW(parseCredentialCache(String("\x04\x04", 2)), Exception);
    for (int version : {0, 1, 2, 5, 9})
        EXPECT_THROW(parseCredentialCache(String("\x05", 1) + static_cast<char>(version) + String(40, '\0')), Exception);
}

TEST(KerberosCredentialCache, HugeCountsAndLengths)
{
    /// Default principal with a huge number of components.
    String bytes("\x05\x04\x00\x00\x00\x00\x00\x01\xff\xff\xff\xff\x00\x00\x00\x01R", 17);
    EXPECT_THROW(parseCredentialCache(bytes), Exception);

    /// A huge length of the realm.
    EXPECT_THROW(parseCredentialCache(String("\x05\x04\x00\x00\x00\x00\x00\x01\x00\x00\x00\x00\xff\xff\xff\xff", 16)), Exception);

    /// A valid cache, then the count of addresses and the length of the ticket made huge.
    CredentialCacheContents contents;
    contents.default_principal = PrincipalName::parse("u@R");
    contents.credentials.push_back(makeCredential("u@R", "krbtgt/R@R", 5000));
    String good = serializeCredentialCache(contents);
    ASSERT_NO_THROW(parseCredentialCache(good));

    /// The addresses count follows `is_skey` and the flags; find it from the end: addresses, authdata, ticket, second ticket.
    size_t tail = 4 + 4 + (4 + 5) + 4;
    String huge_addresses = good;
    for (size_t i = 0; i < 4; ++i)
        huge_addresses[good.size() - tail + i] = '\xff';
    EXPECT_THROW(parseCredentialCache(huge_addresses), Exception);

    String huge_ticket = good;
    for (size_t i = 0; i < 4; ++i)
        huge_ticket[good.size() - 4 - 4 - 5 + i] = '\x7f';
    EXPECT_THROW(parseCredentialCache(huge_ticket), Exception);
}

TEST(KerberosCredentialCache, EveryTruncationIsSafe)
{
    for (std::string_view hex : {MIT_CACHE_V4_SMALL_HEX, MIT_CACHE_V4_HEX, MIT_CACHE_V3_HEX})
    {
        String data = fromHex(hex);
        auto full = parseCredentialCache(data);
        for (size_t size = 0; size < data.size(); ++size)
        {
            /// An allocation of the exact size, so that a read past the end is seen by AddressSanitizer.
            std::unique_ptr<char[]> prefix(new char[size]);
            std::copy_n(data.data(), size, prefix.get());
            try
            {
                auto contents = parseCredentialCache(std::string_view(prefix.get(), size));
                /// A cut between credentials is a valid shorter cache.
                ASSERT_LE(contents.credentials.size(), full.credentials.size()) << size;
                for (size_t i = 0; i < contents.credentials.size(); ++i)
                    expectEqual(contents.credentials[i], full.credentials[i]);
            }
            catch (const Exception &)
            {
            }
        }
    }
}

TEST(KerberosCredentialCache, SizeLimit)
{
    String data("\x05\x04\x00\x00", 4);
    data.resize(16 * 1024 * 1024 + 1, '\0');
    EXPECT_THROW(parseCredentialCache(data), Exception);
}

TEST(KerberosCredentialCache, Helpers)
{
    CredentialCacheContents contents;
    contents.default_principal = PrincipalName::parse("alice@EXAMPLE.COM");
    contents.addOrReplace(makeCredential("alice@EXAMPLE.COM", "krbtgt/EXAMPLE.COM@EXAMPLE.COM", 5000));
    contents.addOrReplace(makeCredential("alice@EXAMPLE.COM", "HTTP/host@EXAMPLE.COM", 3000));
    contents.addOrReplace(makeCredential("alice@EXAMPLE.COM", "krbtgt/OTHER.COM@EXAMPLE.COM", 4000));
    contents.addOrReplace(makeCredential("bob@EXAMPLE.COM", "HTTP/host@EXAMPLE.COM", 6000));
    ASSERT_EQ(contents.credentials.size(), 4u);

    /// Replace with the same client and server.
    contents.addOrReplace(makeCredential("alice@EXAMPLE.COM", "HTTP/host@EXAMPLE.COM", 3500));
    ASSERT_EQ(contents.credentials.size(), 4u);
    EXPECT_EQ(contents.credentials[1].end_time, 3500);

    auto server = PrincipalName::parse("HTTP/host@EXAMPLE.COM");
    auto alice = PrincipalName::parse("alice@EXAMPLE.COM");
    ASSERT_NE(contents.findCredential(server), nullptr);
    EXPECT_EQ(contents.findCredential(server)->end_time, 6000);
    EXPECT_EQ(contents.findCredential(server, &alice)->end_time, 3500);
    EXPECT_EQ(contents.findCredential(PrincipalName::parse("HTTP/none@EXAMPLE.COM")), nullptr);

    ASSERT_NE(contents.findTicketGrantingTicket(), nullptr);
    EXPECT_EQ(contents.findTicketGrantingTicket()->end_time, 5000);
    ASSERT_NE(contents.findTicketGrantingTicket("OTHER.COM"), nullptr);
    EXPECT_EQ(contents.findTicketGrantingTicket("OTHER.COM")->end_time, 4000);
    EXPECT_EQ(contents.findTicketGrantingTicket("THIRD.COM"), nullptr);

    contents.removeExpired(3500);
    ASSERT_EQ(contents.credentials.size(), 3u);
    for (const auto & credential : contents.credentials)
        EXPECT_GT(credential.end_time, 3500);
}

TEST(KerberosCredentialCache, NameResolution)
{
    EnvironmentGuard guard("KRB5CCNAME", nullptr);
    String uid = std::to_string(::getuid());
    String euid = std::to_string(::geteuid());

    EXPECT_EQ(resolveCredentialCacheName("", ""), "FILE:/tmp/krb5cc_" + uid);
    EXPECT_EQ(resolveCredentialCacheName("", "FILE:/var/cc_%{uid}"), "FILE:/var/cc_" + uid);
    EXPECT_EQ(resolveCredentialCacheName("", "/var/cc_%{euid}"), "/var/cc_" + euid);
    EXPECT_EQ(resolveCredentialCacheName("KCM:", "FILE:/var/cc"), "KCM:");
    EXPECT_EQ(resolveCredentialCacheName("FILE:/explicit", "FILE:/var/cc"), "FILE:/explicit");

    /// `KRB5CCNAME` and explicit names are literal, as in MIT; only `default_ccache_name` is expanded.
    ::setenv("KRB5CCNAME", "FILE:/from/env_%{uid}", 1); // NOLINT(concurrency-mt-unsafe)
    EXPECT_EQ(resolveCredentialCacheName("", "FILE:/var/cc"), "FILE:/from/env_%{uid}");
    EXPECT_EQ(resolveCredentialCacheName("FILE:/explicit", "FILE:/var/cc"), "FILE:/explicit");
    EXPECT_EQ(resolveCredentialCacheName("FILE:/x/%{unknown}", ""), "FILE:/x/%{unknown}");
    unsetEnvironmentVariable("KRB5CCNAME");

    EXPECT_NE(resolveCredentialCacheName("", "FILE:/x/%{username}"), "FILE:/x/%{username}");
    EXPECT_THROW(resolveCredentialCacheName("", "FILE:/x/%{TEMP}"), Exception);
    EXPECT_THROW(resolveCredentialCacheName("", "FILE:/x/%{unknown}"), Exception);
    EXPECT_THROW(resolveCredentialCacheName("", "FILE:/x/%{uid"), Exception);

    /// The value of `krb5.conf` is expanded once: a `%` that the expansion produced stays.
    auto config = Config::parse("[libdefaults]\n default_ccache_name = FILE:/x/%{uid}\n");
    EXPECT_EQ(resolveCredentialCacheName("", *config), "FILE:/x/" + uid);
}

TEST(KerberosCredentialCache, FileStoreAndLoad)
{
    namespace fs = std::filesystem;
    fs::path directory = makeTestDirectory();
    String path = (directory / "cc").string();

    EXPECT_FALSE(loadCredentialCache("FILE:" + path).has_value());
    EXPECT_FALSE(loadCredentialCache(path).has_value());

    auto contents = parseCredentialCache(fromHex(MIT_CACHE_V4_HEX));
    storeCredentialCache("FILE:" + path, contents);

    struct stat file_stat;
    ASSERT_EQ(::stat(path.c_str(), &file_stat), 0);
    EXPECT_EQ(file_stat.st_mode & 0777, 0600u);

    auto loaded = loadCredentialCache("FILE:" + path);
    ASSERT_TRUE(loaded.has_value());
    expectEqual(*loaded, contents);

    /// Replacing leaves no temporary files.
    contents.credentials.pop_back();
    storeCredentialCache(path, contents);
    expectEqual(*loadCredentialCache(path), contents);
    size_t files = 0;
    for ([[maybe_unused]] const auto & item : fs::directory_iterator(directory))
        ++files;
    EXPECT_EQ(files, 1u);

    /// A whole replacement is an initialization: a new file readable only by its owner, whatever the old mode.
    for (mode_t mode : {0640, 0644, 0604, 0600})
    {
        ASSERT_EQ(::chmod(path.c_str(), mode), 0);
        storeCredentialCache(path, contents);
        ASSERT_EQ(::stat(path.c_str(), &file_stat), 0);
        EXPECT_EQ(file_stat.st_mode & 0777, 0600u) << mode;
    }

    /// A file of MIT is read as well.
    writeFile(directory / "mit", fromHex(MIT_CACHE_V3_HEX), 0600);
    EXPECT_EQ(loadCredentialCache((directory / "mit").string())->credentials.size(), 5u);

    /// A malformed file is an exception, not an empty cache.
    writeFile(directory / "bad", "not a cache", 0600);
    EXPECT_THROW(loadCredentialCache((directory / "bad").string()), Exception);
    EXPECT_THROW(loadCredentialCache(directory.string()), Exception);

    /// A directory that does not exist is not a missing file.
    EXPECT_THROW(storeCredentialCache((directory / "missing" / "cc").string(), contents), Exception);

    fs::remove_all(directory);
}

TEST(KerberosCredentialCache, OtherTypesLiveInMemory)
{
    for (String name : {"KCM:", "KEYRING:persistent:1000", "DIR:/some/dir", "MEMORY:abc", "API:x"})
    {
        EXPECT_FALSE(loadCredentialCache(name).has_value()) << name;
        CredentialCacheContents contents;
        contents.default_principal = PrincipalName::parse("u@R");
        contents.addOrReplace(makeCredential("u@R", "krbtgt/R@R", 5000));
        storeCredentialCache(name, contents);
        auto loaded = loadCredentialCache(name);
        ASSERT_TRUE(loaded.has_value()) << name;
        expectEqual(*loaded, contents);
        EXPECT_FALSE(loadCredentialCache(name + "other").has_value());
    }
}

TEST(KerberosCredentialCache, UserToUserCredentials)
{
    CredentialCacheContents contents;
    contents.default_principal = PrincipalName::parse("u@R");
    Credential user_to_user = makeCredential("u@R", "HTTP/host@R", 9000);
    user_to_user.is_user_to_user = true;
    contents.credentials.push_back(user_to_user);
    contents.credentials.push_back(makeCredential("u@R", "HTTP/host@R", 5000));

    /// The flag survives a round trip, and the lookup never returns such a credential even if it lasts longer.
    auto parsed = parseCredentialCache(serializeCredentialCache(contents));
    expectEqual(parsed, contents);
    EXPECT_TRUE(parsed.credentials[0].is_user_to_user);
    const Credential * found = parsed.findCredential(PrincipalName::parse("HTTP/host@R"));
    ASSERT_NE(found, nullptr);
    EXPECT_EQ(found->end_time, 5000);

    parsed.credentials.pop_back();
    EXPECT_EQ(parsed.findCredential(PrincipalName::parse("HTTP/host@R")), nullptr);
}

TEST(KerberosCredentialCache, ComponentCountLimit)
{
    CredentialCacheContents contents;
    contents.default_principal = PrincipalName::parse("u@R");
    contents.default_principal.components.assign(256, "c");
    EXPECT_EQ(parseCredentialCache(serializeCredentialCache(contents)).default_principal.components.size(), 256u);

    /// The writer refuses more, and so does the reader when the count is patched.
    contents.default_principal.components.push_back("c");
    EXPECT_THROW(serializeCredentialCache(contents), Exception);
    contents.default_principal.components.assign(1, "c");
    String bytes = serializeCredentialCache(contents);
    /// Header, then the name type, then the count of components.
    ASSERT_EQ(bytes.substr(8, 4), String("\x00\x00\x00\x01", 4));
    bytes[10] = '\x01';
    bytes[11] = '\x01';
    bytes += String(257 * 5, 'x');
    EXPECT_THROW(parseCredentialCache(bytes), Exception);
}

TEST(KerberosCredentialCache, FileChecks)
{
    namespace fs = std::filesystem;
    fs::path directory = makeTestDirectory();
    String path = (directory / "cc").string();
    String data = fromHex(MIT_CACHE_V4_HEX);

    /// Readable by the group or by others is accepted, as in MIT; writable is refused.
    for (mode_t mode : {0600, 0400, 0640, 0644})
    {
        writeFile(path, data, mode);
        EXPECT_TRUE(loadCredentialCache(path).has_value()) << mode;
    }
    for (mode_t mode : {0620, 0602, 0660, 0666})
    {
        writeFile(path, data, mode);
        EXPECT_THROW(loadCredentialCache(path), Exception) << mode;
    }

    /// A FIFO without a writer is refused at once, the open does not wait for a writer.
    String fifo = (directory / "fifo").string();
    ASSERT_EQ(::mkfifo(fifo.c_str(), 0600), 0);
    EXPECT_THROW(loadCredentialCache("FILE:" + fifo), Exception);

    /// A symbolic link is followed, the checks apply to its target.
    writeFile(path, data, 0600);
    fs::create_symlink(path, directory / "link");
    EXPECT_TRUE(loadCredentialCache((directory / "link").string()).has_value());

    /// A NUL byte would cut the name: the existing cache must stay untouched.
    auto contents = parseCredentialCache(data);
    EXPECT_THROW(loadCredentialCache(path + String(1, '\0') + "x"), Exception);
    EXPECT_THROW(storeCredentialCache(path + String(1, '\0') + "x", contents), Exception);
    EXPECT_TRUE(loadCredentialCache(path).has_value());

    /// A cache larger than the reader accepts is not written, and the old one stays.
    CredentialCacheContents huge = contents;
    huge.credentials[0].ticket = String(16 * 1024 * 1024, 'x');
    EXPECT_THROW(storeCredentialCache(path, huge), Exception);
    EXPECT_EQ(loadCredentialCache(path)->credentials.size(), contents.credentials.size());

    /// A failed store removes nothing.
    size_t files = 0;
    for ([[maybe_unused]] const auto & item : fs::directory_iterator(directory))
        ++files;
    EXPECT_EQ(files, 3u);

    fs::remove_all(directory);
}

namespace
{

size_t countFiles(const std::filesystem::path & directory)
{
    size_t files = 0;
    for ([[maybe_unused]] const auto & item : std::filesystem::directory_iterator(directory))
        ++files;
    return files;
}

/// Each thread adds its own credentials through `updateCredentialCache`; a lost update would drop some of them.
void checkConcurrentUpdates(const String & name)
{
    constexpr size_t threads_count = 8;
    constexpr size_t updates_per_thread = 10;

    std::latch start(threads_count);
    std::vector<std::thread> threads;
    std::vector<std::exception_ptr> errors(threads_count);
    for (size_t thread_index = 0; thread_index < threads_count; ++thread_index)
    {
        threads.emplace_back(
            [&start, &errors, name, thread_index]
            {
                try
                {
                    start.arrive_and_wait();
                    for (size_t i = 0; i < updates_per_thread; ++i)
                    {
                        String server = "svc/t" + std::to_string(thread_index) + "-" + std::to_string(i) + "@R";
                        updateCredentialCache(
                            name,
                            [&](std::optional<CredentialCacheContents> & contents)
                            {
                                if (!contents)
                                {
                                    contents.emplace();
                                    contents->default_principal = PrincipalName::parse("u@R");
                                }
                                contents->addOrReplace(makeCredential("u@R", server, 5000));
                                return true;
                            });
                    }
                }
                catch (...)
                {
                    errors[thread_index] = std::current_exception();
                }
            });
    }
    for (auto & thread : threads)
        thread.join();
    for (const auto & error : errors)
    {
        if (error)
            std::rethrow_exception(error);
    }

    auto loaded = loadCredentialCache(name);
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(loaded->credentials.size(), threads_count * updates_per_thread);
    for (size_t thread_index = 0; thread_index < threads_count; ++thread_index)
    {
        for (size_t i = 0; i < updates_per_thread; ++i)
        {
            String server = "svc/t" + std::to_string(thread_index) + "-" + std::to_string(i) + "@R";
            EXPECT_NE(loaded->findCredential(PrincipalName::parse(server)), nullptr) << server;
        }
    }
}

/// While one update is inside its callback, a second one waits and then sees the first one's change.
void checkUpdatesAreSerialized(const String & name)
{
    std::promise<void> first_entered;
    std::promise<void> release_first;
    std::shared_future<void> release = release_first.get_future().share();

    std::thread first(
        [&]
        {
            updateCredentialCache(
                name,
                [&](std::optional<CredentialCacheContents> & contents)
                {
                    contents.emplace();
                    contents->default_principal = PrincipalName::parse("u@R");
                    contents->addOrReplace(makeCredential("u@R", "krbtgt/R@R", 5000));
                    first_entered.set_value();
                    release.wait();
                    return true;
                });
        });
    first_entered.get_future().wait();

    bool second_saw_first = false;
    std::thread second(
        [&]
        {
            updateCredentialCache(
                name,
                [&](std::optional<CredentialCacheContents> & contents)
                {
                    second_saw_first = contents && contents->findTicketGrantingTicket() != nullptr;
                    if (!contents)
                        return false;
                    contents->addOrReplace(makeCredential("u@R", "HTTP/host@R", 5000));
                    return true;
                });
        });
    release_first.set_value();
    first.join();
    second.join();

    EXPECT_TRUE(second_saw_first);
    auto loaded = loadCredentialCache(name);
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(loaded->credentials.size(), 2u);
}

}

TEST(KerberosCredentialCache, ConcurrentUpdatesFile)
{
    std::filesystem::path directory = makeTestDirectory();
    checkConcurrentUpdates("FILE:" + (directory / "cc").string());
    checkUpdatesAreSerialized((directory / "serialized").string());
    /// No temporary files or placeholders are left.
    EXPECT_EQ(countFiles(directory), 2u);
    std::filesystem::remove_all(directory);
}

TEST(KerberosCredentialCache, ConcurrentUpdatesMemory)
{
    checkConcurrentUpdates("MEMORY:concurrent_updates_test");
    checkUpdatesAreSerialized("MEMORY:serialized_updates_test");
}

/// A handshake that read the cache before `kerberosInit` renewed the TGT stores its service ticket without losing the TGT.
TEST(KerberosCredentialCache, StaleWriterKeepsNewerTicket)
{
    std::filesystem::path directory = makeTestDirectory();
    for (String name : {"FILE:" + (directory / "cc").string(), String("MEMORY:stale_writer_test")})
    {
        CredentialCacheContents initial;
        initial.default_principal = PrincipalName::parse("u@R");
        Credential old_ticket_granting_ticket = makeCredential("u@R", "krbtgt/R@R", 5000);
        initial.addOrReplace(old_ticket_granting_ticket);
        storeCredentialCache(name, initial);

        /// The handshake reads the cache, then `kerberosInit` stores a renewed TGT.
        auto snapshot = loadCredentialCache(name);
        ASSERT_TRUE(snapshot.has_value());
        Credential renewed = makeCredential("u@R", "krbtgt/R@R", 9000);
        renewed.start_time = 2000;
        updateCredentialCache(
            name,
            [&](std::optional<CredentialCacheContents> & contents)
            {
                return contents->addOrReplaceIfNotOlder(renewed);
            });

        /// The handshake stores its service ticket, and a stale writer the TGT it had read.
        updateCredentialCache(
            name,
            [&](std::optional<CredentialCacheContents> & contents)
            {
                contents->addOrReplaceIfNotOlder(makeCredential("u@R", "HTTP/host@R", 5000));
                EXPECT_FALSE(contents->addOrReplaceIfNotOlder(old_ticket_granting_ticket));
                return true;
            });

        auto loaded = loadCredentialCache(name);
        ASSERT_TRUE(loaded.has_value()) << name;
        ASSERT_EQ(loaded->credentials.size(), 2u) << name;
        const Credential * ticket_granting_ticket = loaded->findTicketGrantingTicket();
        ASSERT_NE(ticket_granting_ticket, nullptr) << name;
        EXPECT_EQ(ticket_granting_ticket->end_time, 9000) << name;
        EXPECT_NE(loaded->findCredential(PrincipalName::parse("HTTP/host@R")), nullptr) << name;
    }
    std::filesystem::remove_all(directory);
}

TEST(KerberosCredentialCache, FailedUpdateLeavesOldCache)
{
    namespace fs = std::filesystem;
    fs::path directory = makeTestDirectory();
    String path = (directory / "cc").string();
    auto contents = parseCredentialCache(fromHex(MIT_CACHE_V4_HEX));
    storeCredentialCache(path, contents);

    /// The callback throws.
    EXPECT_THROW(
        updateCredentialCache(
            path,
            [](std::optional<CredentialCacheContents> & current) -> bool
            {
                current->credentials.clear();
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "test");
            }),
        Exception);
    expectEqual(*loadCredentialCache(path), contents);

    /// The write fails: too large.
    EXPECT_THROW(
        updateCredentialCache(
            path,
            [](std::optional<CredentialCacheContents> & current)
            {
                current->credentials[0].ticket = String(16 * 1024 * 1024, 'x');
                return true;
            }),
        Exception);
    expectEqual(*loadCredentialCache(path), contents);

    /// Nothing to write keeps the file.
    updateCredentialCache(path, [](std::optional<CredentialCacheContents> &) { return false; });
    expectEqual(*loadCredentialCache(path), contents);

    /// A file that is not writable is not changed (root could still write it).
    if (::geteuid() != 0)
    {
        fs::permissions(path, fs::perms::owner_read);
        EXPECT_THROW(storeCredentialCache(path, CredentialCacheContents{}), Exception);
        fs::permissions(path, fs::perms::owner_read | fs::perms::owner_write);
        expectEqual(*loadCredentialCache(path), contents);
    }
    EXPECT_EQ(countFiles(directory), 1u);

    /// A store appends to the file, so a read only directory does not matter, as for a single file mounted in a container.
    if (::geteuid() != 0)
    {
        auto changed = contents;
        changed.credentials.push_back(makeCredential("alice@TEST.CLICKHOUSE.LOCAL", "svc/added@TEST.CLICKHOUSE.LOCAL", 2000000000));
        fs::permissions(directory, fs::perms::owner_read | fs::perms::owner_exec);
        updateCredentialCache(path, [&](std::optional<CredentialCacheContents> & current)
        {
            current->credentials.push_back(changed.credentials.back());
            return true;
        });
        fs::permissions(directory, fs::perms::owner_all);
        expectEqual(*loadCredentialCache(path), changed);
        storeCredentialCache(path, contents);
    }

    /// A failed first write leaves no file, and neither does an update that writes nothing.
    String missing = (directory / "missing").string();
    EXPECT_THROW(
        updateCredentialCache(
            missing,
            [](std::optional<CredentialCacheContents> & current) -> bool
            {
                EXPECT_FALSE(current.has_value());
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "test");
            }),
        Exception);
    updateCredentialCache(missing, [](std::optional<CredentialCacheContents> &) { return false; });
    EXPECT_FALSE(loadCredentialCache(missing).has_value());
    EXPECT_EQ(countFiles(directory), 1u);

    /// An empty file left by a writer that died is a missing cache for the next writer.
    writeFile(missing, "", 0600);
    updateCredentialCache(
        missing,
        [&](std::optional<CredentialCacheContents> & current)
        {
            EXPECT_FALSE(current.has_value());
            current = contents;
            return true;
        });
    expectEqual(*loadCredentialCache(missing), contents);

    fs::remove_all(directory);
}

TEST(KerberosCredentialCache, EmptyFileIsMissing)
{
    std::filesystem::path directory = makeTestDirectory();
    String path = (directory / "cc").string();
    /// The placeholder of a writer that died before it wrote anything.
    writeFile(path, "", 0600);
    EXPECT_FALSE(loadCredentialCache(path).has_value());
    std::filesystem::remove_all(directory);
}

TEST(KerberosCredentialCache, UpdateThroughSymbolicLink)
{
    namespace fs = std::filesystem;
    fs::path directory = makeTestDirectory();
    fs::create_directories(directory / "real");
    String target = (directory / "real" / "cc").string();
    String data = fromHex(MIT_CACHE_V4_HEX);
    writeFile(target, data, 0600);
    /// A relative link, as `ln -s real/cc link` makes it.
    fs::create_symlink("real/cc", directory / "link");
    String link = (directory / "link").string();

    Credential added = makeCredential("alice@TEST.CLICKHOUSE.LOCAL", "svc/added@TEST.CLICKHOUSE.LOCAL", 2000000000);
    updateCredentialCache(
        "FILE:" + link,
        [&](std::optional<CredentialCacheContents> & current)
        {
            EXPECT_TRUE(current.has_value());
            current->credentials.push_back(added);
            return true;
        });

    /// The link stays a link, and the target got the update, so both names see it.
    EXPECT_TRUE(fs::is_symlink(directory / "link"));
    auto through_target = loadCredentialCache(target);
    ASSERT_TRUE(through_target);
    EXPECT_EQ(through_target->credentials.size(), parseCredentialCache(data).credentials.size() + 1);
    auto through_link = loadCredentialCache(link);
    ASSERT_TRUE(through_link);
    expectEqual(*through_link, *through_target);

    /// A dangling link creates its target.
    fs::create_symlink("real/new", directory / "dangling");
    storeCredentialCache((directory / "dangling").string(), *through_target);
    EXPECT_TRUE(fs::is_symlink(directory / "dangling"));
    EXPECT_TRUE(fs::is_regular_file(directory / "real" / "new"));

    /// A loop of links is an error, not an endless resolution.
    fs::create_symlink("loop_b", directory / "loop_a");
    fs::create_symlink("loop_a", directory / "loop_b");
    EXPECT_THROW(loadCredentialCache((directory / "loop_a").string()), Exception);
    fs::remove_all(directory);
}

TEST(KerberosCredentialCache, LinkInWorldWritableStickyDirectoryIsRefused)
{
    namespace fs = std::filesystem;
    fs::path directory = makeTestDirectory();
    fs::create_directories(directory / "real");
    fs::create_directories(directory / "shared");
    String target = (directory / "real" / "cc").string();
    writeFile(target, fromHex(MIT_CACHE_V4_HEX), 0600);
    /// As `/tmp`: anybody can create the link `krb5cc_<uid>` there.
    fs::permissions(directory / "shared", fs::perms::all | fs::perms::sticky_bit);
    fs::create_symlink(target, directory / "shared" / "krb5cc");
    String link = "FILE:" + (directory / "shared" / "krb5cc").string();
    for (const auto & action : std::vector<std::function<void()>>{
             [&] { loadCredentialCache(link); },
             [&] { updateCredentialCache(link, [](std::optional<CredentialCacheContents> &) { return false; }); }})
    {
        try
        {
            action();
            ADD_FAILURE() << "No exception";
        }
        catch (const Exception & e)
        {
            EXPECT_NE(e.message().find("refusing to follow it"), String::npos) << e.message();
        }
    }
    /// A regular file there is used, and a link in a directory that is not world writable is followed.
    fs::remove(directory / "shared" / "krb5cc");
    fs::copy_file(target, directory / "shared" / "krb5cc");
    EXPECT_TRUE(loadCredentialCache(link).has_value());
    fs::create_symlink(target, directory / "link");
    EXPECT_TRUE(loadCredentialCache((directory / "link").string()).has_value());
    fs::remove_all(directory);
}

TEST(KerberosCredentialCache, WriterRefusesMoreEntriesThanTheReader)
{
    CredentialCacheContents contents;
    contents.default_principal = PrincipalName::parse("alice@EXAMPLE.COM");
    Credential credential = makeCredential("alice@EXAMPLE.COM", "svc/host@EXAMPLE.COM", 2000000000);
    contents.credentials.assign(65536, credential);
    EXPECT_EQ(parseCredentialCache(serializeCredentialCache(contents)).credentials.size(), 65536u);
    contents.credentials.push_back(credential);
    EXPECT_THROW(serializeCredentialCache(contents), Exception);
}

TEST(KerberosCredentialCache, DefaultNameIsExpandedOnlyWhenUsed)
{
    auto config = Config::parse("[libdefaults]\n default_ccache_name = FILE:/tmp/%{unknown_token}\n");
    EnvironmentGuard guard("KRB5CCNAME", nullptr);
    /// An explicit name has priority, so the bad default does not matter.
    EXPECT_EQ(resolveCredentialCacheName("FILE:/tmp/explicit", *config), "FILE:/tmp/explicit");
    EXPECT_THROW(resolveCredentialCacheName("", *config), Exception);
}

namespace
{

void appendUInt16(String & out, UInt16 value)
{
    out.push_back(static_cast<char>(value >> 8));
    out.push_back(static_cast<char>(value & 0xFF));
}

void appendUInt32(String & out, UInt32 value)
{
    for (int shift = 24; shift >= 0; shift -= 8)
        out.push_back(static_cast<char>((value >> shift) & 0xFF));
}

void appendData(String & out, std::string_view data)
{
    appendUInt32(out, static_cast<UInt32>(data.size()));
    out.append(data);
}

void appendPrincipal(String & out, std::string_view realm, const std::vector<std::string_view> & components)
{
    appendUInt32(out, 1);
    appendUInt32(out, static_cast<UInt32>(components.size()));
    appendData(out, realm);
    for (const auto & component : components)
        appendData(out, component);
}

}

TEST(KerberosCredentialCache, RewriteKeepsEntriesByteForByte)
{
    /// A version 4 cache with a user to user credential as MIT writes it: two addresses, authorization data and
    /// the second ticket, which we do not use.
    String file("\x05\x04\x00\x00", 4);
    appendPrincipal(file, "R", {"u"});
    appendPrincipal(file, "R", {"u"});
    appendPrincipal(file, "R", {"HTTP", "host"});
    appendUInt16(file, 18);
    appendData(file, String(32, 'k'));
    for (UInt32 time : {1000u, 1000u, 2000000000u, 2000000100u})
        appendUInt32(file, time);
    file.push_back(1);
    appendUInt32(file, TicketFlag::FORWARDABLE);
    appendUInt32(file, 2);
    appendUInt16(file, 2);
    appendData(file, String("\x7f\x00\x00\x01", 4));
    appendUInt16(file, 24);
    appendData(file, String(16, 'a'));
    appendUInt32(file, 1);
    appendUInt16(file, 1);
    appendData(file, "authorization data");
    appendData(file, String("\x61\x03\x02\x01\x05", 5));
    appendData(file, "the second ticket");

    CredentialCacheContents contents = parseCredentialCache(file);
    ASSERT_EQ(contents.credentials.size(), 1u);
    EXPECT_TRUE(contents.credentials[0].is_user_to_user);
    EXPECT_EQ(contents.credentials[0].cache_second_ticket, "the second ticket");
    EXPECT_EQ(serializeCredentialCache(contents), file);

    /// A credential we add does not change the entries that were there.
    contents.addOrReplace(makeCredential("u@R", "svc/other@R", 2000000000));
    const String rewritten = serializeCredentialCache(contents);
    EXPECT_EQ(rewritten.substr(0, file.size()), file);
    EXPECT_EQ(parseCredentialCache(rewritten).credentials.size(), 2u);
}

TEST(KerberosCredentialCache, AddOrReplaceRemovesDuplicates)
{
    /// MIT appends, so a cache may have several credentials with the same names.
    CredentialCacheContents contents;
    contents.default_principal = PrincipalName::parse("u@R");
    contents.credentials.push_back(makeCredential("u@R", "HTTP/host@R", 9000));
    contents.credentials.push_back(makeCredential("u@R", "krbtgt/R@R", 9000));
    contents.credentials.push_back(makeCredential("u@R", "HTTP/host@R", 8000));
    contents.addOrReplace(makeCredential("u@R", "HTTP/host@R", 5000));
    ASSERT_EQ(contents.credentials.size(), 2u);
    EXPECT_EQ(contents.credentials[0].end_time, 5000);
    EXPECT_EQ(contents.findCredential(PrincipalName::parse("HTTP/host@R"))->end_time, 5000);
}

TEST(KerberosCredentialCache, IsSkeyByteIsKeptAsRead)
{
    /// MIT keeps any nonzero `is_skey` byte, so a rewrite must not turn `0x02` into `0x01`.
    CredentialCacheContents contents;
    contents.default_principal = PrincipalName::parse("u@R");
    Credential user_to_user = makeCredential("u@R", "HTTP/host@R", 9000);
    user_to_user.is_user_to_user = true;
    contents.credentials.push_back(user_to_user);
    String file = serializeCredentialCache(contents);
    /// The last credential ends with the flags, the address and authorization data counts, the ticket and the empty
    /// second ticket, each with its length; `is_skey` is the byte before them.
    const size_t is_skey_offset = file.size() - (4 + 4 + 4 + 4 + user_to_user.ticket.size() + 4) - 1;
    ASSERT_EQ(file[is_skey_offset], '\x01');
    file[is_skey_offset] = '\x02';
    CredentialCacheContents parsed = parseCredentialCache(file);
    EXPECT_TRUE(parsed.credentials[0].is_user_to_user);
    EXPECT_EQ(serializeCredentialCache(parsed), file);
}

TEST(KerberosCredentialCache, OrdinaryTicketDoesNotTouchUserToUserEntry)
{
    CredentialCacheContents contents;
    contents.default_principal = PrincipalName::parse("u@R");
    Credential user_to_user = makeCredential("u@R", "HTTP/host@R", 9000);
    user_to_user.is_user_to_user = true;
    user_to_user.start_time = 8000;
    contents.credentials.push_back(user_to_user);

    /// An ordinary ticket issued earlier than the user to user one is stored next to it, not refused or replacing it.
    Credential ordinary = makeCredential("u@R", "HTTP/host@R", 7000);
    ordinary.start_time = 1000;
    EXPECT_TRUE(contents.addOrReplaceIfNotOlder(ordinary));
    contents.addOrReplace(ordinary);
    ASSERT_EQ(contents.credentials.size(), 2u);
    EXPECT_TRUE(contents.credentials[0].is_user_to_user);
    EXPECT_EQ(contents.credentials[0].end_time, 9000);
    EXPECT_FALSE(contents.credentials[1].is_user_to_user);

    /// An expired user to user ticket is not ours to remove either.
    contents.removeExpired(9500);
    ASSERT_EQ(contents.credentials.size(), 1u);
    EXPECT_TRUE(contents.credentials[0].is_user_to_user);
}

TEST(KerberosCredentialCache, RelativeLinksThroughDirectories)
{
    namespace fs = std::filesystem;
    fs::path directory = makeTestDirectory();
    fs::create_directories(directory / "real");
    fs::create_directories(directory / "hop");
    writeFile(directory / "real" / "cc", fromHex(MIT_CACHE_V4_HEX), 0600);
    /// Each relative target is resolved from the directory of its link: `link` to `hop/one`, which goes to `../real/cc`.
    fs::create_symlink("hop/one", directory / "link");
    fs::create_symlink("../real/cc", directory / "hop" / "one");
    String resolved = resolveSymbolicLinks((directory / "link").string());
    EXPECT_FALSE(fs::is_symlink(resolved));
    EXPECT_TRUE(fs::equivalent(resolved, directory / "real" / "cc"));
    ASSERT_TRUE(loadCredentialCache("FILE:" + (directory / "link").string()));
    fs::remove_all(directory);
}

namespace
{

String readWholeFile(const std::filesystem::path & path)
{
    std::ifstream in(path, std::ios::binary);
    return String(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
}

struct FileIdentity
{
    mode_t mode = 0;
    ino_t inode = 0;
};

FileIdentity identityOf(const String & path)
{
    struct stat file_stat;
    if (::stat(path.c_str(), &file_stat) != 0)
        throw std::runtime_error("stat failed");
    return {file_stat.st_mode & 07777, file_stat.st_ino};
}

/// The update of a service ticket store: one credential is added to the cache of the same principal.
void addServiceTicket(const String & path, const String & server)
{
    updateCredentialCache(
        path,
        [&](std::optional<CredentialCacheContents> & current)
        {
            return current->addOrReplaceIfNotOlder(makeCredential("alice@TEST.CLICKHOUSE.LOCAL", server, 2000000000));
        });
}

#if defined(OS_LINUX)

constexpr const char * ACCESS_ACL = "system.posix_acl_access";

/// The raw value of `system.posix_acl_access`: version 2, then tag, permissions and id of each entry, little endian.
String makeAccessAcl(UInt16 group_permissions, UInt32 named_user, UInt16 named_user_permissions, UInt16 mask_permissions)
{
    String value;
    auto append = [&](UInt32 number, size_t bytes)
    {
        for (size_t i = 0; i < bytes; ++i)
            value.push_back(static_cast<char>((number >> (8 * i)) & 0xFF));
    };
    constexpr UInt32 undefined_id = 0xFFFFFFFF;
    append(2, 4);
    for (const auto & [tag, permissions, id] : std::vector<std::tuple<UInt16, UInt16, UInt32>>{
             {0x01, 6, undefined_id}, {0x02, named_user_permissions, named_user}, {0x04, group_permissions, undefined_id},
             {0x10, mask_permissions, undefined_id}, {0x20, 0, undefined_id}})
    {
        append(tag, 2);
        append(permissions, 2);
        append(id, 4);
    }
    return value;
}

/// The access ACL of the file, `nullopt` if it has none.
std::optional<String> getAccessAcl(const String & path)
{
    char buffer[1024];
    ssize_t size = ::getxattr(path.c_str(), ACCESS_ACL, buffer, sizeof(buffer));
    if (size < 0 && errno == ENODATA)
        return std::nullopt;
    if (size < 0)
        throw std::runtime_error("getxattr failed");
    return String(buffer, static_cast<size_t>(size));
}

/// `user:nobody:r--`, `group::---`, `mask::r--`. False if the file system has no ACLs.
bool setNobodyAcl(const String & path)
{
    const String value = makeAccessAcl(0, 65534, 4, 4);
    if (::setxattr(path.c_str(), ACCESS_ACL, value.data(), value.size(), 0) == 0)
        return true;
    if (errno == ENOTSUP || errno == EOPNOTSUPP)
        return false;
    throw std::runtime_error("setxattr failed");
}

#endif

}

/// A service ticket store writes into the same file, as MIT `kvno` does: the inode, the mode and the ACL stay, and the
/// old bytes stay the prefix of the file.
TEST(KerberosCredentialCache, ServiceTicketStoreKeepsFile)
{
    std::filesystem::path directory = makeTestDirectory();
    const String path = (directory / "cc").string();
    /// Written by us: MIT puts the configuration entry between credentials, we write it first, so the first update
    /// of a file of MIT is a rewrite.
    const String original = serializeCredentialCache(parseCredentialCache(fromHex(MIT_CACHE_V4_HEX)));
    for (mode_t mode : {0640, 0600, 0644})
    {
        writeFile(path, original, mode);
        const FileIdentity before = identityOf(path);
        addServiceTicket(path, "svc/added@TEST.CLICKHOUSE.LOCAL");
        const FileIdentity after = identityOf(path);
        EXPECT_EQ(after.mode, mode) << mode;
        EXPECT_EQ(after.inode, before.inode) << mode;
        const String written = readWholeFile(path);
        EXPECT_GT(written.size(), original.size());
        EXPECT_EQ(written.substr(0, original.size()), original) << mode;
        EXPECT_NE(loadCredentialCache(path)->findCredential(PrincipalName::parse("svc/added@TEST.CLICKHOUSE.LOCAL")), nullptr);
    }

#if defined(OS_LINUX)
    writeFile(path, original, 0600);
    if (setNobodyAcl(path))
    {
        const std::optional<String> acl = getAccessAcl(path);
        ASSERT_TRUE(acl.has_value());
        /// The group bits of the mode are the mask of the ACL.
        EXPECT_EQ(identityOf(path).mode, 0640u);
        addServiceTicket(path, "svc/added@TEST.CLICKHOUSE.LOCAL");
        EXPECT_EQ(getAccessAcl(path), acl);
        EXPECT_EQ(identityOf(path).mode, 0640u);
    }
#endif
    std::filesystem::remove_all(directory);
}

/// A cache initialized for another principal is readable only by its owner, as after MIT `kinit`, which removes the file
/// and creates it with the mode `0600`, so that the ACL is gone too.
TEST(KerberosCredentialCache, ReinitializationForAnotherPrincipalResetsPermissions)
{
    std::filesystem::path directory = makeTestDirectory();
    const String path = (directory / "cc").string();
    const String original = fromHex(MIT_CACHE_V4_HEX);
    CredentialCacheContents other;
    other.default_principal = PrincipalName::parse("clickhouse@TEST.CLICKHOUSE.LOCAL");
    other.addOrReplace(makeCredential("clickhouse@TEST.CLICKHOUSE.LOCAL", "krbtgt/TEST.CLICKHOUSE.LOCAL@TEST.CLICKHOUSE.LOCAL", 2000000000));

    writeFile(path, original, 0640);
    storeCredentialCache(path, other);
    EXPECT_EQ(identityOf(path).mode, 0600u);
    expectEqual(*loadCredentialCache(path), other);

#if defined(OS_LINUX)
    writeFile(path, original, 0600);
    if (setNobodyAcl(path))
    {
        storeCredentialCache(path, other);
        EXPECT_EQ(identityOf(path).mode, 0600u);
        EXPECT_FALSE(getAccessAcl(path).has_value());
    }
#endif

    /// A store of a service ticket is not a re-initialization: the mode stays.
    ASSERT_EQ(::chmod(path.c_str(), 0640), 0);
    updateCredentialCache(path, [](std::optional<CredentialCacheContents> & current)
    {
        current->credentials.push_back(makeCredential("clickhouse@TEST.CLICKHOUSE.LOCAL", "svc/added@TEST.CLICKHOUSE.LOCAL", 2000000000));
        return true;
    });
    EXPECT_EQ(identityOf(path).mode, 0640u);
    std::filesystem::remove_all(directory);
}

/// A new cache is readable only by its owner, whatever the umask.
TEST(KerberosCredentialCache, NewCacheIsReadableOnlyByItsOwner)
{
    std::filesystem::path directory = makeTestDirectory();
    const String path = (directory / "cc").string();
    const mode_t old_umask = ::umask(0);
    SCOPE_EXIT({ ::umask(old_umask); });
    storeCredentialCache(path, parseCredentialCache(fromHex(MIT_CACHE_V4_HEX)));
    EXPECT_EQ(identityOf(path).mode, 0600u);
    std::filesystem::remove_all(directory);
}

/// A write that fails in the middle (here at the file size limit) puts the old bytes back.
TEST(KerberosCredentialCache, FailedInPlaceWriteRestoresTheOldBytes)
{
    std::filesystem::path directory = makeTestDirectory();
    const String path = (directory / "cc").string();
    const String original = fromHex(MIT_CACHE_V4_HEX);
    writeFile(path, original, 0640);
    const FileIdentity before = identityOf(path);

    /// A write beyond `RLIMIT_FSIZE` fails with `EFBIG` instead of raising `SIGXFSZ`.
    struct rlimit old_limit;
    ASSERT_EQ(::getrlimit(RLIMIT_FSIZE, &old_limit), 0);
    auto * old_handler = ::signal(SIGXFSZ, SIG_IGN);
    bool appended_failed = false;
    bool rewritten_failed = false;
    {
        SCOPE_EXIT({
            ::setrlimit(RLIMIT_FSIZE, &old_limit);
            ::signal(SIGXFSZ, old_handler);
        });
        struct rlimit limit = old_limit;
        limit.rlim_cur = original.size() + 10;
        if (0 == ::setrlimit(RLIMIT_FSIZE, &limit))
        {
            /// Appended: a new ticket. Rewritten: the second ticket gets longer, so the bytes after it move. It is a
            /// service ticket: a changed ticket granting ticket (the first one) would initialize a new file instead.
            try
            {
                addServiceTicket(path, "svc/added@TEST.CLICKHOUSE.LOCAL");
            }
            catch (const Exception &)
            {
                appended_failed = true;
            }
            try
            {
                updateCredentialCache(
                    path,
                    [](std::optional<CredentialCacheContents> & current)
                    {
                        current->credentials[1].ticket += String(100, 'x');
                        return true;
                    });
            }
            catch (const Exception &)
            {
                rewritten_failed = true;
            }
        }
    }
    EXPECT_TRUE(appended_failed);
    EXPECT_TRUE(rewritten_failed);
    EXPECT_EQ(readWholeFile(path), original);
    EXPECT_EQ(identityOf(path).inode, before.inode);
    EXPECT_EQ(identityOf(path).mode, 0640u);
    std::filesystem::remove_all(directory);
}

/// A reader that opened the cache of one principal and keeps the descriptor never sees the tickets of the principal
/// that the cache is initialized for next: the new cache is a new file, as after MIT `kinit`.
TEST(KerberosCredentialCache, ReinitializationDoesNotWriteIntoTheOldFile)
{
    std::filesystem::path directory = makeTestDirectory();
    const String path = (directory / "cc").string();
    const String original = fromHex(MIT_CACHE_V4_HEX);
    writeFile(path, original, 0640);
#if defined(OS_LINUX)
    const bool has_acl = setNobodyAcl(path);
#endif
    const FileIdentity before = identityOf(path);
    const int reader = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    ASSERT_GE(reader, 0);
    SCOPE_EXIT({ ::close(reader); });

    const String bob = "bob@TEST.CLICKHOUSE.LOCAL";
    updateCredentialCache(
        path,
        [&](std::optional<CredentialCacheContents> & current)
        {
            current.emplace();
            current->default_principal = PrincipalName::parse(bob);
            current->addOrReplace(makeCredential(bob, "krbtgt/TEST.CLICKHOUSE.LOCAL@TEST.CLICKHOUSE.LOCAL", 2000000000));
            return true;
        });

    String through_old(original.size() * 2, '\0');
    const ssize_t size = ::pread(reader, through_old.data(), through_old.size(), 0);
    ASSERT_GE(size, 0);
    through_old.resize(static_cast<size_t>(size));
    EXPECT_EQ(through_old, original);
    EXPECT_EQ(through_old.find("bob"), String::npos);

    const FileIdentity after = identityOf(path);
    EXPECT_NE(after.inode, before.inode);
    EXPECT_EQ(after.mode, 0600u);
#if defined(OS_LINUX)
    if (has_acl)
        EXPECT_FALSE(getAccessAcl(path).has_value());
#endif
    EXPECT_EQ(loadCredentialCache(path)->default_principal.toString(), bob);
    /// Nothing but the cache is left in the directory.
    EXPECT_EQ(countFiles(directory), 1u);

    /// A later update of the same principal writes into the new file.
    addServiceTicket(path, "svc/added@TEST.CLICKHOUSE.LOCAL");
    EXPECT_EQ(identityOf(path).inode, after.inode);
    std::filesystem::remove_all(directory);
}

namespace
{

constexpr const char * ALICE = "alice@TEST.CLICKHOUSE.LOCAL";
constexpr const char * HOME_TICKET_GRANTING_SERVICE = "krbtgt/TEST.CLICKHOUSE.LOCAL@TEST.CLICKHOUSE.LOCAL";

/// The update of a keytab login of `kerberosInit`: the new ticket granting ticket replaces the old one, the other
/// entries are passed on.
void storeNewTicketGrantingTicket(const String & name, const Credential & ticket_granting_ticket)
{
    updateCredentialCache(
        name,
        [&](std::optional<CredentialCacheContents> & current)
        {
            if (!current)
            {
                current.emplace();
                current->default_principal = PrincipalName::parse(ALICE);
            }
            current->addOrReplace(ticket_granting_ticket);
            return true;
        });
}

String readThroughDescriptor(int fd)
{
    String result(1 << 20, '\0');
    const ssize_t size = ::pread(fd, result.data(), result.size(), 0);
    if (size < 0)
        throw std::runtime_error("pread failed");
    result.resize(static_cast<size_t>(size));
    return result;
}

}

/// A process that opened the cache when it held only a service ticket and was readable keeps its descriptor after the
/// mode is tightened. A keytab login initializes the cache, as `kinit` of MIT does: a new file with the mode `0600`, so
/// the old descriptor never sees the new ticket granting ticket, and nothing of the old cache is kept.
TEST(KerberosCredentialCache, LoginWritesANewFileThatOldReadersDoNotSee)
{
    std::filesystem::path directory = makeTestDirectory();
    const String path = (directory / "cc").string();
    CredentialCacheContents service_only;
    service_only.default_principal = PrincipalName::parse(ALICE);
    service_only.addOrReplace(makeCredential(ALICE, "svc/host@TEST.CLICKHOUSE.LOCAL", 2000000000));
    const String original = serializeCredentialCache(service_only);
    writeFile(path, original, 0644);
    const int reader = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    ASSERT_GE(reader, 0);
    SCOPE_EXIT({ ::close(reader); });
    ASSERT_EQ(::chmod(path.c_str(), 0600), 0);
    const FileIdentity before = identityOf(path);

    Credential ticket_granting_ticket = makeCredential(ALICE, HOME_TICKET_GRANTING_SERVICE, 2000000000);
    ticket_granting_ticket.session_key.value = String(32, 's');
    storeNewTicketGrantingTicket(path, ticket_granting_ticket);

    EXPECT_EQ(readThroughDescriptor(reader), original);
    const FileIdentity after = identityOf(path);
    EXPECT_NE(after.inode, before.inode);
    EXPECT_EQ(after.mode, 0600u);
    CredentialCacheContents expected;
    expected.default_principal = PrincipalName::parse(ALICE);
    expected.addOrReplace(ticket_granting_ticket);
    expectEqual(*loadCredentialCache(path), expected);
    EXPECT_EQ(countFiles(directory), 1u);

    /// A service ticket stored next is appended to the new file.
    addServiceTicket(path, "svc/added@TEST.CLICKHOUSE.LOCAL");
    EXPECT_EQ(identityOf(path).inode, after.inode);
    std::filesystem::remove_all(directory);
}

/// A renewal of MIT `kinit -R` initializes the cache as well: the header fields, the configuration entries and the
/// service tickets of the old cache are gone, the new file has only the new ticket granting ticket.
TEST(KerberosCredentialCache, RenewalInitializesTheCache)
{
    std::filesystem::path directory = makeTestDirectory();
    const String path = (directory / "cc").string();
    const String original = fromHex(MIT_CACHE_V4_SMALL_HEX);
    const CredentialCacheContents parsed = parseCredentialCache(original);
    ASSERT_FALSE(parsed.header_fields.empty());
    ASSERT_FALSE(parsed.configuration_entries.empty());
    const Credential * old_ticket_granting_ticket = parsed.findTicketGrantingTicket();
    ASSERT_NE(old_ticket_granting_ticket, nullptr);
    writeFile(path, original, 0640);
    addServiceTicket(path, "svc/added@TEST.CLICKHOUSE.LOCAL");
    const FileIdentity before = identityOf(path);
    const int reader = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    ASSERT_GE(reader, 0);
    SCOPE_EXIT({ ::close(reader); });
    const String before_renewal = readWholeFile(path);

    Credential renewed = *old_ticket_granting_ticket;
    renewed.start_time += 100;
    renewed.end_time += 100;
    updateCredentialCache(path, [&](std::optional<CredentialCacheContents> & current) { return current->addOrReplaceIfNotOlder(renewed); });

    EXPECT_EQ(readThroughDescriptor(reader), before_renewal);
    EXPECT_NE(identityOf(path).inode, before.inode);
    EXPECT_EQ(identityOf(path).mode, 0600u);
    const auto loaded = loadCredentialCache(path);
    ASSERT_TRUE(loaded.has_value());
    EXPECT_TRUE(loaded->header_fields.empty());
    EXPECT_TRUE(loaded->configuration_entries.empty());
    ASSERT_EQ(loaded->credentials.size(), 1u);
    expectEqual(loaded->credentials[0], renewed);

    /// The same ticket granting ticket again is not an initialization: the file and its mode stay.
    ASSERT_EQ(::chmod(path.c_str(), 0640), 0);
    const FileIdentity renewed_file = identityOf(path);
    updateCredentialCache(path, [&](std::optional<CredentialCacheContents> & current) { return current->addOrReplaceIfNotOlder(renewed); });
    EXPECT_EQ(identityOf(path).inode, renewed_file.inode);
    EXPECT_EQ(identityOf(path).mode, 0640u);
    std::filesystem::remove_all(directory);
}

/// The rule is the same for caches in memory: a login keeps nothing of the old cache. `storeCredentialCache` writes all
/// the contents it is given.
TEST(KerberosCredentialCache, InitializationInMemoryAndWholeReplacement)
{
    CredentialCacheContents service_only;
    service_only.default_principal = PrincipalName::parse(ALICE);
    service_only.addOrReplace(makeCredential(ALICE, "svc/host@TEST.CLICKHOUSE.LOCAL", 2000000000));
    const Credential ticket_granting_ticket = makeCredential(ALICE, HOME_TICKET_GRANTING_SERVICE, 2000000000);

    const String memory_name = "MEMORY:initialization_in_memory_test";
    storeCredentialCache(memory_name, service_only);
    storeNewTicketGrantingTicket(memory_name, ticket_granting_ticket);
    const auto in_memory = loadCredentialCache(memory_name);
    ASSERT_TRUE(in_memory.has_value());
    ASSERT_EQ(in_memory->credentials.size(), 1u);
    expectEqual(in_memory->credentials[0], ticket_granting_ticket);

    std::filesystem::path directory = makeTestDirectory();
    const String path = (directory / "cc").string();
    for (const String & name : {memory_name, path})
    {
        storeCredentialCache(name, service_only);
        CredentialCacheContents whole = service_only;
        whole.addOrReplace(ticket_granting_ticket);
        storeCredentialCache(name, whole);
        expectEqual(*loadCredentialCache(name), whole);
    }
    EXPECT_EQ(identityOf(path).mode, 0600u);
    std::filesystem::remove_all(directory);
}

/// A local user who may read a group readable cache and keeps a shared lock on it, or a stuck `kinit` that keeps the
/// exclusive lock, makes our writer or reader fail at the deadline with `KERBEROS_ERROR` instead of blocking it.
TEST(KerberosCredentialCache, LockWaitEndsAtTheDeadline)
{
    if (!hasOpenFileDescriptionLocks())
        GTEST_SKIP() << "a POSIX lock of this process does not conflict with our own lock";
    std::filesystem::path directory = makeTestDirectory();
    const String path = (directory / "cc").string();
    const String original = fromHex(MIT_CACHE_V4_HEX);
    writeFile(path, original, 0640);
    setFileLockTimeoutForTesting(std::chrono::milliseconds(300));
    SCOPE_EXIT({ setFileLockTimeoutForTesting(DEFAULT_FILE_LOCK_TIMEOUT); });

    auto expect_timeout = [&](const std::function<void()> & action)
    {
        const auto start = std::chrono::steady_clock::now();
        try
        {
            action();
            ADD_FAILURE() << "no timeout";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::KERBEROS_ERROR) << e.message();
            EXPECT_NE(e.message().find("Timeout waiting for the lock of the credential cache file " + path), String::npos)
                << e.message();
        }
        const auto waited = std::chrono::steady_clock::now() - start;
        EXPECT_GE(waited, std::chrono::milliseconds(250));
        EXPECT_LT(waited, std::chrono::seconds(5));
    };

    for (short held : {static_cast<short>(F_RDLCK), static_cast<short>(F_WRLCK)})
    {
        /// Another open file description, so its lock conflicts with ours as the lock of another process would.
        const int holder = ::open(path.c_str(), held == F_RDLCK ? O_RDONLY | O_CLOEXEC : O_RDWR | O_CLOEXEC);
        ASSERT_GE(holder, 0);
        SCOPE_EXIT({ ::close(holder); });
        lockWholeFile(holder, held, path, "credential cache file");
        expect_timeout([&] { addServiceTicket(path, "svc/added@TEST.CLICKHOUSE.LOCAL"); });
        if (held == F_RDLCK)
            EXPECT_TRUE(loadCredentialCache(path).has_value());
        else
            expect_timeout([&] { loadCredentialCache(path); });
    }
    EXPECT_EQ(readWholeFile(path), original);
    addServiceTicket(path, "svc/added@TEST.CLICKHOUSE.LOCAL");
    EXPECT_NE(loadCredentialCache(path)->findCredential(PrincipalName::parse("svc/added@TEST.CLICKHOUSE.LOCAL")), nullptr);
    std::filesystem::remove_all(directory);
}

/// The mutex of this process for a file is waited for until the deadline too, and a waiter that gives up leaves the
/// mutex usable.
TEST(KerberosCredentialCache, InProcessLockWaitEndsAtTheDeadline)
{
    std::filesystem::path directory = makeTestDirectory();
    const String path = (directory / "cc").string();
    auto try_lock_in_another_thread = [&]
    {
        return std::async(std::launch::async, [&]
        {
            InProcessFileLock lock(path, std::chrono::steady_clock::now() + std::chrono::milliseconds(200));
        });
    };
    {
        InProcessFileLock held(path);
        auto waiter = try_lock_in_another_thread();
        try
        {
            waiter.get();
            ADD_FAILURE() << "no timeout";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::KERBEROS_ERROR);
            EXPECT_NE(e.message().find("Timeout waiting for the lock of the file " + path), String::npos) << e.message();
        }
    }
    EXPECT_NO_THROW(try_lock_in_another_thread().get());
    std::filesystem::remove_all(directory);
}

/// An existing file without a cache (empty after a rewrite that crashed) may be readable by others: the cache is
/// initialized on a new file with the mode `0600`, as for another principal.
TEST(KerberosCredentialCache, EmptyFileIsInitializedOnANewFile)
{
    std::filesystem::path directory = makeTestDirectory();
    const String path = (directory / "cc").string();
    writeFile(path, "", 0640);
#if defined(OS_LINUX)
    const bool has_acl = setNobodyAcl(path);
#endif
    const FileIdentity before = identityOf(path);
    const int reader = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    ASSERT_GE(reader, 0);
    SCOPE_EXIT({ ::close(reader); });

    storeCredentialCache(path, parseCredentialCache(fromHex(MIT_CACHE_V4_HEX)));

    struct stat old_file;
    ASSERT_EQ(::fstat(reader, &old_file), 0);
    EXPECT_EQ(old_file.st_size, 0);
    const FileIdentity after = identityOf(path);
    EXPECT_NE(after.inode, before.inode);
    EXPECT_EQ(after.mode, 0600u);
#if defined(OS_LINUX)
    if (has_acl)
        EXPECT_FALSE(getAccessAcl(path).has_value());
#endif
    EXPECT_TRUE(loadCredentialCache(path).has_value());
    EXPECT_EQ(countFiles(directory), 1u);
    std::filesystem::remove_all(directory);
}

/// The directory is opened for its sync before the new file is published: in a directory that can be written and
/// searched but not read, the re-initialization fails and the old cache stays.
TEST(KerberosCredentialCache, ReinitializationFailsBeforePublishingInAnUnreadableDirectory)
{
    if (::geteuid() == 0)
        GTEST_SKIP() << "root ignores directory permissions";
    namespace fs = std::filesystem;
    fs::path directory = makeTestDirectory();
    fs::create_directories(directory / "sub");
    const String path = (directory / "sub" / "cc").string();
    const String original = fromHex(MIT_CACHE_V4_HEX);
    writeFile(path, original, 0600);
    CredentialCacheContents other;
    other.default_principal = PrincipalName::parse("bob@TEST.CLICKHOUSE.LOCAL");
    other.addOrReplace(makeCredential("bob@TEST.CLICKHOUSE.LOCAL", "krbtgt/TEST.CLICKHOUSE.LOCAL@TEST.CLICKHOUSE.LOCAL", 2000000000));

    fs::permissions(directory / "sub", fs::perms::owner_write | fs::perms::owner_exec);
    bool thrown = false;
    try
    {
        storeCredentialCache(path, other);
    }
    catch (const Exception &)
    {
        thrown = true;
    }
    fs::permissions(directory / "sub", fs::perms::owner_all);
    EXPECT_TRUE(thrown);
    EXPECT_EQ(readWholeFile(path), original);
    EXPECT_EQ(countFiles(directory / "sub"), 1u);
    fs::remove_all(directory);
}

/// MIT `krb5_cc_default_name` uses a `KRB5CCNAME` that is set but empty, which then fails: falling through to the next
/// source would pick another cache, and so maybe another identity.
TEST(KerberosCredentialCache, EmptySelectedNameIsAnError)
{
    auto with_default = Config::parse("[libdefaults]\n default_ccache_name = FILE:/tmp/configured\n");
    auto empty_default = Config::parse("[libdefaults]\n default_ccache_name = \"\"\n");
    auto without_default = Config::parse("[libdefaults]\n");
    {
        EnvironmentGuard guard("KRB5CCNAME", "");
        EXPECT_THROW(resolveCredentialCacheName("", *with_default), Exception);
        EXPECT_THROW(resolveCredentialCacheName("", *without_default), Exception);
        EXPECT_THROW(resolveCredentialCacheName("", ""), Exception);
        /// An explicit name has priority.
        EXPECT_EQ(resolveCredentialCacheName("FILE:/tmp/explicit", *with_default), "FILE:/tmp/explicit");
    }
    EnvironmentGuard guard("KRB5CCNAME", nullptr);
    EXPECT_EQ(resolveCredentialCacheName("", *with_default), "FILE:/tmp/configured");
    EXPECT_EQ(resolveCredentialCacheName("", *without_default), "FILE:/tmp/krb5cc_" + std::to_string(::getuid()));
    try
    {
        resolveCredentialCacheName("", *empty_default);
        ADD_FAILURE() << "no exception";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::KERBEROS_ERROR);
        EXPECT_NE(e.message().find("default_ccache_name"), String::npos) << e.message();
    }
}

/// The private caches of keytab logins are reachable only through names that the code made, never through a name of
/// the configuration, the environment or `krb5.conf`.
TEST(KerberosCredentialCache, KeytabLoginCacheIsNotReachableFromUserFacingNames)
{
    const String login_cache = String(KEYTAB_LOGIN_CACHE_PREFIX) + "616c696365";
    EXPECT_TRUE(isKeytabLoginCacheName(login_cache));
    EXPECT_FALSE(isKeytabLoginCacheName("MEMORY:other"));
    auto refers_to_login = Config::parse("[libdefaults]\n default_ccache_name = " + login_cache + "\n");
    auto plain = Config::parse("[libdefaults]\n");
    {
        EnvironmentGuard guard("KRB5CCNAME", nullptr);
        EXPECT_THROW(resolveCredentialCacheName(login_cache, *plain), Exception);
        EXPECT_THROW(resolveCredentialCacheName(login_cache, ""), Exception);
        EXPECT_THROW(resolveCredentialCacheName("", login_cache), Exception);
        EXPECT_THROW(resolveCredentialCacheName("", *refers_to_login), Exception);
        EXPECT_THROW(resolveCredentialCacheName("", *refers_to_login, KeytabLoginCache::ALLOW), Exception);
        EXPECT_EQ(resolveCredentialCacheName(login_cache, *plain, KeytabLoginCache::ALLOW), login_cache);
    }
    EnvironmentGuard guard("KRB5CCNAME", login_cache.c_str());
    try
    {
        resolveCredentialCacheName("", *plain, KeytabLoginCache::ALLOW);
        ADD_FAILURE() << "no exception";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::KERBEROS_ERROR);
        EXPECT_NE(e.message().find("KRB5CCNAME"), String::npos) << e.message();
    }
}

/// A store only appends, as MIT `fcc_store` does: the old bytes stay as they are, also the configuration entries of
/// MIT, the version 3 layout and expired tickets, so that a kill in the middle can never destroy the cache.
TEST(KerberosCredentialCache, StoreOnlyAppendsInTheVersionOfTheFile)
{
    std::filesystem::path directory = makeTestDirectory();
    for (std::string_view hex : {MIT_CACHE_V4_HEX, MIT_CACHE_V3_HEX})
    {
        const String path = (directory / "cc").string();
        const String original = fromHex(hex);
        writeFile(path, original, 0640);
        const FileIdentity before = identityOf(path);
        const auto old_contents = parseCredentialCache(original);
        const String client = old_contents.default_principal.toString();
        Credential added = makeCredential(client, "svc/added@TEST.CLICKHOUSE.LOCAL", 2000000000);
        /// The update also removes and replaces entries, which a store does not write.
        updateCredentialCache(path, [&](std::optional<CredentialCacheContents> & current)
        {
            current->credentials.erase(current->credentials.begin() + 1);
            current->configuration_entries.clear();
            current->removeExpired(std::numeric_limits<Int32>::max());
            current->credentials.push_back(added);
            return true;
        });
        const String written = readWholeFile(path);
        ASSERT_GT(written.size(), original.size());
        EXPECT_EQ(written.substr(0, original.size()), original);
        EXPECT_EQ(written[1], original[1]);
        EXPECT_EQ(identityOf(path).inode, before.inode);
        EXPECT_EQ(identityOf(path).mode, 0640u);
        const auto loaded = parseCredentialCache(written);
        ASSERT_EQ(loaded.credentials.size(), old_contents.credentials.size() + 1);
        expectEqual(loaded.credentials.back(), added);
        EXPECT_EQ(loaded.configuration_entries.size(), old_contents.configuration_entries.size());

        /// Nothing added: nothing written.
        updateCredentialCache(path, [&](std::optional<CredentialCacheContents> & current)
        {
            current->credentials.clear();
            current->credentials.push_back(added);
            return true;
        });
        EXPECT_EQ(readWholeFile(path), written);
    }
    std::filesystem::remove_all(directory);
}

/// A store of a service ticket into a cache that is gone or empty touches nothing: no placeholder is created, so it
/// can never remove a cache that MIT `kinit` publishes at the path meanwhile.
TEST(KerberosCredentialCache, AppendToAMissingCacheTouchesNothing)
{
    std::filesystem::path directory = makeTestDirectory();
    const String path = (directory / "cc").string();
    auto append_one = [](const CredentialCacheContents &)
    {
        return VectorWithMemoryTracking<Credential>{makeCredential(ALICE, "svc/added@TEST.CLICKHOUSE.LOCAL", 2000000000)};
    };
    EXPECT_FALSE(appendToCredentialCache(path, append_one));
    EXPECT_FALSE(appendToCredentialCache("FILE:" + path, append_one));
    EXPECT_EQ(countFiles(directory), 0u);

    writeFile(path, "", 0600);
    const FileIdentity empty = identityOf(path);
    EXPECT_FALSE(appendToCredentialCache(path, append_one));
    EXPECT_EQ(identityOf(path).inode, empty.inode);
    EXPECT_EQ(readWholeFile(path), "");
    EXPECT_EQ(countFiles(directory), 1u);

    EXPECT_FALSE(appendToCredentialCache("MEMORY:append_to_missing_test", append_one));
    EXPECT_FALSE(loadCredentialCache("MEMORY:append_to_missing_test").has_value());

    /// An existing cache gets the ticket appended.
    const String original = fromHex(MIT_CACHE_V4_HEX);
    writeFile(path, original, 0640);
    auto append_for_principal = [](const CredentialCacheContents & contents)
    {
        return VectorWithMemoryTracking<Credential>{
            makeCredential(contents.default_principal.toString(), "svc/added@TEST.CLICKHOUSE.LOCAL", 2000000000)};
    };
    EXPECT_TRUE(appendToCredentialCache(path, append_for_principal));
    EXPECT_EQ(readWholeFile(path).substr(0, original.size()), original);
    EXPECT_NE(loadCredentialCache(path)->findCredential(PrincipalName::parse("svc/added@TEST.CLICKHOUSE.LOCAL")), nullptr);
    std::filesystem::remove_all(directory);
}

/// The entry limit of an append counts the entries of the file as the reader does, also the configuration entries of
/// the version 3 that the parser drops: else the append would make the cache unreadable.
TEST(KerberosCredentialCache, AppendCountsTheEntriesOfTheFile)
{
    constexpr size_t max_entries = 65536;
    std::filesystem::path directory = makeTestDirectory();
    const String path = (directory / "cc").string();
    const String original = fromHex(MIT_CACHE_V3_HEX);
    writeFile(path, original, 0600);
    const auto parsed = parseCredentialCache(original);
    /// The sample has one configuration entry, which the parser of the version 3 drops.
    const size_t entries_in_file = parsed.credentials.size() + 1;
    const String client = parsed.default_principal.toString();
    auto append = [&](size_t count)
    {
        return appendToCredentialCache(path, [&](const CredentialCacheContents &)
        {
            VectorWithMemoryTracking<Credential> credentials;
            for (size_t i = 0; i < count; ++i)
                credentials.push_back(makeCredential(client, "svc/s" + std::to_string(i) + "@TEST.CLICKHOUSE.LOCAL", 2000000000));
            return credentials;
        });
    };
    EXPECT_TRUE(append(max_entries - entries_in_file));
    const String full = readWholeFile(path);
    EXPECT_EQ(loadCredentialCache(path)->credentials.size(), max_entries - 1);
    EXPECT_THROW(append(1), Exception);
    EXPECT_EQ(readWholeFile(path), full);
    EXPECT_TRUE(loadCredentialCache(path).has_value());
    std::filesystem::remove_all(directory);
}

/// A cache in memory does not grow with every store: expired tickets and older entries of the same names go.
TEST(KerberosCredentialCache, AppendInMemoryDropsExpiredAndOlderEntries)
{
    const String name = "MEMORY:append_in_memory_test";
    CredentialCacheContents contents;
    contents.default_principal = PrincipalName::parse(ALICE);
    contents.addOrReplace(makeCredential(ALICE, HOME_TICKET_GRANTING_SERVICE, 2000000000));
    contents.credentials.push_back(makeCredential(ALICE, "svc/expired@TEST.CLICKHOUSE.LOCAL", 1500));
    contents.credentials.push_back(makeCredential(ALICE, "svc/host@TEST.CLICKHOUSE.LOCAL", 2000000000));
    Credential user_to_user = makeCredential(ALICE, "svc/host@TEST.CLICKHOUSE.LOCAL", 1500);
    user_to_user.is_user_to_user = true;
    contents.credentials.push_back(user_to_user);
    storeCredentialCache(name, contents);

    Credential newer = makeCredential(ALICE, "svc/host@TEST.CLICKHOUSE.LOCAL", 2000000000);
    newer.start_time = 2000;
    newer.session_key.value = String(32, 'n');
    EXPECT_TRUE(appendToCredentialCache(name, [&](const CredentialCacheContents &) { return VectorWithMemoryTracking<Credential>{newer}; }));
    const auto loaded = loadCredentialCache(name);
    ASSERT_TRUE(loaded.has_value());
    ASSERT_EQ(loaded->credentials.size(), 3u);
    EXPECT_TRUE(loaded->credentials[0].server.isTicketGrantingService());
    EXPECT_TRUE(loaded->credentials[1].is_user_to_user);
    expectEqual(loaded->credentials[2], newer);
}

namespace
{

/// What MIT `kinit` does to the path without waiting for our lock: a new cache of alice with one service ticket, renamed
/// over the path. Returns the bytes it published.
String publishLikeKinit(const std::filesystem::path & directory, const String & path, const String & service)
{
    CredentialCacheContents fresh;
    fresh.default_principal = PrincipalName::parse(ALICE);
    fresh.credentials.push_back(makeCredential(ALICE, HOME_TICKET_GRANTING_SERVICE, 2000000000));
    fresh.credentials.push_back(makeCredential(ALICE, service, 2000000000));
    const String bytes = serializeCredentialCache(fresh);
    const std::filesystem::path published = directory / "published_by_kinit";
    writeFile(published, bytes, 0600);
    std::filesystem::rename(published, path);
    return bytes;
}

CredentialCacheContents makeCacheOfAlice()
{
    CredentialCacheContents contents;
    contents.default_principal = PrincipalName::parse(ALICE);
    contents.credentials.push_back(makeCredential(ALICE, HOME_TICKET_GRANTING_SERVICE, 2000000000));
    return contents;
}

}

/// The callback of an append runs under the lock, between the read and the write, where MIT `kinit` can replace or
/// remove the file without waiting for the lock. The append then goes to the new file, judged on its contents, and a
/// removed cache is not created again.
TEST(KerberosCredentialCache, AppendFollowsTheCacheThatKinitPublishedMeanwhile)
{
    std::filesystem::path directory = makeTestDirectory();
    const String path = (directory / "cc").string();
    const String original = serializeCredentialCache(makeCacheOfAlice());
    writeFile(path, original, 0600);
    const Credential added = makeCredential(ALICE, "svc/added@TEST.CLICKHOUSE.LOCAL", 2000000000);
    const PrincipalName fresh_service = PrincipalName::parse("svc/fresh@TEST.CLICKHOUSE.LOCAL");

    size_t calls = 0;
    String published;
    EXPECT_TRUE(appendToCredentialCache(path, [&](const CredentialCacheContents & contents)
    {
        ++calls;
        if (1 == calls)
            published = publishLikeKinit(directory, path, fresh_service.toString());
        else
            EXPECT_NE(contents.findCredential(fresh_service), nullptr);
        return VectorWithMemoryTracking<Credential>{added};
    }));
    EXPECT_EQ(calls, 2u);
    const String written = readWholeFile(path);
    ASSERT_GT(written.size(), published.size());
    EXPECT_EQ(written.substr(0, published.size()), published);
    const auto loaded = parseCredentialCache(written);
    ASSERT_EQ(loaded.credentials.size(), 3u);
    expectEqual(loaded.credentials.back(), added);
    EXPECT_EQ(countFiles(directory), 1u);

    /// `kdestroy` in the same window: nothing is appended anywhere and the path stays missing.
    calls = 0;
    EXPECT_FALSE(appendToCredentialCache(path, [&](const CredentialCacheContents &)
    {
        ++calls;
        std::filesystem::remove(path);
        return VectorWithMemoryTracking<Credential>{added};
    }));
    EXPECT_EQ(calls, 1u);
    EXPECT_FALSE(std::filesystem::exists(path));
    EXPECT_EQ(countFiles(directory), 0u);
    std::filesystem::remove_all(directory);
}

/// The same window for an initialization: the new file is not renamed over a cache that `kinit` published meanwhile
/// without our update having seen it; the update runs again on the published cache.
TEST(KerberosCredentialCache, InitializationRunsAgainOnTheCacheThatKinitPublishedMeanwhile)
{
    std::filesystem::path directory = makeTestDirectory();
    const String path = (directory / "cc").string();
    writeFile(path, serializeCredentialCache(makeCacheOfAlice()), 0600);
    const PrincipalName fresh_service = PrincipalName::parse("svc/fresh@TEST.CLICKHOUSE.LOCAL");
    Credential new_ticket_granting_ticket = makeCredential(ALICE, HOME_TICKET_GRANTING_SERVICE, 2000000000);
    new_ticket_granting_ticket.start_time = 2000;
    new_ticket_granting_ticket.session_key.value = String(32, 'n');

    size_t calls = 0;
    bool saw_published = false;
    updateCredentialCache(path, [&](std::optional<CredentialCacheContents> & current)
    {
        ++calls;
        if (1 == calls)
            publishLikeKinit(directory, path, fresh_service.toString());
        else
            saw_published = current && current->findCredential(fresh_service) != nullptr;
        current->addOrReplace(new_ticket_granting_ticket);
        return true;
    });
    EXPECT_EQ(calls, 2u);
    EXPECT_TRUE(saw_published);
    const auto loaded = loadCredentialCache(path);
    ASSERT_TRUE(loaded.has_value());
    ASSERT_EQ(loaded->credentials.size(), 1u);
    expectEqual(loaded->credentials.front(), new_ticket_granting_ticket);
    EXPECT_EQ(countFiles(directory), 1u);
    std::filesystem::remove_all(directory);
}

/// An append to a cache in memory that the entry limit refuses leaves the cache as it was: the older ticket that the
/// new one would have replaced stays.
TEST(KerberosCredentialCache, RefusedAppendInMemoryKeepsTheCache)
{
    constexpr size_t max_entries = 65536;
    const String name = "MEMORY:refused_append_in_memory_test";
    CredentialCacheContents contents = makeCacheOfAlice();
    contents.credentials.push_back(makeCredential(ALICE, "svc/host@TEST.CLICKHOUSE.LOCAL", 2000000000));
    for (size_t i = contents.credentials.size(); i < max_entries; ++i)
        contents.credentials.push_back(makeCredential(ALICE, "svc/s" + std::to_string(i) + "@TEST.CLICKHOUSE.LOCAL", 2000000000));
    storeCredentialCache(name, contents);

    Credential newer = makeCredential(ALICE, "svc/host@TEST.CLICKHOUSE.LOCAL", 2000000000);
    newer.start_time = 2000;
    const Credential other = makeCredential(ALICE, "svc/other@TEST.CLICKHOUSE.LOCAL", 2000000000);
    EXPECT_THROW(
        appendToCredentialCache(name, [&](const CredentialCacheContents &) { return VectorWithMemoryTracking<Credential>{newer, other}; }),
        Exception);
    const auto loaded = loadCredentialCache(name);
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(loaded->credentials.size(), max_entries);
    EXPECT_NE(loaded->findCredential(PrincipalName::parse("svc/host@TEST.CLICKHOUSE.LOCAL")), nullptr);
}

/// A renewal of a full cache compares its entries with the old ones once each, not with every old entry: 65536 entries
/// took 11 seconds (release build) under the mutex of the cache, which every connection of the principal waits for.
TEST(KerberosCredentialCache, InitializationOfAFullCacheIsNotQuadratic)
{
    constexpr size_t max_entries = 65536;
    const String name = "MEMORY:initialization_of_a_full_cache_test";
    CredentialCacheContents contents = makeCacheOfAlice();
    for (size_t i = contents.credentials.size(); i < max_entries; ++i)
        contents.credentials.push_back(makeCredential(ALICE, "svc/s" + std::to_string(i) + "@TEST.CLICKHOUSE.LOCAL", 2000000000));
    storeCredentialCache(name, contents);

    Credential renewed = makeCredential(ALICE, HOME_TICKET_GRANTING_SERVICE, 2000000000);
    renewed.start_time = 2000;
    Stopwatch watch;
    updateCredentialCache(name, [&](std::optional<CredentialCacheContents> & current)
    {
        current->addOrReplace(renewed);
        return true;
    });
    EXPECT_LT(watch.elapsedSeconds(), 5.0);
    const auto loaded = loadCredentialCache(name);
    ASSERT_TRUE(loaded.has_value());
    ASSERT_EQ(loaded->credentials.size(), 1u);
    expectEqual(loaded->credentials.front(), renewed);
}
