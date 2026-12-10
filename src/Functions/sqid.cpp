#include <Columns/ColumnArray.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Common/StringUtils.h>
#include <base/arithmeticOverflow.h>

#include <algorithm>
#include <array>
#include <span>
#include <vector>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

/// Implementation of https://sqids.org with the default alphabet, no minimum length and the default blocklist.
namespace
{

namespace Sqids
{

constexpr size_t ALPHABET_SIZE = 62;
using Alphabet = std::array<char, ALPHABET_SIZE>;

/// Deterministic shuffle defined by the Sqids spec.
constexpr void shuffle(Alphabet & alphabet)
{
    for (size_t i = 0, j = ALPHABET_SIZE - 1; j > 0; ++i, --j)
        std::swap(alphabet[i], alphabet[(i * j + alphabet[i] + alphabet[j]) % ALPHABET_SIZE]);
}

constexpr Alphabet SHUFFLED_ALPHABET = []
{
    constexpr std::string_view default_alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    Alphabet alphabet;
    std::copy(default_alphabet.begin(), default_alphabet.end(), alphabet.begin());
    shuffle(alphabet);
    return alphabet;
}();

constexpr UInt8 NOT_IN_ALPHABET = 0xFF;

constexpr std::array<UInt8, 256> POSITION_IN_SHUFFLED_ALPHABET = []
{
    std::array<UInt8, 256> positions;
    positions.fill(NOT_IN_ALPHABET);
    for (size_t i = 0; i < ALPHABET_SIZE; ++i)
        positions[static_cast<UInt8>(SHUFFLED_ALPHABET[i])] = static_cast<UInt8>(i);
    return positions;
}();

/// The shuffled alphabet rotated left by `offset` and reversed.
Alphabet arrangeAlphabet(size_t offset)
{
    Alphabet alphabet;
    for (size_t i = 0; i < ALPHABET_SIZE; ++i)
        alphabet[i] = SHUFFLED_ALPHABET[(offset + ALPHABET_SIZE - 1 - i) % ALPHABET_SIZE];
    return alphabet;
}

/// Blocklist of the Sqids spec, from https://github.com/sqids/sqids-blocklist, ROT13-encoded to keep the words out of
/// the source code. The IDs are ROT13-encoded before the lookup instead of decoding the words.
/*
MIT License

Copyright (c) 2023 Sqids

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
*/
constexpr std::string_view BLOCKLIST_ROT13 = R"(
0etnfz 1q10g 1q1bg 1qv0g 1qvbg 1rppnph10 1rppnph1b 1rppnphy0 1rppnphyb 1zorp11r 1zorp1yr 1zorpv1r 1zorpvyr
a1ttre arepu1n arepuvn arte0 arteb arter artre avttre betnfz c00c c011n c01yn c0bc c0ea c0een c0epn c0hss1nffr
c0hssvnffr c0y1n c0yyn c0zc1a0 c0zc1ab c0zcva0 c0zcvab c1c1 c1cv c1e1n c1eyn c1ffre c1fp10 c1fp1b c1fpv0
c1fpvb cb0c cb11n cb1yn cbbc cbea cbeen cbepn cbhss1nffr cbhssvnffr cby1n cbyyn cbzc1a0 cbzc1ab cbzcva0
cbzcvab ce1px cevpx chffl chg1mn chggnan chgn chgn1a chgnva chgr chgvmn cn11r cn1yr cnar1r1e0 cnar1r1eb
cnar1rve0 cnar1rveb cnaryr1e0 cnaryr1eb cnaryrve0 cnaryrveb cngnxun cny1r cnyyr cra1f craqrw0 craqrwb cravf
crp0e1an crp0evan crpbe1an crpbevan cvc1 cvcv cve1n cveyn cvffre cvfp10 cvfp1b cvfpv0 cvfpvb dhrpn e0zc1on11r
e0zc1on1yr e0zc1ony1r e0zc1onyyr e0zcvon11r e0zcvon1yr e0zcvony1r e0zcvonyyr ebzc1on11r ebzc1on1yr ebzc1ony1r
ebzc1onyyr ebzcvon11r ebzcvon1yr ebzcvony1r ebzcvonyyr ehss1na0 ehss1nab ehssvna0 ehssvnab enaq1 enaqv encr
ergneq erppu10ar erppu1bar erppuv0ar erppuvbar f1hg fc0zc1aner fc0zcvaner fcbzc1aner fcbzcvaner fge0am0
fge0amb fge0amn fgebam0 fgebamb fgebamn fghc1q fghcvq fhppu1nz1 fhppu1nzv fhppuvnz1 fhppuvnzv fhpxre fn10cr
fn1bcr fn1nhq fnhtancs fnpnantrz fny0cr fnybcr fnynhq fo0ee0ar fo0eebar fo0een fobee0ar fobeebar fobeen
fonggref1 fonggrefv fonggrer fp0cner fp0cngn fpbcner fpbcngn fpu1nzcr fpujnam fpujnpuf1aa1t fpujnpuf1aavt
fpujnpufvaa1t fpujnpufvaavt fpur1ffr fpur1fr fpurvffr fpurvfr fpuynzcr frkl fu1g fuvg fyhg g0cn gbcn ge01n
ge0vn ge0zoner ge1at1re ge1atyre geb1n gebvn gebzoner gevat1re gevatyre gheq gjng gncrggr grfg1p1r grfg1pyr
grfgvp1r grfgvpyr grggr inssnaph10 inssnaph1b inssnaphy0 inssnaphyb int1an intvan ireqnzzg iretn j1pufra jnax
jvpufra k0pu0gn k0pubgn kbpu0gn kbpubgn knan m0pp01n m0pp0yn m0ppb1n m0ppbyn m1m1 m1mv mbpp01n mbpp0yn mbppb1n
mbppbyn mvm1 mvmv n11hcng0 n11hcngb n1yhcng0 n1yhcngb nahf nan1 nan1r nany nanyr neencng0 neencngb nefpu nefr
nff nnaq nu01r nu0yr nub1r nubyr ny1hcng0 ny1hcngb nyyhcng0 nyyhcngb o00o o00or o01ngn o0bo o0bor o0fgn o0prgn
o0vngn o1ggr o1gpu o1gr ob0o ob0or ob1ngn obbo obbor obfgn obprgn obvngn oena1ntr oena1re oena1rggr oena1rhe
oena1rhfr oenayntr oenayre oenayrggr oenayrhe oenayrhfr on1ngxne onfgneq0 onfgneqb ongg0an onggban onyngxne
ovggr ovgpu ovgr p0aaneq p0aanffr p0aar p0an p0h111rf p0h11yrf p0h1y1rf p0h1yyrf p0hv11rf p0hv1yrf p0hvy1rf
p0hvyyrf p0px p0t110ar p0t11bar p0t1v0ar p0t1vbar p0ty10ar p0ty1bar p0tyv0ar p0tyvbar p11g p11g0 p11gb p1vg
p1vg0 p1vgb pbaaneq pbaanffr pbaar pban pbh111rf pbh11yrf pbh1y1rf pbh1yyrf pbhv11rf pbhv1yrf pbhvy1rf
pbhvyyrf pbpx pbt110ar pbt11bar pbt1v0ar pbt1vbar pbty10ar pbty1bar pbtyv0ar pbtyvbar penc penpxre ph10 ph1b
ph1ngg0ar ph1nggbar ph1re0 ph1reb phag phy0 phyb phyngg0ar phynggbar phyre0 phyreb phz pnen1u0 pnen1ub
pnenph10 pnenph1b pnenphy0 pnenphyb pnenyu0 pnenyub pnmm0 pnmm1zzn pnmmb pnmmngn pnmmvzzn pnoe0a pnoeba pnoen0
pnoenb pnpn pnppn pnprgr pntan pntnagr pntne pntner pu00g1ln pu00g1n pu00gvln pu00gvn pu0bg1ln pu0bg1n
pu0bgvln pu0bgvn pu0q pu1at0 pu1atb pu1athrf pu1atne pu1atnqnm0f pu1atnqnmbf pu1atnqre1gn pu1atnqrevgn pu1ax
pu1nffr pu1ningn pu1re pub0g1ln pub0g1n pub0gvln pub0gvn pubbg1ln pubbg1n pubbgvln pubbgvn pubq punggr puvat0
puvatb puvathrf puvatne puvatnqnm0f puvatnqnmbf puvatnqre1gn puvatnqrevgn puvax puvnffr puvningn puvre py1g
py1g0 py1gb pyvg pyvg0 pyvgb q11q0 q11qb q1px q1yq0 q1yqb qlxr qnza qr1pu qrcc qrvpu qv1q0 qv1qb qvpx qvyq0
qvyqb raph1r raphyr rarzn ras01er ras0ver rasb1er rasbver rfghc1q0 rfghc1qb rfghcvq0 rfghcvqb rge0a rgeba
s0ggref1 s0ggrefv s0ggrer s0gmr s0hger s0qn s0qre s1pn s1pxre s1tn sbggref1 sbggrefv sbggrer sbgmr sbhger sbqn
sbqre se0fp10 se0fp1b se0fpv0 se0fpvb se0p10 se0p1b se0pv0 se0pvb sebfp10 sebfp1b sebfpv0 sebfpvb sebp10
sebp1b sebpv0 sebpvb shpx snt svpn svpxre svtn t00 t0b t0h1ar t0hvar tb0 tbb tbh1ar tbhvar te0tanffr tebtanffr
tnaqh uhaq1a uhaqva unenz1 unenzmnqr unenzv vq10g vq1bg vqv0g vqvbg vzorp11r vzorp1yr vzorpv1r vzorpvyr w1mm
wrex wvmm x1xr xnz1ar xnzvar xvxr yrppnph10 yrppnph1b yrppnphy0 yrppnphyb z1apu1n z1apuvn z1fg z1reqn z1ta0ggn
z1tabggn zhfpu1 zhfpuv znfgheong10a znfgheong1ba znfgheongr znfgheongv0a znfgheongvba znz0a znzba znznuhri0
znznuhrib zreq0f0 zreq0fb zreqbf0 zreqbfb zreqn zreqr zvapu1n zvapuvn zvfg zvreqn zvta0ggn zvtabggn)";

constexpr size_t BLOCKLIST_CHARS = 36;

/// Index of a lowercase letter or a digit, the only characters of words and normalized IDs.
size_t blocklistCharIndex(char c)
{
    return isNumericASCII(c) ? c - '0' : 10 + (c - 'a');
}

struct Blocklist
{
    /// Sorted, so the words with the same first two characters are adjacent.
    std::vector<std::string_view> words; // STYLE_CHECK_ALLOW_STD_CONTAINERS
    std::array<std::pair<UInt16, UInt16>, BLOCKLIST_CHARS * BLOCKLIST_CHARS> ranges{};

    std::span<const std::string_view> startingWith(char first, char second) const
    {
        auto [begin, end] = ranges[blocklistCharIndex(first) * BLOCKLIST_CHARS + blocklistCharIndex(second)];
        return {words.data() + begin, words.data() + end};
    }
};

const Blocklist & blocklist()
{
    static const Blocklist result = []
    {
        Blocklist blocklist;
        std::string_view rest = BLOCKLIST_ROT13;
        while (!rest.empty())
        {
            size_t pos = rest.find_first_of(" \n");
            if (pos != 0)
            {
                auto word = rest.substr(0, pos);
                chassert(word.size() >= 3);
                blocklist.words.push_back(word);
            }
            rest.remove_prefix(pos == std::string_view::npos ? rest.size() : pos + 1);
        }
        std::ranges::sort(blocklist.words);
        for (size_t i = 0; i < blocklist.words.size(); ++i)
        {
            const auto & word = blocklist.words[i];
            auto & range = blocklist.ranges[blocklistCharIndex(word[0]) * BLOCKLIST_CHARS + blocklistCharIndex(word[1])];
            if (range.first == range.second)
                range.first = static_cast<UInt16>(i);
            range.second = static_cast<UInt16>(i + 1);
        }
        return blocklist;
    }();
    return result;
}

char toLowerRot13(char c)
{
    if (c >= 'A' && c <= 'Z')
        c += 'a' - 'A';
    if (c >= 'a' && c <= 'z')
        c = static_cast<char>('a' + (c - 'a' + 13) % 26);
    return c;
}

/// Blocklist matching rules of the Sqids spec: IDs and words of three characters must match exactly,
/// words with digits must be a prefix or a suffix, the other words may appear anywhere.
bool isBlocked(std::string_view id, String & normalized)
{
    normalized.resize(id.size());
    std::transform(id.begin(), id.end(), normalized.begin(), toLowerRot13);

    const size_t size = normalized.size();
    if (size < 3)
        return false;

    const auto & words = blocklist();
    if (size == 3)
    {
        auto candidates = words.startingWith(normalized[0], normalized[1]);
        return std::ranges::find(candidates, std::string_view(normalized)) != candidates.end();
    }

    for (size_t start = 0; start + 4 <= size; ++start)
    {
        const std::string_view rest(normalized.data() + start, size - start);
        for (std::string_view word : words.startingWith(rest[0], rest[1]))
        {
            if (word.size() > 3 && rest.starts_with(word)
                && (start == 0 || word.size() == rest.size() || std::none_of(word.begin(), word.end(), isNumericASCII)))
                return true;
        }
    }
    return false;
}

void appendNumber(UInt64 number, const Alphabet & alphabet, ColumnString::Chars & id)
{
    /// The first character of the alphabet is the separator, the remaining ones are the digits.
    constexpr size_t base = ALPHABET_SIZE - 1;
    char digits[16];
    char * begin = std::end(digits);
    do
    {
        *--begin = alphabet[1 + number % base];
        number /= base;
    } while (number > 0);
    id.insert(begin, std::end(digits));
}

/// Appends the ID to `chars`.
void encode(std::span<const UInt64> numbers, ColumnString::Chars & chars, String & scratch)
{
    if (numbers.empty())
        return;

    size_t base_offset = numbers.size();
    for (size_t i = 0; i < numbers.size(); ++i)
        base_offset += i + static_cast<UInt8>(SHUFFLED_ALPHABET[numbers[i] % ALPHABET_SIZE]);

    /// An ID that contains a blocked word is regenerated with the next offset.
    for (size_t increment = 0; increment <= ALPHABET_SIZE; ++increment)
    {
        const size_t offset = (base_offset + increment) % ALPHABET_SIZE;
        Alphabet alphabet = arrangeAlphabet(offset);

        const size_t start = chars.size();
        chars.push_back(SHUFFLED_ALPHABET[offset]);
        for (size_t i = 0; i < numbers.size(); ++i)
        {
            appendNumber(numbers[i], alphabet, chars);
            if (i + 1 < numbers.size())
            {
                chars.push_back(alphabet[0]);
                shuffle(alphabet);
            }
        }

        if (!isBlocked({reinterpret_cast<const char *>(chars.data() + start), chars.size() - start}, scratch))
            return;
        chars.resize(start);
    }
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Every sqid generated for the numbers contains a blocked word");
}

/// Returns no numbers for IDs with characters outside the alphabet, and the numbers decoded so far for other malformed IDs.
void decode(std::string_view id, PaddedPODArray<UInt64> & numbers)
{
    if (id.empty())
        return;
    for (char c : id)
    {
        if (POSITION_IN_SHUFFLED_ALPHABET[static_cast<UInt8>(c)] == NOT_IN_ALPHABET)
            return;
    }

    Alphabet alphabet = arrangeAlphabet(POSITION_IN_SHUFFLED_ALPHABET[static_cast<UInt8>(id[0])]);
    id.remove_prefix(1);

    std::array<UInt8, 256> digit_values{};
    while (!id.empty())
    {
        const size_t separator_pos = id.find(alphabet[0]);
        const std::string_view chunk = id.substr(0, separator_pos);
        if (chunk.empty())
            return;

        for (size_t i = 1; i < ALPHABET_SIZE; ++i)
            digit_values[static_cast<UInt8>(alphabet[i])] = static_cast<UInt8>(i - 1);

        /// Values above the UInt64 maximum wrap around, as in the Go implementation of Sqids.
        UInt64 number = 0;
        for (char c : chunk)
            number = common::addIgnoreOverflow(common::mulIgnoreOverflow(number, ALPHABET_SIZE - 1), digit_values[static_cast<UInt8>(c)]);
        numbers.push_back(number);

        if (separator_pos == std::string_view::npos)
            return;
        shuffle(alphabet);
        id.remove_prefix(separator_pos + 1);
    }
}

}

}

/// sqidEncode(number1, ...)
class FunctionSqidEncode final : public IFunction
{
public:
    static constexpr auto name = "sqidEncode";

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionSqidEncode>(); }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(NativeUInt, ...) -> String";
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return std::make_shared<DataTypeString>();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        auto col_res = ColumnString::create();
        col_res->reserve(input_rows_count);

        auto & chars = col_res->getChars();
        auto & offsets = col_res->getOffsets();
        PaddedPODArray<UInt64> numbers(arguments.size());
        String scratch;
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            for (size_t j = 0; j < arguments.size(); ++j)
                numbers[j] = arguments[j].column->getUInt(i);
            Sqids::encode(numbers, chars, scratch);
            offsets.push_back(chars.size());
        }
        return col_res;
    }
};

/// sqidDecode(sqid)
class FunctionSqidDecode final : public IFunction
{
public:
    static constexpr auto name = "sqidDecode";

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionSqidDecode>(); }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(String) -> Array(UInt64)";
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        const auto * col_str = checkAndGetColumn<ColumnString>(arguments[0].column.get());
        if (!col_str)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal argument for function {}", name);

        auto col_res_nested = ColumnUInt64::create();
        auto & res_nested_data = col_res_nested->getData();
        auto col_res_offsets = ColumnArray::ColumnOffsets::create();
        auto & res_offsets_data = col_res_offsets->getData();
        res_offsets_data.reserve(input_rows_count);

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            Sqids::decode(col_str->getDataAt(i), res_nested_data);
            res_offsets_data.push_back(res_nested_data.size());
        }

        return ColumnArray::create(std::move(col_res_nested), std::move(col_res_offsets));
    }
};

REGISTER_FUNCTION(Sqid)
{
    FunctionDocumentation::Description description_sqidEncode = R"(
Transforms numbers into a [sqid](https://sqids.org/), a Youtube-like ID string.
    )";
    FunctionDocumentation::Syntax syntax_sqidEncode = "sqidEncode(n1[, n2, ...])";
    FunctionDocumentation::Arguments arguments_sqidEncode = {{"n1[, n2, ...]", "Arbitrarily many numbers.", {"UInt8/16/32/64"}}};
    FunctionDocumentation::ReturnedValue returned_value_sqidEncode = {"Returns a hash ID", {"String"}};
    FunctionDocumentation::Examples examples_sqidEncode = {
    {
        "Usage example",
        "SELECT sqidEncode(1, 2, 3, 4, 5);",
        R"(
┌─sqidEncode(1, 2, 3, 4, 5)─┐
│ gXHfJ1C6dN                │
└───────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_sqidEncode = {24, 1};
    FunctionDocumentation::Category category_sqidEncode = FunctionDocumentation::Category::Encoding;
    FunctionDocumentation documentation_sqidEncode = {description_sqidEncode, syntax_sqidEncode, arguments_sqidEncode, {}, returned_value_sqidEncode, examples_sqidEncode, introduced_in_sqidEncode, category_sqidEncode};

    factory.registerFunction<FunctionSqidEncode>(documentation_sqidEncode);
    factory.registerAlias("sqid", FunctionSqidEncode::name);

    FunctionDocumentation::Description description_sqidDecode = R"(
Transforms a [sqid](https://sqids.org/) back into an array of numbers.
    )";
    FunctionDocumentation::Syntax syntax_sqidDecode = "sqidDecode(sqid)";
    FunctionDocumentation::Arguments arguments_sqidDecode = {{"sqid", "The sqid to decode.", {"String"}}};
    FunctionDocumentation::ReturnedValue returned_value_sqidDecode = {"Returns an array of numbers from `sqid`.", {"Array(UInt64)"}};
    FunctionDocumentation::Examples examples_sqidDecode = {
    {
        "Usage example",
        "SELECT sqidDecode('gXHfJ1C6dN');",
        R"(
┌─sqidDecode('gXHfJ1C6dN')─┐
│ [1,2,3,4,5]              │
└──────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_sqidDecode = {24, 1};
    FunctionDocumentation::Category category_sqidDecode = FunctionDocumentation::Category::Encoding;
    FunctionDocumentation documentation_sqidDecode = {description_sqidDecode, syntax_sqidDecode, arguments_sqidDecode, {}, returned_value_sqidDecode, examples_sqidDecode, introduced_in_sqidDecode, category_sqidDecode};

    factory.registerFunction<FunctionSqidDecode>(documentation_sqidDecode);
}

}
