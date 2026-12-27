#include <Core/MySQL/ClientCharsets.h>

#include <Common/StringUtils.h>

#include <array>


namespace DB::MySQLProtocol
{

namespace
{

struct Charset
{
    std::string_view name;
    /// See the header.
    bool supported;
};

/// The character sets of MySQL 8.4 and MariaDB 11.4 (`information_schema.CHARACTER_SETS`).
constexpr auto charsets = std::to_array<Charset>({
    {"armscii8", true},
    {"ascii", true},
    {"big5", false},
    {"binary", true},
    {"cp1250", true},
    {"cp1251", true},
    {"cp1256", true},
    {"cp1257", true},
    {"cp850", true},
    {"cp852", true},
    {"cp866", true},
    {"cp932", false},
    {"dec8", true},
    {"eucjpms", true},
    {"euckr", true},
    {"gb18030", false},
    {"gb2312", true},
    {"gbk", false},
    {"geostd8", true},
    {"greek", true},
    {"hebrew", true},
    {"hp8", true},
    {"keybcs2", true},
    {"koi8r", true},
    {"koi8u", true},
    {"latin1", true},
    {"latin2", true},
    {"latin5", true},
    {"latin7", true},
    {"macce", true},
    {"macroman", true},
    {"sjis", false},
    {"swe7", true},
    {"tis620", true},
    {"ucs2", false},
    {"ujis", true},
    {"utf16", false},
    {"utf16le", false},
    {"utf32", false},
    {"utf8mb3", true},
    {"utf8mb4", true},
});

}

std::string_view getCharsetOfCollation(UInt8 collation_id)
{
    /// The collations of MySQL 8.4 and MariaDB 11.4 with an identifier from 1 to 255 (`information_schema.COLLATIONS`),
    /// because the handshake has one byte for it. The two servers give the same character set to each identifier.
    switch (collation_id)
    {
        case 1: case 84: return "big5";
        case 2: case 9: case 21: case 27: case 77: return "latin2";
        case 3: case 69: return "dec8";
        case 4: case 80: return "cp850";
        case 5: case 8: case 15: case 31: case 47: case 48: case 49: case 94: return "latin1";
        case 6: case 72: return "hp8";
        case 7: case 74: return "koi8r";
        case 10: case 82: return "swe7";
        case 11: case 65: return "ascii";
        case 12: case 91: return "ujis";
        case 13: case 88: return "sjis";
        case 14: case 23: case 50: case 51: case 52: return "cp1251";
        case 16: case 71: return "hebrew";
        case 18: case 89: return "tis620";
        case 19: case 85: return "euckr";
        case 20: case 41: case 42: case 79: return "latin7";
        case 22: case 75: return "koi8u";
        case 24: case 86: return "gb2312";
        case 25: case 70: return "greek";
        case 26: case 34: case 44: case 66: case 99: return "cp1250";
        case 28: case 87: return "gbk";
        case 29: case 58: case 59: return "cp1257";
        case 30: case 78: return "latin5";
        case 32: case 64: return "armscii8";
        case 33: case 76: case 83: case 192: case 193: case 194: case 195: case 196: case 197: case 198: case 199:
        case 200: case 201: case 202: case 203: case 204: case 205: case 206: case 207: case 208: case 209: case 210:
        case 211: case 212: case 213: case 214: case 215: case 223: return "utf8mb3";
        case 35: case 90: case 128: case 129: case 130: case 131: case 132: case 133: case 134: case 135: case 136:
        case 137: case 138: case 139: case 140: case 141: case 142: case 143: case 144: case 145: case 146: case 147:
        case 148: case 149: case 150: case 151: case 159: return "ucs2";
        case 36: case 68: return "cp866";
        case 37: case 73: return "keybcs2";
        case 38: case 43: return "macce";
        case 39: case 53: return "macroman";
        case 40: case 81: return "cp852";
        case 45: case 46: case 224: case 225: case 226: case 227: case 228: case 229: case 230: case 231: case 232:
        case 233: case 234: case 235: case 236: case 237: case 238: case 239: case 240: case 241: case 242: case 243:
        case 244: case 245: case 246: case 247: case 255: return "utf8mb4";
        case 54: case 55: case 101: case 102: case 103: case 104: case 105: case 106: case 107: case 108: case 109:
        case 110: case 111: case 112: case 113: case 114: case 115: case 116: case 117: case 118: case 119: case 120:
        case 121: case 122: case 123: case 124: return "utf16";
        case 56: case 62: return "utf16le";
        case 57: case 67: return "cp1256";
        case 60: case 61: case 160: case 161: case 162: case 163: case 164: case 165: case 166: case 167: case 168:
        case 169: case 170: case 171: case 172: case 173: case 174: case 175: case 176: case 177: case 178: case 179:
        case 180: case 181: case 182: case 183: return "utf32";
        case 63: return "binary";
        case 92: case 93: return "geostd8";
        case 95: case 96: return "cp932";
        case 97: case 98: return "eucjpms";
        case 248: case 249: case 250: return "gb18030";
        default: return {};
    }
}

bool isClientCharsetSupported(std::string_view charset)
{
    /// `utf8` is the old name of `utf8mb3`.
    if (equalsCaseInsensitive(charset, "utf8"))
        return true;

    for (const auto & known : charsets)
        if (equalsCaseInsensitive(charset, known.name))
            return known.supported;

    return false;
}

}
