#include <gtest/gtest.h>

#include <Poco/JSON/JSON.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Poco/JSON/Stringifier.h>

#include <Common/Exception.h>

#include <iostream>

using namespace std::literals;


TEST(PocoJSON, roundtrip)
{
    /** We patched Poco library to support certain invalid JSONs
      * in favor of perfect roundtrip of binary data, including zero bytes and invalid UTF-8.
      *
      * This is needed for consistency with ClickHouse's JSONEachRow format,
      * and to allow storing SQL queries (which can contain binary data) inside serialized JSONs
      * without extra encoding.
      *
      * Keep in mind that binary data inside string literals still has to be escaped, at least characters \ and "
      */
    try
    {
        std::string source_str("{\"hello\0ʏᑫᘈᶆᴋᾰ\\\"\": \"world\\n\\t\\rᖴᘍ᎐᙮ᗝᾴ\xFFwtf\xAA\xBB\xCC\xDD\"}"sv);
        std::string formatted_str("{\"hello\\u0000ʏᑫᘈᶆᴋᾰ\\\"\":\"world\\n\\t\\rᖴᘍ᎐᙮ᗝᾴ\xFFwtf\xAA\xBB\xCC\xDD\"}"sv);

        Poco::JSON::Parser parser;
        Poco::Dynamic::Var res_json = parser.parse(source_str);
        const Poco::JSON::Object::Ptr & object = res_json.extract<Poco::JSON::Object::Ptr>();

        std::string destination = Poco::JSON::Stringifier::stringify(*object);

        EXPECT_EQ(formatted_str, destination);

        Poco::Dynamic::Var res_json2 = parser.parse(destination);
        const Poco::JSON::Object::Ptr & object2 = res_json.extract<Poco::JSON::Object::Ptr>();

        std::string destination2 = Poco::JSON::Stringifier::stringify(*object2);

        EXPECT_EQ(destination, destination2);
    }
    catch (...)
    {
        std::cerr << DB::getCurrentExceptionMessage(true) << "\n";
    }
}


TEST(PocoJSON, stringify)
{
    /// `Poco::JSON` wrote into a `std::ostream` before. The expected strings are the output of that implementation.
    Poco::JSON::Object::Ptr inner = new Poco::JSON::Object(Poco::JSON_PRESERVE_KEY_ORDER);
    inner->set("z", 1);
    inner->set("a", "é/\n");

    Poco::JSON::Array::Ptr array = new Poco::JSON::Array;
    array->add(1.5);
    array->add(true);
    array->add(Poco::Dynamic::Var());
    array->add(inner);
    array->add(Poco::JSON::Array::Ptr(new Poco::JSON::Array));
    array->add(Poco::JSON::Object::Ptr(new Poco::JSON::Object));

    Poco::JSON::Object root;
    root.set("b", array);
    root.set("a", -42);

    EXPECT_EQ(root.stringify(), R"({"a":-42,"b":[1.5,true,null,{"z":1,"a":"é\/\n"},[],{}]})");
    EXPECT_EQ(Poco::JSON::Stringifier::stringify(root), root.stringify());

    /// With an indent the step is the indent by default.
    EXPECT_EQ(root.stringify(2), R"({
  "a" : -42,
  "b" : [
    1.5,
    true,
    null,
    {
      "z" : 1,
      "a" : "é\/\n"
    },
    [

    ],
    {
    }
  ]
})");

    EXPECT_EQ(root.stringify(4, 1), R"({
    "a" : -42,
    "b" : [
     1.5,
     true,
     null,
     {
      "z" : 1,
      "a" : "é\/\n"
     },
     [

     ],
     {
     }
    ]
   })");

    EXPECT_EQ(root.stringify(0, 2), R"({"a":-42,
"b":[
  1.5,
  true,
  null,
  {
    "z" : 1,
    "a" : "é\/\n"
  },
  [

  ],
  {
  }
]
})");

    /// With the step of zero there is no line break after an element, only the indent before it.
    /// Ordinary literals, one element each: the style check refuses a comma followed by two spaces
    /// in a source line, also inside a raw string.
    EXPECT_EQ(
        array->stringify(2, 0),
        "[\n  1.5,"
        "  true,"
        "  null,"
        "  {\n  \"z\" : 1,"
        "  \"a\" : \"é\\/\\n\"  },"
        "  [\n  ],"
        "  {\n  }  ]");

    EXPECT_EQ(Poco::JSON::Stringifier::stringify(array, 1), R"([
 1.5,
 true,
 null,
 {
  "z" : 1,
  "a" : "é\/\n"
 },
 [

 ],
 {
 }
])");

    /// `Stringifier` sets the flag of the containers it visits, and it stays there.
    EXPECT_EQ(
        Poco::JSON::Stringifier::stringify(inner, 0, -1, Poco::JSON_WRAP_STRINGS | Poco::JSON_ESCAPE_UNICODE),
        R"({"z":1,"a":"\u00E9\/\n"})");
    EXPECT_EQ(inner->stringify(), R"({"z":1,"a":"\u00E9\/\n"})");
    EXPECT_EQ(Poco::JSON::Stringifier::stringify(inner, 2, 1, 0), R"({
  "z" : 1,
  "a" : "é\/\n"
 })");
    EXPECT_EQ(inner->stringify(), R"({"z":1,"a":"é\/\n"})");

    EXPECT_EQ(Poco::JSON::Stringifier::stringify(Poco::Dynamic::Var()), "null");
    EXPECT_EQ(Poco::JSON::Stringifier::stringify("a/b"s), R"("a\/b")");
    EXPECT_EQ(Poco::JSON::Stringifier::stringify("a/b"s, 0, -1, 0), R"(a\/b)");

    /// A container held by a `Var` is converted to a string with the indent of 2.
    EXPECT_EQ(Poco::Dynamic::Var(inner).toString(), R"({
  "z" : 1,
  "a" : "é\/\n"
})");
    EXPECT_EQ(root.getValue<std::string>("b"), array->stringify(2));
    EXPECT_EQ(Poco::Dynamic::Var(Poco::JSON::Array()).toString(), "[\n\n]");

    /// The functions with an output argument append to it.
    std::string out = "inner: ";
    inner->stringify(out);
    out += ", array: ";
    array->stringify(out);
    out += ", condensed: ";
    Poco::JSON::Stringifier::condense(inner, out);
    out += ", strings: ";
    Poco::JSON::Stringifier::formatString("\té", out);
    Poco::JSON::Stringifier::formatString("\té", out, Poco::JSON_ESCAPE_UNICODE);
    Poco::JSON::Stringifier::stringify(root.get("a"), out);
    EXPECT_EQ(
        out,
        R"(inner: {"z":1,"a":"é\/\n"}, array: [1.5,true,null,{"z":1,"a":"é\/\n"},[],{}], condensed: {"z":1,"a":"é\/\n"}, )"
        R"(strings: "\té"\t\u00E9-42)");
}


TEST(PocoNumberParser, integerOverflow)
{
    /** `strToInt` accumulated digits checking only `result > max / base`, which still leaves room for
      * `max % base` in the last digit. Appending a larger digit overflowed the accumulator - undefined
      * behavior for a signed type - and the wrapped value was reported as successfully parsed.
      */
    Poco::Int64 signed_value = 0;
    EXPECT_TRUE(Poco::strToInt<Poco::Int64>("9223372036854775807", signed_value, 10));
    EXPECT_EQ(std::numeric_limits<Poco::Int64>::max(), signed_value);
    EXPECT_FALSE(Poco::strToInt<Poco::Int64>("9223372036854775808", signed_value, 10));
    EXPECT_FALSE(Poco::strToInt<Poco::Int64>("18446744073709551617", signed_value, 10));
    EXPECT_TRUE(Poco::strToInt<Poco::Int64>("7fffffffffffffff", signed_value, 16));
    EXPECT_EQ(std::numeric_limits<Poco::Int64>::max(), signed_value);
    EXPECT_FALSE(Poco::strToInt<Poco::Int64>("8000000000000000", signed_value, 16));

    /// The magnitude of the most negative value does not fit into the type itself, so it is
    /// accumulated as unsigned; it must still parse, and one below it must not.
    EXPECT_TRUE(Poco::strToInt<Poco::Int64>("-9223372036854775808", signed_value, 10));
    EXPECT_EQ(std::numeric_limits<Poco::Int64>::min(), signed_value);
    EXPECT_FALSE(Poco::strToInt<Poco::Int64>("-9223372036854775809", signed_value, 10));

    Poco::UInt64 unsigned_value = 0;
    EXPECT_TRUE(Poco::strToInt<Poco::UInt64>("18446744073709551615", unsigned_value, 10));
    EXPECT_EQ(std::numeric_limits<Poco::UInt64>::max(), unsigned_value);
    EXPECT_FALSE(Poco::strToInt<Poco::UInt64>("18446744073709551616", unsigned_value, 10));

    Poco::Int16 narrow_value = 0;
    EXPECT_TRUE(Poco::strToInt<Poco::Int16>("32767", narrow_value, 10));
    EXPECT_EQ(std::numeric_limits<Poco::Int16>::max(), narrow_value);
    EXPECT_FALSE(Poco::strToInt<Poco::Int16>("32768", narrow_value, 10));
    EXPECT_TRUE(Poco::strToInt<Poco::Int16>("-32768", narrow_value, 10));
    EXPECT_EQ(std::numeric_limits<Poco::Int16>::min(), narrow_value);
    EXPECT_FALSE(Poco::strToInt<Poco::Int16>("-32769", narrow_value, 10));

    /// A number out of the `Int64` range is a valid `UInt64`, and `Poco::JSON` falls back to it.
    Poco::JSON::Parser parser;
    Poco::Dynamic::Var parsed = parser.parse(std::string(R"({"value": 18446744073709551615})"));
    EXPECT_EQ(
        std::numeric_limits<Poco::UInt64>::max(),
        parsed.extract<Poco::JSON::Object::Ptr>()->get("value").convert<Poco::UInt64>());

    /// A number out of the `UInt64` range is an error, not a wrapped-around value.
    EXPECT_THROW(parser.parse(std::string(R"({"value": 18446744073709551617})")), Poco::SyntaxException);
}
