#include "config.h"

#if USE_LIBPQXX

#include <gtest/gtest.h>

#include <Storages/PostgreSQL/MaterializedPostgreSQLConsumer.h>
#include <Common/Exception.h>
#include <Common/Hex.h>

#include <initializer_list>
#include <string_view>

namespace DB::ErrorCodes
{
    extern const int INCORRECT_DATA;
}

using namespace DB;

/// The messages of the replication stream come from the PostgreSQL server, and a real server does not send a malformed
/// one. The tuples of an `Insert`, `Update` or `Delete` message are written to the buffer of the table as they are read,
/// so the layout of the whole message is checked before that, and this check is what the tests below are about.
/// https://www.postgresql.org/docs/current/protocol-logicalrep-message-formats.html

namespace
{

String int16(Int16 value)
{
    auto bits = static_cast<UInt16>(value);
    return {static_cast<char>(bits >> 8), static_cast<char>(bits)};
}

String int32(Int32 value)
{
    auto bits = static_cast<UInt32>(value);
    return {static_cast<char>(bits >> 24), static_cast<char>(bits >> 16), static_cast<char>(bits >> 8), static_cast<char>(bits)};
}

constexpr const char * null_value = "n";
constexpr const char * unchanged_toast_value = "u";

String text(std::string_view value)
{
    return "t" + int32(static_cast<Int32>(value.size())) + String(value);
}

String binary(std::string_view value)
{
    return "b" + int32(static_cast<Int32>(value.size())) + String(value);
}

/// TupleData: the number of columns and the values.
String tuple(std::initializer_list<String> values)
{
    String res = int16(static_cast<Int16>(values.size()));
    for (const auto & value : values)
        res += value;
    return res;
}

/// `bytes` is the part of the message after the id of the relation. The consumer gets a message as a hex string.
void check(char change_type, const String & bytes, size_t num_columns)
{
    String message = hexString(bytes.data(), bytes.size());
    MaterializedPostgreSQLConsumer::checkTuplesOfChange(change_type, message.data(), 0, message.size(), num_columns);
}

void expectMalformed(char change_type, const String & bytes, size_t num_columns)
{
    try
    {
        check(change_type, bytes, num_columns);
        FAIL() << "The message " << hexString(bytes.data(), bytes.size()) << " is accepted";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::INCORRECT_DATA) << e.message();
    }
}

}

TEST(MaterializedPostgreSQLConsumer, WellFormedChanges)
{
    EXPECT_NO_THROW(check('I', "N" + tuple({text("1"), text("abc")}), 2));
    EXPECT_NO_THROW(check('I', "N" + tuple({text(""), null_value, unchanged_toast_value, binary("12345")}), 4));
    EXPECT_NO_THROW(check('I', "N" + tuple({}), 0));

    EXPECT_NO_THROW(check('U', "N" + tuple({text("1"), text("new")}), 2));
    EXPECT_NO_THROW(check('U', "K" + tuple({text("1"), null_value}) + "N" + tuple({text("2"), text("new")}), 2));
    EXPECT_NO_THROW(check('U', "O" + tuple({text("1"), text("old")}) + "N" + tuple({text("1"), unchanged_toast_value}), 2));

    EXPECT_NO_THROW(check('D', "K" + tuple({text("1"), null_value}), 2));
    EXPECT_NO_THROW(check('D', "O" + tuple({text("1"), text("old")}), 2));
}

TEST(MaterializedPostgreSQLConsumer, TruncatedValue)
{
    /// The length of a text value is larger than the rest of the message.
    expectMalformed('I', "N" + int16(2) + text("1") + "t" + int32(5), 2);
    expectMalformed('I', "N" + int16(2) + text("1") + "t" + int32(5) + "abcd", 2);
    /// The same for a binary value: it has the layout of a text one.
    expectMalformed('I', "N" + int16(2) + text("1") + "b" + int32(5), 2);
    expectMalformed('I', "N" + int16(2) + text("1") + "b" + int32(5) + "abcd", 2);
    /// The length itself is cut.
    expectMalformed('I', "N" + int16(2) + text("1") + "t" + String("\0\0", 2), 2);
    /// A length that does not fit into the message whatever the message is.
    expectMalformed('I', "N" + int16(1) + "t" + int32(0x7FFFFFFF) + "abc", 1);
    expectMalformed('I', "N" + int16(1) + "t" + int32(-1), 1);
    expectMalformed('I', "N" + int16(1) + "b" + int32(-1), 1);
}

TEST(MaterializedPostgreSQLConsumer, TruncatedTuple)
{
    /// No marker, no number of columns, fewer values than the number of columns.
    expectMalformed('I', "", 2);
    expectMalformed('I', "N", 2);
    expectMalformed('I', "N" + String("\0", 1), 2);
    expectMalformed('I', "N" + int16(2), 2);
    expectMalformed('I', "N" + int16(2) + text("1"), 2);
    expectMalformed('D', "K" + int16(2) + null_value, 2);
}

TEST(MaterializedPostgreSQLConsumer, NumberOfColumns)
{
    /// The number of columns of a tuple is the number of columns of the relation: the values are written by position.
    expectMalformed('I', "N" + tuple({text("1")}), 2);
    expectMalformed('I', "N" + tuple({text("1"), text("2"), text("3")}), 2);
    expectMalformed('I', "N" + tuple({}), 2);
    expectMalformed('I', "N" + int16(-1), 2);
    expectMalformed('I', "N" + int16(-32768), 2);
    expectMalformed('D', "K" + tuple({text("1")}), 2);
}

TEST(MaterializedPostgreSQLConsumer, KindOfValue)
{
    expectMalformed('I', "N" + int16(1) + "x", 1);
    expectMalformed('I', "N" + int16(1) + String("\0", 1), 1);
    expectMalformed('I', "N" + int16(2) + text("1") + "T" + int32(1) + "a", 2);
}

TEST(MaterializedPostgreSQLConsumer, Markers)
{
    /// `Insert` has the new tuple only.
    expectMalformed('I', "K" + tuple({text("1")}), 1);
    expectMalformed('I', "O" + tuple({text("1")}), 1);
    expectMalformed('I', String("\0", 1) + tuple({text("1")}), 1);

    /// `Update` has the new tuple, maybe after the key or the old tuple.
    expectMalformed('U', "X" + tuple({text("1")}), 1);
    expectMalformed('U', "K" + tuple({text("1")}), 1);
    expectMalformed('U', "K" + tuple({text("1")}) + "K" + tuple({text("2")}), 1);
    expectMalformed('U', "O" + tuple({text("1")}) + "X" + tuple({text("2")}), 1);

    /// `Delete` has the key or the old tuple.
    expectMalformed('D', "N" + tuple({text("1")}), 1);
    expectMalformed('D', "X" + tuple({text("1")}), 1);
}

TEST(MaterializedPostgreSQLConsumer, UpdateIsCheckedAsAWhole)
{
    /// The old tuple is well-formed and the new one is not: the message is refused before the old tuple is applied.
    expectMalformed('U', "K" + tuple({text("1"), null_value}) + "N" + int16(2) + text("2") + "t" + int32(5), 2);
    expectMalformed('U', "O" + tuple({text("1"), text("old")}) + "N" + int16(2) + text("2") + "b" + int32(5) + "abcd", 2);
    expectMalformed('U', "O" + tuple({text("1"), text("old")}) + "N" + tuple({text("2")}), 2);
    expectMalformed('U', "O" + tuple({text("1"), text("old")}) + "N" + int16(2) + text("2") + "x", 2);
    /// The old tuple is not well-formed.
    expectMalformed('U', "K" + int16(2) + text("1") + "x" + "N" + tuple({text("2"), text("new")}), 2);
    expectMalformed('U', "K" + tuple({text("1")}) + "N" + tuple({text("2"), text("new")}), 2);
}

#endif
