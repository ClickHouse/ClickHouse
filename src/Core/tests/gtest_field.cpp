#include <gtest/gtest.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <Core/DecimalFunctions.h>
#include <Core/Field.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>

#include <limits>
#include <thread>

namespace DB::ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int TOO_DEEP_RECURSION;
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int INCORRECT_DATA;
    extern const int CANNOT_PARSE_NUMBER;
    extern const int CANNOT_RESTORE_FROM_FIELD_DUMP;
    extern const int DECIMAL_OVERFLOW;
}

using namespace DB;

GTEST_TEST(Field, FromBool)
{
    {
        Field f{false};
        ASSERT_EQ(f.getType(), Field::Types::Bool);
        ASSERT_EQ(f.safeGet<UInt64>(), 0);
        ASSERT_EQ(f.safeGet<bool>(), false);
    }

    {
        Field f{true};
        ASSERT_EQ(f.getType(), Field::Types::Bool);
        ASSERT_EQ(f.safeGet<UInt64>(), 1);
        ASSERT_EQ(f.safeGet<bool>(), true);
    }

    {
        Field f;
        f = false;
        ASSERT_EQ(f.getType(), Field::Types::Bool);
        ASSERT_EQ(f.safeGet<UInt64>(), 0);
        ASSERT_EQ(f.safeGet<bool>(), false);
    }

    {
        Field f;
        f = true;
        ASSERT_EQ(f.getType(), Field::Types::Bool);
        ASSERT_EQ(f.safeGet<UInt64>(), 1);
        ASSERT_EQ(f.safeGet<bool>(), true);
    }
}


GTEST_TEST(Field, Move)
{
    Field f;

    f = Field{String{"Hello, world (1)"}};
    ASSERT_EQ(f.safeGet<String>(), "Hello, world (1)");
    f = Field{String{"Hello, world (2)"}};
    ASSERT_EQ(f.safeGet<String>(), "Hello, world (2)");
    f = Field{Array{Field{String{"Hello, world (3)"}}}};
    ASSERT_EQ(f.safeGet<Array>()[0].safeGet<String>(), "Hello, world (3)");
    f = String{"Hello, world (4)"};
    ASSERT_EQ(f.safeGet<String>(), "Hello, world (4)");
    f = Array{Field{String{"Hello, world (5)"}}};
    ASSERT_EQ(f.safeGet<Array>()[0].safeGet<String>(), "Hello, world (5)");
    f = Array{String{"Hello, world (6)"}};
    ASSERT_EQ(f.safeGet<Array>()[0].safeGet<String>(), "Hello, world (6)");
}


/// Copying and destroying a deeply nested Field must not overflow the native stack, both when the
/// source is a Field and when a container lvalue is wrapped/assigned through the templated
/// constructor / assignment operator (which forward to createConcrete / assignConcrete, i.e. the
/// underlying container copy, whose elements are copied via the iterative Field copy). The depth is
/// far beyond what a recursive copy could survive.
GTEST_TEST(Field, DeeplyNestedCopyAndDestroyDoesNotOverflowStack)
{
    static constexpr size_t depth = 100000;

    /// Build the nested value iteratively (moving, never copying) so constructing the test input
    /// is O(depth) and cannot overflow either.
    auto make_deep_array = []
    {
        Array a;
        a.push_back(Field{UInt64{1}});
        for (size_t i = 0; i < depth; ++i)
        {
            Array next;
            next.push_back(Field{std::move(a)});
            a = std::move(next);
        }
        return a;
    };

    /// Field(const Field &): the ASTLiteral::clone path.
    {
        Field src{make_deep_array()};
        Field copy = src;                 // NOLINT(performance-unnecessary-copy-initialization)
        ASSERT_EQ(copy.getType(), Field::Types::Array);
    }

    /// Field(T &&) with a container lvalue: createConcrete -> container copy -> per-element Field copy.
    {
        Array a = make_deep_array();
        Field from_lvalue{a};             // lvalue -> copy
        ASSERT_EQ(from_lvalue.getType(), Field::Types::Array);
    }

    /// operator=(T &&) with a container lvalue: assignConcrete / destroy+createConcrete.
    {
        Array a = make_deep_array();
        Field assigned;
        assigned = a;                     // lvalue -> copy-assign
        ASSERT_EQ(assigned.getType(), Field::Types::Array);
    }

    /// The same for a value nested inside an Object (the std::map-backed container).
    {
        Object obj;
        obj.emplace("k", Field{make_deep_array()});
        Field src{obj};                   // Object lvalue -> copy
        ASSERT_EQ(src.getType(), Field::Types::Object);
    }
}


/// The destruction of a nested value allocates its worklist, which must not throw at the server-wide memory limit.
GTEST_TEST(Field, DestroyNestedAtGlobalMemoryLimit)
{
    std::thread([]
    {
        MemoryTracker global(&total_memory_tracker, VariableContext::Global, false);
        DB::ThreadStatus thread_status;
        thread_status.memory_tracker.setParent(&global);
        thread_status.untracked_memory_limit = 0;
        {
            Array children;
            for (size_t i = 0; i < 17; ++i)
                children.emplace_back(Array{Field(UInt64{1})});
            Field value(std::move(children));
            global.setHardLimit(std::max(global.get(), global.getRSS()) + 1);
        }
        global.setHardLimit(0);
    }).join();
}

/// Every ordering relation over a nested container agrees with the others and with `operator==`,
/// including the shorter-prefix and the differing-element-type cases. `operator<=` is covered here
/// rather than through SQL because no query reaches a `Field`-to-`Field` `<=` today.
GTEST_TEST(Field, NestedContainerOrdering)
{
    /// A comparison that probes both directions per level costs 2^levels, so this stays small: a
    /// regression must make the arms below fail rather than hang.
    static constexpr size_t depth = 12;

    auto make_deep = [](UInt64 leaf)
    {
        Array a;
        a.push_back(Field{leaf});
        for (size_t i = 0; i < depth; ++i)
        {
            Array next;
            next.push_back(Field{std::move(a)});
            a = std::move(next);
        }
        return Field{std::move(a)};
    };

    const Field one = make_deep(1);
    const Field one_again = make_deep(1);
    const Field two = make_deep(2);

    ASSERT_FALSE(one < one_again);
    ASSERT_TRUE(one <= one_again);
    ASSERT_FALSE(one > one_again);
    ASSERT_TRUE(one >= one_again);
    ASSERT_TRUE(one == one_again);

    ASSERT_TRUE(one < two);
    ASSERT_TRUE(one <= two);
    ASSERT_FALSE(two <= one);
    ASSERT_TRUE(two > one);

    /// A shorter value sorts before a longer one that shares its prefix, and an element of a
    /// different type is ordered by type tag rather than by value.
    const Field prefix{Array{one_again}};
    const Field prefix_plus{Array{one_again, Field{UInt64{0}}}};
    ASSERT_TRUE(prefix < prefix_plus);
    ASSERT_FALSE(prefix_plus < prefix);
    ASSERT_TRUE(Field(Array{Field{Int64{999}}}) < Field(Array{Field{String{"a"}}}));

    /// `Tuple`, `Map` and the `std::map`-backed `Object` share the same element-wise ordering.
    ASSERT_FALSE(Field(Tuple{one_again}) < Field(Tuple{one}));
    ASSERT_TRUE(Field(Tuple{one_again}) <= Field(Tuple{one}));
    ASSERT_FALSE(Field(Map{one_again}) < Field(Map{one}));

    Object lhs;
    Object rhs;
    lhs.emplace("k", one_again);
    rhs.emplace("k", one);
    ASSERT_FALSE(Field(lhs) < Field(rhs));
    ASSERT_TRUE(Field(lhs) <= Field(rhs));
    rhs.emplace("l", Field{UInt64{0}});
    ASSERT_TRUE(Field(lhs) < Field(rhs));
    ASSERT_FALSE(Field(rhs) < Field(lhs));
}


namespace
{

/// A leaf whose ordering is observable, so how many times a comparison visits it can be asserted
/// directly instead of inferred from how long the comparison takes. `Types::CustomType` is not a
/// container, so a comparison reaches this impl exactly where it reaches a scalar element.
struct ProbeCountingLeaf : public CustomType::CustomTypeImpl
{
    /// The counter lives outside the impl because a `CustomType` holds it through a
    /// `shared_ptr<const CustomTypeImpl>`, so the comparison operators are `const`.
    size_t * probes;

    explicit ProbeCountingLeaf(size_t * probes_) : probes(probes_) { }

    [[nodiscard]] const char * getTypeName() const override { return "ProbeCountingLeaf"; }
    [[nodiscard]] String toString(bool) const override { return "ProbeCountingLeaf"; }
    [[nodiscard]] bool isSecret() const override { return false; }

    bool operator < (const CustomTypeImpl &) const override { ++*probes; return false; }
    bool operator <= (const CustomTypeImpl &) const override { ++*probes; return true; }
    bool operator > (const CustomTypeImpl &) const override { ++*probes; return false; }
    bool operator >= (const CustomTypeImpl &) const override { ++*probes; return true; }
    bool operator == (const CustomTypeImpl &) const override { return true; }
};

template <typename Compare>
void expectOrderingThrows(Compare && compare)
{
    try
    {
        [[maybe_unused]] const bool ignored = compare();
        ADD_FAILURE() << "ordering a container of aggregate states must throw";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT);
    }
}

}


/// Counting the probes a comparison makes on one leaf pins the linear-visit contract exactly, and
/// separately per container arm: a one-pass comparison asks the leaf for its order once per
/// direction at any depth, so nothing here depends on how long a comparison takes.
GTEST_TEST(Field, DeeplyNestedComparisonProbesEachLeafOnce)
{
    /// Small for the same reason as in `NestedContainerOrdering`; the `Map` chain adds a `Map` and a
    /// `Tuple` level per step, so a doubling comparison costs 2^(2*depth) on that arm.
    static constexpr size_t depth = 12;

    size_t probes = 0;
    /// Two impls sharing one counter, so nothing upstream can halve the count by recognising that
    /// both sides hold the same leaf.
    const Field leaf_lhs{CustomType{std::make_shared<const ProbeCountingLeaf>(&probes)}};
    const Field leaf_rhs{CustomType{std::make_shared<const ProbeCountingLeaf>(&probes)}};

    auto check = [&](const char * arm, auto && wrap_once)
    {
        Field lhs = leaf_lhs;
        Field rhs = leaf_rhs;
        for (size_t i = 0; i < depth; ++i)
        {
            lhs = wrap_once(lhs);
            rhs = wrap_once(rhs);
        }

        probes = 0;
        ASSERT_FALSE(lhs < rhs) << arm;
        ASSERT_EQ(probes, 2u) << arm;

        probes = 0;
        ASSERT_TRUE(lhs <= rhs) << arm;
        ASSERT_EQ(probes, 2u) << arm;
    };

    check("Array", [](const Field & f) { return Field{Array{f}}; });
    check("Tuple", [](const Field & f) { return Field{Tuple{f}}; });
    /// A `Map` element is a (key, value) pair, so this chain alternates `Map` and `Tuple` levels.
    check("Map", [](const Field & f) { return Field{Map{Field{Tuple{Field{UInt64{0}}, f}}}}; });
    check("Object", [](const Field & f) { Object o; o.emplace("k", f); return Field{o}; });
}


/// Equality and ordering of a container are separate relations: an aggregate-function state
/// implements equality while its ordering operators throw, so answering one by asking the other
/// would either break a working query or make a deliberately unordered value orderable.
GTEST_TEST(Field, ContainerOfAggregateStateComparesForEqualityButNotForOrder)
{
    /// Both sides carry the same `name`, because comparing states of two different aggregate
    /// functions for equality throws for an unrelated reason.
    auto state = [] { return Field{AggregateFunctionStateData{.name = "sum(UInt64)", .data = "some_state"}}; };

    const Field flat_lhs{Array{state()}};
    const Field flat_rhs{Array{state()}};
    const Field nested_lhs{Array{Field{Array{state()}}}};
    const Field nested_rhs{Array{Field{Array{state()}}}};

    ASSERT_TRUE(flat_lhs == flat_rhs);
    ASSERT_TRUE(nested_lhs == nested_rhs);

    expectOrderingThrows([&] { return flat_lhs < flat_rhs; });
    expectOrderingThrows([&] { return flat_lhs <= flat_rhs; });
    expectOrderingThrows([&] { return nested_lhs < nested_rhs; });
    expectOrderingThrows([&] { return nested_lhs <= nested_rhs; });
}


GTEST_TEST(Field, CompareFloat64)
{
    const Field one{Float64(1.0)};
    const Field two{Float64(2.0)};
    const Field one_again{Float64(1.0)};

    ASSERT_TRUE(one < two);
    ASSERT_FALSE(two < one);
    ASSERT_FALSE(one < one_again);

    ASSERT_TRUE(one <= two);
    ASSERT_FALSE(two <= one);
    ASSERT_TRUE(one <= one_again);

    ASSERT_TRUE(two > one);
    ASSERT_FALSE(one > two);
    ASSERT_FALSE(one > one_again);

    ASSERT_TRUE(two >= one);
    ASSERT_FALSE(one >= two);
    ASSERT_TRUE(one >= one_again);

    ASSERT_TRUE(one == one_again);
    ASSERT_FALSE(one == two);
    ASSERT_TRUE(one != two);

    /// The same for integers, to make sure the Float64 branch is not the odd one out.
    ASSERT_FALSE(Field(Int64(2)) <= Field(Int64(1)));
    ASSERT_FALSE(Field(Int64(1)) >= Field(Int64(2)));
}


GTEST_TEST(Field, CompareFloat64NaN)
{
    /// NaN is ordered after every number (nan_direction_hint == 1) and is equal to itself.
    const Field nan{std::numeric_limits<Float64>::quiet_NaN()};
    const Field nan_again{std::numeric_limits<Float64>::quiet_NaN()};
    const Field inf{std::numeric_limits<Float64>::infinity()};
    const Field one{Float64(1.0)};

    ASSERT_TRUE(one < nan);
    ASSERT_TRUE(inf < nan);
    ASSERT_FALSE(nan < one);
    ASSERT_FALSE(nan < nan_again);

    ASSERT_TRUE(one <= nan);
    ASSERT_FALSE(nan <= one);
    ASSERT_TRUE(nan <= nan_again);

    ASSERT_TRUE(nan > one);
    ASSERT_FALSE(one > nan);
    ASSERT_FALSE(nan > nan_again);

    ASSERT_TRUE(nan >= one);
    ASSERT_FALSE(one >= nan);
    ASSERT_TRUE(nan >= nan_again);

    ASSERT_TRUE(nan == nan_again);
    ASSERT_FALSE(nan == one);
}


GTEST_TEST(Field, CompareDifferentTypes)
{
    /// Fields of different types are ordered by Types::Which before any value comparison,
    /// so values don't matter across types; operator== / != short-circuit on differing Which.
    const Field i{Int64(999)};   /// Which::Int64 == 2
    const Field s{String("a")};  /// Which::String == 16

    ASSERT_TRUE(i < s);
    ASSERT_FALSE(s < i);

    ASSERT_TRUE(i <= s);
    ASSERT_FALSE(s <= i);

    ASSERT_TRUE(s > i);
    ASSERT_TRUE(s >= i);
    ASSERT_FALSE(i >= s);

    ASSERT_FALSE(i == s);
    ASSERT_TRUE(i != s);
    ASSERT_FALSE(Field(Int64(1)) == Field(UInt64(1)));  /// same value, different Which
    ASSERT_TRUE(Field(Int64(1)) != Field(UInt64(1)));
}


GTEST_TEST(Field, CompareUUID)
{
    /// UUID is a StrongTypedef<UInt128> with operator< but no operator<=, so the <= / >=
    /// branches compare toUnderType(); pin that the two forms stay consistent.
    const Field one{UUID(UInt128(1))};
    const Field two{UUID(UInt128(2))};
    const Field one_again{UUID(UInt128(1))};

    ASSERT_TRUE(one < two);
    ASSERT_FALSE(two < one);

    ASSERT_TRUE(one <= two);
    ASSERT_FALSE(two <= one);
    ASSERT_TRUE(one <= one_again);

    ASSERT_TRUE(two >= one);
    ASSERT_FALSE(one >= two);
    ASSERT_TRUE(one >= one_again);

    ASSERT_TRUE(one == one_again);
    ASSERT_FALSE(one == two);
}


GTEST_TEST(Field, RestoreFromDumpRoundTripsNestedAndQuotedContainers)
{
    /// The value shapes below cannot be built from SQL: the SET grammar accepts only a literal or a
    /// flat map of string literals, so a stateless test cannot reach a nested container, an array
    /// element or an aggregate state.
    auto round_trip = [](const Field & field) { return Field::restoreFromDump(field.dump()); };

    /// Nested containers. A Map element is always dumped as a nested Tuple_(...), so any non-empty
    /// map exercises this.
    {
        Array inner{Field{UInt64{1}}, Field{UInt64{2}}};
        Field nested_array{Array{Field{std::move(inner)}, Field{Tuple{Field{String{"x"}}, Field{Int64{-3}}}}}};
        ASSERT_EQ(round_trip(nested_array), nested_array);

        Field nested_map{Map{Field{Tuple{Field{String{"k"}}, Field{Map{Field{Tuple{Field{String{"a"}}, Field{String{"b"}}}}}}}}}};
        ASSERT_EQ(round_trip(nested_map), nested_map);
    }

    /// String elements holding the separators and the escape characters of the dump grammar.
    {
        Field hostile{Array{Field{String{"a,b]c)d'e\\f"}}, Field{String{"("}}, Field{String{"'"}}}};
        ASSERT_EQ(round_trip(hostile), hostile);
    }

    /// An aggregate state: the name may be parameterised, and the data is quoted but its brackets
    /// and commas are not escaped.
    {
        Field state{AggregateFunctionStateData{.name = "quantiles(0.5, 0.9)", .data = "a)b,c'd\\e"}};
        ASSERT_EQ(round_trip(state), state);

        Field states{Array{state, state}};
        ASSERT_EQ(round_trip(states), states);
    }

    /// Empty containers.
    {
        ASSERT_EQ(round_trip(Field{Array{}}), Field{Array{}});
        ASSERT_EQ(round_trip(Field{Tuple{}}), Field{Tuple{}});
        ASSERT_EQ(round_trip(Field{Map{}}), Field{Map{}});
    }

    /// A value that parses only partially is an error, not a silently truncated one: a hand written
    /// users.xml value of Map_('k':'v') must not restore as Map(String 'k').
    ASSERT_THROW(Field::restoreFromDump("Map_('k':'v')"), DB::Exception);
    ASSERT_THROW(Field::restoreFromDump("Array_['k':'v']"), DB::Exception);
    for (const char * dump : {"Decimal32_'1e0' x", "Decimal64_'1e0' x", "Decimal128_'1e0' x", "Decimal256_'1e0' x"})
        ASSERT_THROW(Field::restoreFromDump(dump), DB::Exception) << dump;
    ASSERT_THROW(Field::restoreFromDump("AggregateFunctionState_('sum' x, 'ab')"), DB::Exception);
    ASSERT_THROW(Field::restoreFromDump("AggregateFunctionState_('sum', 'ab' x)"), DB::Exception);
    ASSERT_THROW(Field::restoreFromDump("AggregateFunctionState_('sum', 'ab') x"), DB::Exception);

    /// A Map element is a key-value pair, so a dump that says otherwise must not restore: consumers
    /// index the element as a two element tuple.
    ASSERT_THROW(Field::restoreFromDump("Map_('k')"), DB::Exception);
    ASSERT_THROW(Field::restoreFromDump("Map_(Tuple_('k'))"), DB::Exception);

    /// A dump nests as deep as its text says, so the depth has to be bounded. Built as text
    /// directly: dumping a Field this deep would recurse before the parser is reached.
    {
        static constexpr size_t depth = 100000;
        String deep;
        deep.reserve(depth * 8 + 16);
        for (size_t i = 0; i < depth; ++i)
            deep += "Array_[";
        deep += "UInt64_1";
        deep.append(depth, ']');
        ASSERT_THROW(Field::restoreFromDump(deep), DB::Exception);
    }
}


/// A malformed binary Field that declares an arbitrarily deep nesting must be rejected with
/// TOO_DEEP_RECURSION, not run the reader past the stack guard page. The bytes are hand-built
/// because the write side also bounds depth, so a legitimately serialized value cannot be this deep.
GTEST_TEST(Field, ReadBinaryDeeplyNestedThrowsNotOverflow)
{
    WriteBufferFromOwnString wb;
    for (size_t i = 0; i < 500000; ++i)
    {
        writeBinary(UInt8(Field::Types::Array), wb);
        writeBinary(size_t(1), wb); /// one child
    }
    writeBinary(UInt8(Field::Types::Null), wb); /// leaf
    wb.finalize();

    ReadBufferFromString rb(wb.str());
    try
    {
        readFieldBinary(rb);
        FAIL() << "expected TOO_DEEP_RECURSION";
    }
    catch (const Exception & e)
    {
        ASSERT_EQ(e.code(), ErrorCodes::TOO_DEEP_RECURSION);
    }

    /// A shallow array still round-trips.
    WriteBufferFromOwnString ok_wb;
    writeFieldBinary(Field(Array{Field(UInt64(1)), Field(UInt64(2))}), ok_wb);
    ok_wb.finalize();
    ReadBufferFromString ok_rb(ok_wb.str());
    Field roundtrip = readFieldBinary(ok_rb);
    ASSERT_EQ(roundtrip.safeGet<Array>().size(), 2u);
}


/// A binary Decimal whose scale exceeds the type's maximum precision is rejected at the
/// deserialization boundary; otherwise the out-of-range scale overruns a fixed-size buffer in
/// the decimal text writer.
GTEST_TEST(Field, ReadBinaryDecimalOutOfRangeScaleThrows)
{
    WriteBufferFromOwnString wb;
    writeBinary(UInt8(Field::Types::Decimal64), wb);
    writeBinary(Int64(123), wb); /// value (Decimal<Int64> is a POD 8-byte payload)
    writeBinary(UInt32(1000), wb); /// scale far above max_precision<Decimal64> = 18
    wb.finalize();

    ReadBufferFromString rb(wb.str());
    try
    {
        readFieldBinary(rb);
        FAIL() << "expected ARGUMENT_OUT_OF_BOUND";
    }
    catch (const Exception & e)
    {
        ASSERT_EQ(e.code(), ErrorCodes::ARGUMENT_OUT_OF_BOUND);
    }

    /// A valid scale round-trips.
    WriteBufferFromOwnString ok_wb;
    writeFieldBinary(Field(DecimalField<Decimal64>(Decimal64(12345), 4)), ok_wb);
    ok_wb.finalize();
    ReadBufferFromString ok_rb(ok_wb.str());
    Field roundtrip = readFieldBinary(ok_rb);
    ASSERT_EQ(roundtrip.safeGet<DecimalField<Decimal64>>().getScale(), 4u);
}


/// The text `Field` dump reader `restoreFromDump` shares the out-of-range-scale problem with the
/// binary reader. The exponent form `Decimal64_'1e-1000'` builds a `DecimalField` with scale 1000 (the
/// `e`/`E` branch of `readDigits` bypasses the closing-quote check the plain-fraction form hits),
/// which an unfixed reader would hand to the decimal text writer. The scale must be rejected.
GTEST_TEST(Field, RestoreFromDumpDecimalOutOfRangeScaleThrows)
{
    try
    {
        Field::restoreFromDump("Decimal64_'1e-1000'");
        FAIL() << "expected ARGUMENT_OUT_OF_BOUND";
    }
    catch (const Exception & e)
    {
        ASSERT_EQ(e.code(), ErrorCodes::ARGUMENT_OUT_OF_BOUND);
    }

    /// An in-range exponent-form scale still round-trips.
    Field restored = Field::restoreFromDump("Decimal64_'1e-5'");
    ASSERT_EQ(restored.safeGet<DecimalField<Decimal64>>().getScale(), 5u);
}


/// A binary Map element must be a key-value tuple, as in the text dump reader.
GTEST_TEST(Field, ReadBinaryMapElementMustBeKeyValueTuple)
{
    const Field k{String{"k"}};
    const Field v{String{"v"}};
    for (const Field & element : {Field{Tuple{}}, Field{Tuple{k}}, Field{Tuple{k, v, v}}, k})
    {
        WriteBufferFromOwnString wb;
        writeFieldBinary(Field{Map{element}}, wb);
        wb.finalize();
        ReadBufferFromString rb(wb.str());
        try
        {
            readFieldBinary(rb);
            FAIL() << "expected INCORRECT_DATA for " << element.dump();
        }
        catch (const Exception & e)
        {
            ASSERT_EQ(e.code(), ErrorCodes::INCORRECT_DATA);
        }
    }

    const Field map{Map{Field{Tuple{k, v}}}};
    WriteBufferFromOwnString ok_wb;
    writeFieldBinary(map, ok_wb);
    ok_wb.finalize();
    ReadBufferFromString ok_rb(ok_wb.str());
    ASSERT_EQ(readFieldBinary(ok_rb), map);
}

static void expectRestoreFromDumpError(const std::string & dump, int code)
{
    try
    {
        Field::restoreFromDump(dump);
        FAIL() << "expected error " << code << " for " << dump;
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), code) << dump;
    }
}

GTEST_TEST(Field, RestoreFromDumpDecimalExtremeExponent)
{
    /// Negating `INT32_MIN` must not be reached.
    expectRestoreFromDumpError("Decimal64_'1e-2147483648'", ErrorCodes::ARGUMENT_OUT_OF_BOUND);
    /// The exponent sum overflows `int32_t` (only digits after the point decrease it).
    expectRestoreFromDumpError("Decimal64_'0.1e-2147483648'", ErrorCodes::CANNOT_PARSE_NUMBER);
    /// `scaleMultiplier` saturates beyond the precision, so `1 * max` must not be accepted as the value.
    expectRestoreFromDumpError("Decimal64_'1e100'", ErrorCodes::DECIMAL_OVERFLOW);
    expectRestoreFromDumpError("Decimal32_'1e2147483647'", ErrorCodes::DECIMAL_OVERFLOW);
    expectRestoreFromDumpError("Decimal256_'1e100'", ErrorCodes::DECIMAL_OVERFLOW);
    /// No digits at all.
    expectRestoreFromDumpError("Decimal64_'.'", ErrorCodes::CANNOT_PARSE_NUMBER);
    expectRestoreFromDumpError("Decimal64_'-'", ErrorCodes::CANNOT_PARSE_NUMBER);
    expectRestoreFromDumpError("Decimal64_''", ErrorCodes::CANNOT_PARSE_NUMBER);

    /// The largest exponents that fit still work, and zero takes any positive exponent.
    ASSERT_EQ(Field::restoreFromDump("Decimal64_'1e18'").safeGet<DecimalField<Decimal64>>().getValue(), Decimal64(1000000000000000000LL));
    ASSERT_EQ(Field::restoreFromDump("Decimal64_'1e-18'").safeGet<DecimalField<Decimal64>>().getScale(), 18u);
    ASSERT_EQ(Field::restoreFromDump("Decimal64_'0e2147483647'").safeGet<DecimalField<Decimal64>>().getValue(), Decimal64(0));
}

GTEST_TEST(Field, RestoreFromDumpDecimalMantissaOverflow)
{
    /// A mantissa that does not fit the native integer must not wrap (here to zero, skipping the exponent check).
    expectRestoreFromDumpError("Decimal32_'4294967296e2147483647'", ErrorCodes::ARGUMENT_OUT_OF_BOUND);
    expectRestoreFromDumpError("Decimal64_'18446744073709551616e2147483647'", ErrorCodes::ARGUMENT_OUT_OF_BOUND);
    expectRestoreFromDumpError("Decimal32_'2147483648'", ErrorCodes::ARGUMENT_OUT_OF_BOUND);
    expectRestoreFromDumpError("Decimal128_'170141183460469231731687303715884105728'", ErrorCodes::ARGUMENT_OUT_OF_BOUND);
    expectRestoreFromDumpError("Decimal256_'-57896044618658097711785492504343953926634992332820282019728792003956564819969'", ErrorCodes::ARGUMENT_OUT_OF_BOUND);

    /// The exponent must not wrap the wide types either.
    expectRestoreFromDumpError("Decimal128_'2e38'", ErrorCodes::DECIMAL_OVERFLOW);
    expectRestoreFromDumpError("Decimal128_'-18e37'", ErrorCodes::DECIMAL_OVERFLOW);
    expectRestoreFromDumpError("Decimal256_'6e76'", ErrorCodes::DECIMAL_OVERFLOW);
    expectRestoreFromDumpError("Decimal256_'-58e75'", ErrorCodes::DECIMAL_OVERFLOW);
    ASSERT_EQ(Field::restoreFromDump("Decimal128_'17e37'").safeGet<DecimalField<Decimal128>>().getValue(), Decimal128(Int128(17) * DecimalUtils::scaleMultiplier<Int128>(37)));
    ASSERT_EQ(Field::restoreFromDump("Decimal256_'-57e75'").safeGet<DecimalField<Decimal256>>().getValue().value, Int256(-57) * DecimalUtils::scaleMultiplier<Int256>(75));

    /// The full native range and the scale (trailing zeroes) round-trip through a dump.
    auto round_trip = []<typename T>(const DecimalField<T> & decimal)
    {
        const String dump = Field(decimal).dump();
        const auto restored = Field::restoreFromDump(dump).safeGet<DecimalField<T>>();
        EXPECT_EQ(restored.getValue(), decimal.getValue()) << dump;
        EXPECT_EQ(restored.getScale(), decimal.getScale()) << dump;
    };
    round_trip(DecimalField<Decimal32>(std::numeric_limits<Int32>::max(), 0));
    round_trip(DecimalField<Decimal32>(std::numeric_limits<Int32>::min(), 3));
    round_trip(DecimalField<Decimal64>(std::numeric_limits<Int64>::max(), 18));
    round_trip(DecimalField<Decimal64>(std::numeric_limits<Int64>::min(), 0));
    round_trip(DecimalField<Decimal128>(std::numeric_limits<Int128>::max(), 38));
    round_trip(DecimalField<Decimal128>(std::numeric_limits<Int128>::min(), 1));
    round_trip(DecimalField<Decimal256>(std::numeric_limits<Int256>::max(), 0));
    round_trip(DecimalField<Decimal256>(std::numeric_limits<Int256>::min(), 76));
    round_trip(DecimalField<Decimal64>(100, 2));
    round_trip(DecimalField<Decimal64>(100, 1));
    round_trip(DecimalField<Decimal64>(0, 3));
    round_trip(DecimalField<Decimal64>(-1000, 18));
    round_trip(DecimalField<Decimal512>(Decimal512(Int512(1) << 500), 100));
    round_trip(DecimalField<Decimal512>(Decimal512(-(Int512(1) << 400)), 0));

    /// A dump with bytes after the value is refused, for every width.
    expectRestoreFromDumpError("Decimal64_'1e1'junk", ErrorCodes::CANNOT_RESTORE_FROM_FIELD_DUMP);
    expectRestoreFromDumpError("Decimal256_'1e1'junk", ErrorCodes::CANNOT_RESTORE_FROM_FIELD_DUMP);
    expectRestoreFromDumpError("Decimal512_'1e1'junk", ErrorCodes::CANNOT_RESTORE_FROM_FIELD_DUMP);
}

/// The 512-bit values are stored on the heap, so that a `Field` does not grow for them.
GTEST_TEST(Field, WideValuesAreStoredOutOfLine)
{
    static_assert(sizeof(Field) <= 56);

    const UInt512 big = (UInt512(1) << 500) + 12345;
    const Int512 negative = -(Int512(1) << 400);
    const DecimalField<Decimal512> decimal(Decimal512(Int512(1) << 300), 100);

    Field a = big;
    ASSERT_EQ(a.getType(), Field::Types::UInt512);
    ASSERT_EQ(a.safeGet<UInt512>(), big);

    /// A copy has a value of its own.
    Field b = a;
    ASSERT_EQ(b.safeGet<UInt512>(), big);
    b.safeGet<UInt512>() += 1;
    ASSERT_EQ(b.safeGet<UInt512>(), big + 1);
    ASSERT_EQ(a.safeGet<UInt512>(), big);

    /// Another out-of-line type replaces the value.
    b = negative;
    ASSERT_EQ(b.getType(), Field::Types::Int512);
    ASSERT_EQ(b.safeGet<Int512>(), negative);

    /// A move takes over the allocation, so that it cannot throw, and leaves the source without a value.
    const Int512 * address = &b.safeGet<Int512>();
    Field c = std::move(b);
    ASSERT_EQ(c.safeGet<Int512>(), negative);
    ASSERT_EQ(&c.safeGet<Int512>(), address);
    /// The source is a `Null` like any other: not an infinity, equal to an empty `Field`, and its copy is a `Null`.
    /// NOLINTBEGIN(bugprone-use-after-move,hicpp-invalid-access-moved,clang-analyzer-cplusplus.Move)
    ASSERT_TRUE(b.isNull());
    ASSERT_FALSE(b.isPositiveInfinity());
    ASSERT_FALSE(b.isNegativeInfinity());
    ASSERT_TRUE(b == Field());
    const Field copy_of_moved_from = b;
    ASSERT_TRUE(copy_of_moved_from == Field());
    /// NOLINTEND(bugprone-use-after-move,hicpp-invalid-access-moved,clang-analyzer-cplusplus.Move)

    /// The same when the destination holds a value of another type.
    Field moved_to = String("a string");
    moved_to = std::move(c);
    ASSERT_EQ(moved_to.getType(), Field::Types::Int512);
    ASSERT_EQ(&moved_to.safeGet<Int512>(), address);
    ASSERT_TRUE(c.isNull()); /// NOLINT(bugprone-use-after-move,hicpp-invalid-access-moved,clang-analyzer-cplusplus.Move)

    /// A type stored in place replaces the value, and the other way around.
    moved_to = String("a string longer than the small string optimization of the standard library holds");
    ASSERT_EQ(moved_to.getType(), Field::Types::String);
    c = std::move(moved_to);
    ASSERT_EQ(c.getType(), Field::Types::String);
    c = decimal;
    ASSERT_EQ(c.getType(), Field::Types::Decimal512);
    ASSERT_EQ(c.safeGet<DecimalField<Decimal512>>().getValue(), decimal.getValue());
    ASSERT_EQ(c.safeGet<DecimalField<Decimal512>>().getScale(), 100u);

    /// An assignment of the same type, from a value and from a `Field`.
    a = UInt512(7);
    ASSERT_EQ(a.safeGet<UInt512>(), UInt512(7));
    a = Field(big);
    ASSERT_EQ(a.safeGet<UInt512>(), big);
    const Field & self = a;
    a = self;
    ASSERT_EQ(a.safeGet<UInt512>(), big);

    /// A reallocation of a vector moves the values.
    std::vector<Field> fields;
    for (size_t i = 0; i < 100; ++i)
        fields.emplace_back(big + i);
    for (size_t i = 0; i < 100; ++i)
        ASSERT_EQ(fields[i].safeGet<UInt512>(), big + i);

    /// Nested in a container, which is copied and destroyed by its own code.
    Field nested = Array{a, c, Field(negative), Field(UInt64(1))};
    Field nested_copy = nested;
    ASSERT_EQ(nested_copy.safeGet<Array>().size(), 4u);
    ASSERT_TRUE(nested_copy == nested);
    nested = Field();
    ASSERT_EQ(nested_copy.safeGet<Array>()[2].safeGet<Int512>(), negative);

    ASSERT_TRUE(Field(big) == Field(big));
    ASSERT_TRUE(Field(UInt512(1)) < Field(UInt512(2)));
    ASSERT_TRUE(Field(Int512(-2)) <= Field(Int512(-1)));
    ASSERT_FALSE(Field(decimal) < Field(decimal));
}

GTEST_TEST(Field, MoveBoolFieldBigEndian)
{
    Field f{true};
    ASSERT_EQ(f.getType(), Field::Types::Bool);
    ASSERT_EQ(f.safeGet<bool>(), true);
    ASSERT_EQ(f.safeGet<UInt64>(), 1);

    // On big endian platforms, before the change to properly cast the
    // storage type in Field::assignConcrete, this assignment would not
    // work and f would remain true for both f.safeGet<bool>() and
    // f.safeGet<UInt64>().
    // It happened because Bools are stored in UInt64 storage but because
    // of the improper cast, only the first byte of the storage was modified.
    // On little endian platforms, that happened to work since the first byte
    // holds the least significant bits of the UInt64 storage. But on big
    // endian platforms it only modified the most significant byte and left
    // the UInt64 value in memory unchanged.
    f = Field{false};
    ASSERT_EQ(f.getType(), Field::Types::Bool);
    ASSERT_EQ(f.safeGet<bool>(), false);
    ASSERT_EQ(f.safeGet<UInt64>(), 0);
}
