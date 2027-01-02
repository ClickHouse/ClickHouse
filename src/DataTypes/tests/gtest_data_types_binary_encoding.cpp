#include <gtest/gtest.h>
#include <Formats/FormatSettings.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnObject.h>
#include <Core/Field.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypeFunction.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypeSet.h>
#include <DataTypes/DataTypeInterval.h>
#include <DataTypes/DataTypeIPv4andIPv6.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypesCache.h>
#include <DataTypes/Utils.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/registerAggregateFunctions.h>
#include <IO/WriteBufferFromString.h>
#include <IO/ReadBufferFromString.h>
#include <Common/DateLUT.h>
#include <Common/tests/gtest_global_register.h>
#include <Common/SipHash.h>

using namespace DB;

namespace DB::ErrorCodes
{
extern const int UNSUPPORTED_METHOD;
}


static void check(const DataTypePtr & type)
{
//    std::cerr << "Check " << type->getName() << "\n";
    WriteBufferFromOwnString ostr;
    encodeDataType(type, ostr);
    ReadBufferFromString istr(ostr.str());
    DataTypePtr decoded_type = decodeDataType(istr);
    ASSERT_TRUE(istr.eof());
    ASSERT_EQ(type->getName(), decoded_type->getName());
    ASSERT_TRUE(type->equals(*decoded_type));
}

GTEST_TEST(DataTypesBinaryEncoding, EncodeAndDecode)
{
    tryRegisterAggregateFunctions();
    check(make_intrusive<DataTypeNothing>());
    check(make_intrusive<DataTypeInt8>());
    check(make_intrusive<DataTypeUInt8>());
    check(make_intrusive<DataTypeInt16>());
    check(make_intrusive<DataTypeUInt16>());
    check(make_intrusive<DataTypeInt32>());
    check(make_intrusive<DataTypeUInt32>());
    check(make_intrusive<DataTypeInt64>());
    check(make_intrusive<DataTypeUInt64>());
    check(make_intrusive<DataTypeInt128>());
    check(make_intrusive<DataTypeUInt128>());
    check(make_intrusive<DataTypeInt256>());
    check(make_intrusive<DataTypeUInt256>());
    check(make_intrusive<DataTypeFloat32>());
    check(make_intrusive<DataTypeFloat64>());
    check(make_intrusive<DataTypeDate>());
    check(make_intrusive<DataTypeDate32>());
    check(make_intrusive<DataTypeDateTime>());
    check(make_intrusive<DataTypeDateTime>("EST"));
    check(make_intrusive<DataTypeDateTime>("CET"));
    check(make_intrusive<DataTypeDateTime64>(3));
    check(make_intrusive<DataTypeDateTime64>(3, "EST"));
    check(make_intrusive<DataTypeDateTime64>(3, "CET"));
    check(make_intrusive<DataTypeString>());
    check(make_intrusive<DataTypeFixedString>(10));
    check(DataTypeFactory::instance().get("Enum8('a' = 1, 'b' = 2, 'c' = 3, 'd' = -128)"));
    check(DataTypeFactory::instance().get("Enum16('a' = 1, 'b' = 2, 'c' = 3, 'd' = -1000)"));
    check(make_intrusive<DataTypeDecimal32>(8, 6));
    check(make_intrusive<DataTypeDecimal64>(16, 6));
    check(make_intrusive<DataTypeDecimal128>(32, 6));
    check(make_intrusive<DataTypeDecimal256>(64, 6));
    check(make_intrusive<DataTypeDecimal512>(128, 6));
    check(make_intrusive<DataTypeUUID>());
    check(DataTypeFactory::instance().get("Array(UInt32)"));
    check(DataTypeFactory::instance().get("Array(Array(Array(UInt32)))"));
    check(DataTypeFactory::instance().get("Tuple(UInt32, String, UUID)"));
    check(DataTypeFactory::instance().get("Tuple(UInt32, String, Tuple(UUID, Date, IPv4))"));
    check(DataTypeFactory::instance().get("Tuple(c1 UInt32, c2 String, c3 UUID)"));
    check(DataTypeFactory::instance().get("Tuple(c1 UInt32, c2 String, c3 Tuple(c4 UUID, c5 Date, c6 IPv4))"));
    check(make_intrusive<DataTypeSet>());
    check(make_intrusive<DataTypeInterval>(IntervalKind::Kind::Nanosecond));
    check(make_intrusive<DataTypeInterval>(IntervalKind::Kind::Microsecond));
    check(DataTypeFactory::instance().get("Nullable(UInt32)"));
    check(DataTypeFactory::instance().get("Nullable(Nothing)"));
    check(DataTypeFactory::instance().get("Nullable(UUID)"));
    check(make_intrusive<DataTypeFunction>(
        DataTypes{
            make_intrusive<DataTypeInt8>(),
            make_intrusive<DataTypeDate>(),
            DataTypeFactory::instance().get("Array(Array(Array(UInt32)))")},
        DataTypeFactory::instance().get("Tuple(c1 UInt32, c2 String, c3 UUID)")));
    DataTypes argument_types = {make_intrusive<DataTypeUInt64>()};
    Array parameters = {Field(0.1), Field(0.2)};
    AggregateFunctionProperties properties;
    AggregateFunctionPtr function = AggregateFunctionFactory::instance().get("quantiles", NullsAction::EMPTY, argument_types, parameters, properties);
    check(make_intrusive<DataTypeAggregateFunction>(function, argument_types, parameters));
    check(make_intrusive<DataTypeAggregateFunction>(function, argument_types, parameters, 2));
    check(DataTypeFactory::instance().get("AggregateFunction(sum, UInt64)"));
    check(DataTypeFactory::instance().get("AggregateFunction(quantiles(0.5, 0.9), UInt64)"));
    check(DataTypeFactory::instance().get("AggregateFunction(sequenceMatch('(?1)(?2)'), Date, UInt8, UInt8)"));
    check(DataTypeFactory::instance().get("AggregateFunction(sumMapFiltered([1, 4, 8]), Array(UInt64), Array(UInt64))"));
    check(DataTypeFactory::instance().get("LowCardinality(UInt32)"));
    check(DataTypeFactory::instance().get("LowCardinality(Nullable(String))"));
    check(DataTypeFactory::instance().get("Map(String, UInt32)"));
    check(DataTypeFactory::instance().get("Map(String, Map(String, Map(String, UInt32)))"));
    check(make_intrusive<DataTypeIPv4>());
    check(make_intrusive<DataTypeIPv6>());
    check(DataTypeFactory::instance().get("Variant(String, UInt32, Date32)"));
    check(make_intrusive<DataTypeDynamic>());
    check(make_intrusive<DataTypeDynamic>(10));
    check(make_intrusive<DataTypeDynamic>(ColumnDynamic::MAX_DYNAMIC_TYPES_LIMIT));
    check(DataTypeFactory::instance().get("Bool"));
    check(DataTypeFactory::instance().get("SimpleAggregateFunction(sum, UInt64)"));
    check(DataTypeFactory::instance().get("SimpleAggregateFunction(maxMap, Tuple(Array(UInt32), Array(UInt32)))"));
    check(DataTypeFactory::instance().get("SimpleAggregateFunction(groupArrayArray(19), Array(UInt64))"));
    check(DataTypeFactory::instance().get("Nested(a UInt32, b UInt32)"));
    check(DataTypeFactory::instance().get("Nested(a UInt32, b Nested(c String, d Nested(e Date)))"));
    check(DataTypeFactory::instance().get("Ring"));
    check(DataTypeFactory::instance().get("Point"));
    check(DataTypeFactory::instance().get("Polygon"));
    check(DataTypeFactory::instance().get("MultiPolygon"));
    check(DataTypeFactory::instance().get("MultiPoint"));
    check(DataTypeFactory::instance().get("Tuple(Map(LowCardinality(String), Array(AggregateFunction(2, quantiles(0.1, 0.2), Float32))), Array(Array(Tuple(UInt32, Tuple(a Map(String, String), b Nullable(Date), c Variant(Tuple(g String, d Array(UInt32)), Date, Map(String, String)))))))"));
    check(DataTypeFactory::instance().get("JSON"));
    check(DataTypeFactory::instance().get("JSON(max_dynamic_paths=10)"));
    check(DataTypeFactory::instance().get("JSON(max_dynamic_paths=10, max_dynamic_types=10, a.b.c UInt32, SKIP a.c, b.g String, SKIP l.d.f)"));
}

/// The name of a `DateTime` without an explicit time zone does not tell its time zone.
GTEST_TEST(DataTypesBinaryEncoding, ImplicitTimeZone)
{
    tryRegisterAggregateFunctions();

    const auto & default_time_zone = DateLUT::instance();
    const auto & other_time_zone = DateLUT::instance(getDateLUTTimeZone(default_time_zone) == "Asia/Tokyo" ? "CET" : "Asia/Tokyo");

    auto encode = [](const DataTypePtr & type, UInt64 version)
    {
        WriteBufferFromOwnString out;
        encodeDataType(type, out, DataTypeBinaryEncodingVersion(version));
        return out.str();
    };

    auto make_types = [](const DateLUTImpl & time_zone)
    {
        const TimezoneMixin implicit_time_zone(time_zone);
        DataTypes types{make_intrusive<DataTypeDateTime>(implicit_time_zone), make_intrusive<DataTypeDateTime64>(3, implicit_time_zone)};
        for (size_t i = 0; i < 2; ++i)
        {
            types.push_back(make_intrusive<DataTypeArray>(types[i]));
            AggregateFunctionProperties properties;
            auto function = AggregateFunctionFactory::instance().get("max", NullsAction::EMPTY, {types[i]}, {}, properties);
            types.push_back(make_intrusive<DataTypeAggregateFunction>(function, DataTypes{types[i]}, Array{}));
            types.push_back(createSimpleAggregateFunctionType(function, {types[i]}, {}));
        }
        return types;
    };

    const auto types = make_types(other_time_zone);
    const auto default_types = make_types(default_time_zone);
    for (size_t i = 0; i < types.size(); ++i)
    {
        const auto & type = types[i];
        SCOPED_TRACE(type->getName());
        /// Every release reads version 0 and the data without a version, so their bytes cannot change.
        EXPECT_EQ(encode(type, 0), encode(default_types[i], 0));
        EXPECT_EQ(encodeDataType(type), encode(type, 0));
        EXPECT_EQ(encode(default_types[i], 1), encode(default_types[i], 0));

        const auto bytes = encode(type, 1);
        EXPECT_NE(bytes, encode(type, 0));

        ReadBufferFromString in(bytes);
        const auto decoded_type = decodeDataType(in);
        EXPECT_TRUE(in.eof());
        EXPECT_EQ(decoded_type->getName(), type->getName());
        EXPECT_EQ(encode(decoded_type, 1), bytes);
        EXPECT_FALSE(hasImplicitTimeZoneOtherThan(*decoded_type, getDateLUTTimeZone(other_time_zone)));
    }
}

GTEST_TEST(DataTypesCache, GetSerializationFromDeepType)
{
    DataTypePtr type = make_intrusive<DataTypeUInt8>();
    for (size_t i = 0; i < 301; ++i)
        type = make_intrusive<DataTypeArray>(type);

    EXPECT_NE(getDataTypesCache().getSerialization(type->getName(), type), nullptr);
}

GTEST_TEST(DataTypesCache, SerializeDeepDynamicValue)
{
    /// Use a distinct type for each check so every lookup starts with a cold cache.
    for (size_t case_no = 0; case_no < 4; ++case_no)
    {
        Field field = UInt64(1);
        for (size_t i = 0; i < 301 + case_no; ++i)
            field = Array{std::move(field)};

        auto type = make_intrusive<DataTypeDynamic>(case_no % 2);
        auto column = type->createColumn();
        column->insert(field);

        WriteBufferFromOwnString ostr;
        if (case_no < 2)
            EXPECT_NO_THROW(type->getDefaultSerialization()->serializeForHashCalculation(*column, 0, ostr));
        else
            EXPECT_NO_THROW(type->getDefaultSerialization()->serializeBinary(*column, 0, ostr, {}));
    }
}

GTEST_TEST(DataTypesCache, HashDeepObjectSharedValue)
{
    DataTypePtr type = make_intrusive<DataTypeUInt16>();
    for (size_t i = 0; i < 301; ++i)
        type = make_intrusive<DataTypeArray>(type);

    /// Populate shared data directly so serializing a `Dynamic` field does not warm the cache.
    WriteBufferFromOwnString out;
    encodeDataType(type, out);
    type->getDefaultSerialization()->serializeBinary(type->getDefault(), out, {});
    auto object = ColumnObject::create({}, 0, 0);
    auto [paths, values] = object->getSharedDataPathsAndValues();
    paths->insertData("a", 1);
    values->insertData(out.str().data(), out.str().size());
    object->getSharedDataOffsets().push_back(1);

    SipHash hash;
    EXPECT_NO_THROW(object->updateHashWithValue(0, hash));
}

GTEST_TEST(DataTypesCache, RoundTripDeepDynamicField)
{
    /// Nested `String` arrays are not used by other tests, so each depth below starts with a cold cache.
    auto make_field = [](size_t depth)
    {
        Field field = String("a");
        for (size_t i = 0; i < depth; ++i)
            field = Array{std::move(field)};
        return field;
    };

    auto serialization = make_intrusive<DataTypeDynamic>()->getDefaultSerialization();

    /// `serializeBinary(const Field &)` with a cold cache, then read the value back.
    {
        Field field = make_field(301);
        WriteBufferFromOwnString out;
        ASSERT_NO_THROW(serialization->serializeBinary(field, out, {}));

        ReadBufferFromString in(out.str());
        Field result;
        ASSERT_NO_THROW(serialization->deserializeBinary(result, in, {}));
        EXPECT_TRUE(result == field);
    }

    /// `deserializeBinary(Field &)` with a cold cache: encode the value directly, bypassing the cache.
    {
        DataTypePtr type = make_intrusive<DataTypeString>();
        for (size_t i = 0; i < 302; ++i)
            type = make_intrusive<DataTypeArray>(type);

        Field field = make_field(302);
        WriteBufferFromOwnString out;
        encodeDataType(type, out);
        type->getDefaultSerialization()->serializeBinary(field, out, {});

        ReadBufferFromString in(out.str());
        Field result;
        ASSERT_NO_THROW(serialization->deserializeBinary(result, in, {}));
        EXPECT_TRUE(result == field);
    }
}
