#include <gtest/gtest.h>

#include <Columns/ColumnNullable.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Core/Block.h>
#include <Core/ProtocolDefines.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/Serializations/SerializationInfoTuple.h>
#include <Formats/NativeReader.h>
#include <Formats/NativeWriter.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>

using namespace DB;

namespace
{

ColumnPtr makeSparseNullableInt64(size_t rows, size_t non_null_row, Int64 non_null_value)
{
    auto nested_values = ColumnInt64::create();
    auto null_map = ColumnUInt8::create();
    /// Row 0 in ColumnSparse values holds the default (NULL) for Nullable columns.
    nested_values->insertValue(0);
    null_map->insertValue(1);

    nested_values->insertValue(non_null_value);
    null_map->insertValue(0);

    auto sparse_offsets = ColumnUInt64::create();
    sparse_offsets->insertValue(non_null_row);

    auto nullable_values = ColumnNullable::create(std::move(nested_values), std::move(null_map));
    return ColumnSparse::create(std::move(nullable_values), std::move(sparse_offsets), rows);
}

ColumnPtr makeSparseInt64(size_t rows, size_t non_default_row, Int64 non_default_value)
{
    auto values = ColumnInt64::create();
    values->insertValue(0);
    values->insertValue(non_default_value);

    auto offsets = ColumnUInt64::create();
    offsets->insertValue(non_default_row);

    return ColumnSparse::create(std::move(values), std::move(offsets), rows);
}

ColumnPtr makeRepeatedString(size_t rows, const String & value)
{
    auto col = ColumnString::create();
    for (size_t i = 0; i < rows; ++i)
        col->insertData(value.data(), value.size());
    return col;
}

Block roundTripThroughNative(const SharedHeader & header, const Block & block, UInt64 wire_revision)
{
    WriteBufferFromOwnString out;
    NativeWriter(out, wire_revision, header).write(block);
    out.finalize();

    ReadBufferFromString in(out.str());
    return NativeReader(in, wire_revision).read();
}

}

TEST(NativeWriterNullableSparse, StripsSparseFromNullableInsideTupleForOldRevisions)
{
    constexpr size_t rows = 100;
    const DataTypePtr nullable_int_type = DB::make_intrusive<DataTypeNullable>(DB::make_intrusive<DataTypeInt64>());
    const DataTypePtr string_type = DB::make_intrusive<DataTypeString>();
    const DataTypePtr tuple_type = DB::make_intrusive<DataTypeTuple>(DataTypes{nullable_int_type, string_type}, Names{"a", "b"});

    auto tuple_col = ColumnTuple::create(Columns{makeSparseNullableInt64(rows, 7, 7), makeRepeatedString(rows, "x")});
    ColumnWithTypeAndName col(tuple_col, tuple_type, "t");
    auto header = std::make_shared<const Block>(Block{ColumnWithTypeAndName(tuple_type->createColumn(), tuple_type, "t")});
    Block block{col};

    for (UInt64 old_rev : {UInt64(54465), UInt64(DBMS_MIN_REVISION_WITH_NULLABLE_SPARSE_SERIALIZATION - 1)})
    {
        SCOPED_TRACE(old_rev);
        auto [serialization, info, result_col] = NativeWriter::getSerializationAndColumn(old_rev, col);
        ASSERT_TRUE(info != nullptr);
        EXPECT_FALSE(info->hasCustomSerialization());

        const auto * out_tuple = assert_cast<const ColumnTuple *>(result_col.get());
        EXPECT_FALSE(out_tuple->getColumnPtr(0)->isSparse());

        Block read_back = roundTripThroughNative(header, block, old_rev);
        ASSERT_EQ(read_back.rows(), rows);
        const auto & read_tuple = assert_cast<const ColumnTuple &>(*read_back.getByName("t").column);
        const auto & read_a = assert_cast<const ColumnNullable &>(read_tuple.getColumn(0));
        EXPECT_TRUE(read_a.isNullAt(6));
        EXPECT_FALSE(read_a.isNullAt(7));
        EXPECT_EQ(read_a.getNestedColumn().getInt(7), 7);
    }

    for (UInt64 new_rev : {UInt64(DBMS_MIN_REVISION_WITH_NULLABLE_SPARSE_SERIALIZATION), UInt64(DBMS_TCP_PROTOCOL_VERSION)})
    {
        SCOPED_TRACE(new_rev);
        auto [serialization, info, result_col] = NativeWriter::getSerializationAndColumn(new_rev, col);
        ASSERT_TRUE(info != nullptr);
        EXPECT_TRUE(info->hasCustomSerialization());

        const auto * out_tuple = assert_cast<const ColumnTuple *>(result_col.get());
        EXPECT_TRUE(out_tuple->getColumnPtr(0)->isSparse());

        Block read_back = roundTripThroughNative(header, block, new_rev);
        ASSERT_EQ(read_back.rows(), rows);
    }
}

TEST(NativeWriterNullableSparse, StripsNestedTupleNullableSparseAndPreservesNonNullableSparse)
{
    constexpr size_t rows = 50;
    const DataTypePtr nullable_int_type = DB::make_intrusive<DataTypeNullable>(DB::make_intrusive<DataTypeInt64>());
    const DataTypePtr int_type = DB::make_intrusive<DataTypeInt64>();
    const DataTypePtr inner_tuple_type = DB::make_intrusive<DataTypeTuple>(DataTypes{nullable_int_type, int_type}, Names{"a", "b"});
    const DataTypePtr outer_tuple_type = DB::make_intrusive<DataTypeTuple>(DataTypes{inner_tuple_type, int_type}, Names{"inner", "c"});

    auto inner_col = ColumnTuple::create(Columns{makeSparseNullableInt64(rows, 5, 99), makeSparseInt64(rows, 5, 42)});
    auto outer_col = ColumnTuple::create(Columns{inner_col, ColumnInt64::create(rows, 1)});
    ColumnWithTypeAndName col(outer_col, outer_tuple_type, "nt");

    auto [ser_old, info_old, res_old] = NativeWriter::getSerializationAndColumn(DBMS_MIN_REVISION_WITH_NULLABLE_SPARSE_SERIALIZATION - 1, col);
    ASSERT_TRUE(info_old != nullptr);
    /// Non-nullable sparse column `b` keeps its sparse serialization, while `a` is materialized.
    EXPECT_TRUE(info_old->hasCustomSerialization());
    const auto & out_outer = assert_cast<const ColumnTuple &>(*res_old);
    const auto & out_inner = assert_cast<const ColumnTuple &>(out_outer.getColumn(0));
    EXPECT_FALSE(out_inner.getColumnPtr(0)->isSparse());
    EXPECT_TRUE(out_inner.getColumnPtr(1)->isSparse());

    /// Below `DBMS_MIN_REVISION_WITH_SPARSE_SERIALIZATION`, both sparse representations are removed.
    auto [ser_ancient, info_ancient, res_ancient] = NativeWriter::getSerializationAndColumn(DBMS_MIN_REVISION_WITH_SPARSE_SERIALIZATION - 1, col);
    ASSERT_TRUE(info_ancient != nullptr);
    EXPECT_FALSE(info_ancient->hasCustomSerialization());
    const auto & anc_inner = assert_cast<const ColumnTuple &>(assert_cast<const ColumnTuple &>(*res_ancient).getColumn(0));
    EXPECT_FALSE(anc_inner.getColumnPtr(0)->isSparse());
    EXPECT_FALSE(anc_inner.getColumnPtr(1)->isSparse());
}

TEST(NativeWriterNullableSparse, StripsInsideReplicatedTupleAndTopLevelNullable)
{
    constexpr size_t rows = 20;
    const DataTypePtr nullable_int_type = DB::make_intrusive<DataTypeNullable>(DB::make_intrusive<DataTypeInt64>());
    const DataTypePtr string_type = DB::make_intrusive<DataTypeString>();
    const DataTypePtr tuple_type = DB::make_intrusive<DataTypeTuple>(DataTypes{nullable_int_type, string_type}, Names{"a", "b"});

    auto tuple_col = ColumnTuple::create(Columns{makeSparseNullableInt64(10, 3, 123), makeRepeatedString(10, "ok")});
    auto indexes = ColumnUInt64::create();
    for (size_t i = 0; i < rows; ++i)
        indexes->insertValue(i % 10);
    auto rep_col = ColumnReplicated::create(std::move(tuple_col), std::move(indexes));

    ColumnWithTypeAndName col(rep_col, tuple_type, "rep_t");
    auto [ser, info, res_col] = NativeWriter::getSerializationAndColumn(DBMS_MIN_REVISION_WITH_NULLABLE_SPARSE_SERIALIZATION - 1, col);
    ASSERT_TRUE(info != nullptr);
    /// The outer `Replicated` wrapper is still supported at this revision (54482), so the tuple
    /// serialization info remains custom even after stripping sparse encoding from element `a`.
    EXPECT_TRUE(info->hasCustomSerialization());
    const auto & out_rep = assert_cast<const ColumnReplicated &>(*res_col);
    const auto & out_tuple = assert_cast<const ColumnTuple &>(*out_rep.getNestedColumn());
    EXPECT_FALSE(out_tuple.getColumnPtr(0)->isSparse());
    EXPECT_EQ(info->getKindStack().back(), ISerialization::Kind::REPLICATED);

    ColumnWithTypeAndName top_nullable(makeSparseNullableInt64(rows, 7, 7), nullable_int_type, "n");
    auto [ser_n, info_n, res_n] = NativeWriter::getSerializationAndColumn(DBMS_MIN_REVISION_WITH_NULLABLE_SPARSE_SERIALIZATION - 1, top_nullable);
    ASSERT_TRUE(info_n != nullptr);
    EXPECT_FALSE(info_n->hasCustomSerialization());
    EXPECT_FALSE(res_n->isSparse());
}
