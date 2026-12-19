#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/FilterDescription.h>
#include <Columns/IColumn.h>
#include <Common/Exception.h>
#include <Common/FieldVisitorToString.h>
#include <Common/assert_cast.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesDecimal.h>

#include <functional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

constexpr size_t num_rows = 100;

/// The types whose columns refer to the memory of the source in `slice` (alone and inside each other),
/// and `Variant`, whose columns copy the range.
const char * const type_names[] =
{
    "UInt64",
    "UInt16",
    "Decimal(18, 3)",
    "FixedString(3)",
    "String",
    "Nullable(UInt64)",
    "Nullable(String)",
    "Array(UInt64)",
    "Array(String)",
    "Array(Nullable(String))",
    "Array(Array(UInt16))",
    "Tuple(UInt64, String)",
    "Tuple(a Nullable(UInt64), b Array(String))",
    "Map(String, UInt64)",
    "LowCardinality(String)",
    "LowCardinality(Nullable(String))",
    "Array(LowCardinality(String))",
    "Variant(String, UInt64)",
    "Array(Variant(String, UInt64))",
};

Field valueOf(const DataTypePtr & type, size_t seed)
{
    switch (type->getTypeId())
    {
        case TypeIndex::UInt64:
            return static_cast<UInt64>(seed * 7 + 1);
        case TypeIndex::UInt16:
            return static_cast<UInt64>(seed % 65536);
        case TypeIndex::Decimal64:
            return DecimalField<Decimal64>(static_cast<Int64>(seed) - 50, getDecimalScale(*type));
        case TypeIndex::FixedString:
            return std::to_string(seed % 1000);
        case TypeIndex::String:
            return seed % 7 == 0 ? String() : String(seed % 5, static_cast<char>('a' + seed % 26)) + std::to_string(seed);
        case TypeIndex::Nullable:
            return seed % 3 == 0 ? Field() : valueOf(assert_cast<const DataTypeNullable &>(*type).getNestedType(), seed);
        case TypeIndex::LowCardinality:
            return valueOf(assert_cast<const DataTypeLowCardinality &>(*type).getDictionaryType(), seed % 17);
        case TypeIndex::Array:
        {
            const auto & nested = assert_cast<const DataTypeArray &>(*type).getNestedType();
            Array res;
            for (size_t i = 0; i < seed % 4; ++i)
                res.push_back(valueOf(nested, seed * 10 + i));
            return res;
        }
        case TypeIndex::Tuple:
        {
            const auto & elements = assert_cast<const DataTypeTuple &>(*type).getElements();
            Tuple res;
            for (size_t i = 0; i < elements.size(); ++i)
                res.push_back(valueOf(elements[i], seed + i));
            return res;
        }
        case TypeIndex::Map:
        {
            const auto & map_type = assert_cast<const DataTypeMap &>(*type);
            Map res;
            for (size_t i = 0; i < seed % 3; ++i)
                res.push_back(Tuple{valueOf(map_type.getKeyType(), seed * 10 + i), valueOf(map_type.getValueType(), seed + i)});
            return res;
        }
        case TypeIndex::Variant:
        {
            const auto & variants = assert_cast<const DataTypeVariant &>(*type).getVariants();
            return seed % 3 == 0 ? Field() : valueOf(variants[seed % variants.size()], seed);
        }
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "No values of type {} in the test", type->getName());
    }
}

ColumnPtr createColumn(const String & type_name)
{
    auto type = DataTypeFactory::instance().get(type_name);
    auto column = type->createColumn();
    for (size_t row = 0; row < num_rows; ++row)
        column->insert(valueOf(type, row));
    return column;
}

MutableColumnPtr copyOf(const IColumn & column)
{
    auto res = column.cloneEmpty();
    res->insertRangeFrom(column, 0, column.size());
    return res;
}

::testing::AssertionResult equalColumns(const IColumn & actual, const IColumn & expected)
{
    if (actual.getName() != expected.getName())
        return ::testing::AssertionFailure() << "a column " << actual.getName() << " instead of " << expected.getName();
    if (actual.size() != expected.size())
        return ::testing::AssertionFailure() << actual.size() << " rows instead of " << expected.size();
    for (size_t row = 0; row < expected.size(); ++row)
    {
        if (actual[row] != expected[row])
            return ::testing::AssertionFailure() << "row " << row << ": " << applyVisitor(FieldVisitorToString(), actual[row])
                << " instead of " << applyVisitor(FieldVisitorToString(), expected[row]);
    }
    return ::testing::AssertionSuccess();
}

const std::pair<size_t, size_t> ranges[] = {{0, num_rows}, {0, 0}, {0, 40}, {30, 50}, {60, 40}, {99, 1}, {num_rows, 0}};

IColumn::Filter filterFor(size_t rows)
{
    IColumn::Filter filter(rows);
    for (size_t row = 0; row < rows; ++row)
        filter[row] = row % 3 != 0;
    return filter;
}

using Modification = std::function<void(IColumn & column, const IColumn & source)>;

/// What a query can do to a column that it has got: the modifications that append, and the ones that change the rows in place.
const std::pair<const char *, Modification> modifications[] =
{
    {"insertDefault", [](IColumn & column, const IColumn &) { column.insertDefault(); }},
    {"insertManyDefaults", [](IColumn & column, const IColumn &) { column.insertManyDefaults(3); }},
    {"insertFrom", [](IColumn & column, const IColumn & source) { column.insertFrom(source, 5); }},
    {"insertManyFrom", [](IColumn & column, const IColumn & source) { column.insertManyFrom(source, 5, 3); }},
    {"insertRangeFrom", [](IColumn & column, const IColumn & source) { column.insertRangeFrom(source, 1, 10); }},
    {"popBack", [](IColumn & column, const IColumn & source)
        {
            if (!column.empty())
                column.popBack(1);
            column.insertFrom(source, 5);
        }},
    {"popBack of everything", [](IColumn & column, const IColumn & source)
        {
            column.popBack(column.size());
            column.insertRangeFrom(source, 1, 10);
        }},
    {"filter", [](IColumn & column, const IColumn &) { column.filter(filterFor(column.size())); }},
    {"filter and insertFrom", [](IColumn & column, const IColumn & source)
        {
            column.filter(filterFor(column.size()));
            column.insertFrom(source, 5);
        }},
    {"expand", [](IColumn & column, const IColumn &)
        {
            /// Every row is followed by a row that the mask leaves out. Such rows have unspecified values, so remove them again.
            IColumn::Filter mask(column.size() * 2);
            for (size_t row = 0; row < mask.size(); ++row)
                mask[row] = row % 2 == 0;
            column.expand(mask, false);
            column.filter(mask);
        }},
    {"reserve", [](IColumn & column, const IColumn &) { column.reserve(column.size() + 100); }},
    {"shrinkToFit", [](IColumn & column, const IColumn & source)
        {
            column.shrinkToFit();
            column.insertFrom(source, 5);
        }},
    {"ensureOwnership", [](IColumn & column, const IColumn &) { column.ensureOwnership(); }},
};

}

TEST(ColumnSlice, EqualsCut)
{
    for (const auto * type_name : type_names)
    {
        SCOPED_TRACE(type_name);
        auto source = createColumn(type_name);
        auto reference = copyOf(*source);

        for (const auto & [start, length] : ranges)
        {
            SCOPED_TRACE(fmt::format("rows [{}, {})", start, start + length));
            auto slice = source->slice(start, length);
            auto expected = source->cut(start, length);
            ASSERT_TRUE(equalColumns(*slice, *expected));

            /// The whole column is the column itself, as in `cut`.
            EXPECT_EQ(slice.get() == source.get(), start == 0 && length == num_rows);

            /// What reads the column reads the same.
            auto filter = filterFor(length);
            EXPECT_TRUE(equalColumns(*slice->filter(filter, -1), *expected->filter(filter, -1)));
            EXPECT_TRUE(equalColumns(*slice->cloneResized(length + 2), *expected->cloneResized(length + 2)));
            EXPECT_TRUE(equalColumns(*slice->cloneResized(length / 2), *expected->cloneResized(length / 2)));
            /// A slice of `LowCardinality` shares the dictionary, and `cut` of what contains it makes a dictionary of the range.
            if (!std::string_view(type_name).contains("LowCardinality"))
                EXPECT_EQ(slice->byteSize(), expected->byteSize());
            /// A slice counts the memory that it refers to. What holds columns and decides by their memory
            /// (a join or a sort that spills to disk) sees no less than it would see for a copy of the rows.
            EXPECT_GE(slice->allocatedBytes(), slice->byteSize());
            for (size_t row = 0; row < length; ++row)
                ASSERT_EQ(slice->compareAt(row, row, *expected, 1), 0);

            /// A slice of a slice.
            if (length >= 4)
            {
                EXPECT_TRUE(equalColumns(*slice->slice(1, length - 2), *source->cut(start + 1, length - 2)));
                EXPECT_TRUE(equalColumns(*slice->slice(0, length - 1), *source->cut(start, length - 1)));
                EXPECT_TRUE(equalColumns(*slice->slice(1, length - 2)->slice(1, 1), *source->cut(start + 2, 1)));
            }
        }

        EXPECT_THROW((void)source->slice(num_rows - 10, 20), Exception);
        EXPECT_TRUE(equalColumns(*source, *reference));
    }
}

/// Whatever is done to a slice after `IColumn::mutate`, it gives what it gives for a copy of the rows,
/// and the source column stays intact: `mutate` copies the memory that the slice refers to.
TEST(ColumnSlice, ModificationsDoNotReachTheSource)
{
    for (const auto * type_name : type_names)
    {
        SCOPED_TRACE(type_name);
        auto source = createColumn(type_name);
        auto reference = copyOf(*source);

        for (const auto & [start, length] : ranges)
        {
            SCOPED_TRACE(fmt::format("rows [{}, {})", start, start + length));
            for (const auto & [name, modify] : modifications)
            {
                SCOPED_TRACE(name);

                auto expected = copyOf(*source->cut(start, length));
                try
                {
                    modify(*expected, *reference);
                }
                catch (const Exception &)
                {
                    /// The column does not support the modification at all, e.g. `expand` of a `Map`.
                    continue;
                }

                auto slice = IColumn::mutate(source->slice(start, length));
                /// Nothing refers to the source anymore.
                ASSERT_EQ(source->use_count(), 1);
                modify(*slice, *source);
                ASSERT_TRUE(equalColumns(*slice, *expected));
                ASSERT_TRUE(equalColumns(*source, *reference));

                /// The same when the slice is taken from a slice.
                if (length >= 2)
                {
                    auto expected_inner = copyOf(*source->cut(start + 1, length - 1));
                    modify(*expected_inner, *reference);

                    auto inner = IColumn::mutate(source->slice(start, length)->slice(1, length - 1));
                    modify(*inner, *source);
                    ASSERT_TRUE(equalColumns(*inner, *expected_inner));
                    ASSERT_TRUE(equalColumns(*source, *reference));
                }
            }
        }
    }
}

/// A slice must be modified only after `IColumn::mutate`, and the non-constant accessors of the columns assert that
/// in debug builds. The methods that move the rows of a column in place do not depend on it: they never write
/// to the memory of another column, also for a slice that was made mutable without `mutate`.
TEST(ColumnSlice, InPlaceMethodsDoNotWriteToTheSource)
{
    for (const auto * type_name : type_names)
    {
        SCOPED_TRACE(type_name);
        auto source = createColumn(type_name);
        auto reference = copyOf(*source);

        for (const auto & [start, length] : ranges)
        {
            SCOPED_TRACE(fmt::format("rows [{}, {})", start, start + length));
            for (const auto & [name, modify] : modifications)
            {
                if (name != std::string_view("filter") && name != std::string_view("expand") && name != std::string_view("ensureOwnership"))
                    continue;
                SCOPED_TRACE(name);

                auto expected = copyOf(*source->cut(start, length));
                try
                {
                    modify(*expected, *reference);
                }
                catch (const Exception &)
                {
                    /// The column does not support the modification at all, e.g. `expand` of a `Map`.
                    continue;
                }

                auto slice = source->slice(start, length);
                /// The whole column is the column itself: it has another owner here.
                if (slice.get() == source.get())
                    continue;

                modify(slice->assumeMutableRef(), *source);
                ASSERT_TRUE(equalColumns(*slice, *expected));
                ASSERT_TRUE(equalColumns(*source, *reference));
            }
        }
    }
}

/// A slice keeps the memory of the source alive, also when the source is a slice itself.
TEST(ColumnSlice, OutlivesTheSource)
{
    for (const auto * type_name : type_names)
    {
        SCOPED_TRACE(type_name);
        auto source = createColumn(type_name);
        auto expected = copyOf(*source->cut(31, 20));

        auto slice = source->slice(10, 60);
        auto inner = slice->slice(20, 30);
        source.reset();
        slice.reset();
        inner = inner->slice(1, 20);
        ASSERT_TRUE(equalColumns(*inner, *expected));

        auto mutable_inner = IColumn::mutate(std::move(inner));
        mutable_inner->insertDefault();
        expected->insertDefault();
        ASSERT_TRUE(equalColumns(*mutable_inner, *expected));
    }
}

TEST(ColumnSlice, RefersToTheMemoryOfTheSource)
{
    {
        auto source = createColumn("UInt64");
        const UInt64 * source_data = assert_cast<const ColumnUInt64 &>(*source).getData().data();
        EXPECT_EQ(source->use_count(), 1);

        auto slice = source->slice(10, 20);
        EXPECT_EQ(assert_cast<const ColumnUInt64 &>(*slice).getData().data(), source_data + 10);
        EXPECT_EQ(source->use_count(), 2);

        /// It has allocated nothing, and it counts the memory of its rows, so it has nothing to give back.
        EXPECT_EQ(slice->allocatedBytes(), 20 * sizeof(UInt64));
        EXPECT_EQ(slice->allocatedBytes(), slice->byteSize());

        /// A slice of the slice refers to the source directly, through what already keeps the source alive.
        auto inner = slice->slice(5, 10);
        EXPECT_EQ(assert_cast<const ColumnUInt64 &>(*inner).getData().data(), source_data + 15);
        EXPECT_EQ(source->use_count(), 2);
        EXPECT_EQ(slice->use_count(), 1);

        /// A slice is not filtered in place: what filters it writes the rows that pass to a new column.
        EXPECT_FALSE(canInplaceFilter(slice));
        EXPECT_TRUE(slice->refersToBorrowedMemory());

        /// `mutate` copies the values: what it returns can be modified in place.
        auto mutable_slice = IColumn::mutate(std::move(slice));
        EXPECT_FALSE(mutable_slice->refersToBorrowedMemory());
        auto & mutable_data = assert_cast<ColumnUInt64 &>(*mutable_slice).getData();
        EXPECT_NE(mutable_data.data(), source_data + 10);
        mutable_data[0] = 0;
        EXPECT_EQ((*source)[10], Field(static_cast<UInt64>(71)));

        /// The other slice still refers to the source.
        EXPECT_EQ(assert_cast<const ColumnUInt64 &>(*inner).getData().data(), source_data + 15);
        EXPECT_EQ(source->use_count(), 2);

        inner->assumeMutableRef().ensureOwnership();
        EXPECT_EQ(source->use_count(), 1);
        EXPECT_TRUE(canInplaceFilter(inner));
    }

    {
        /// The parts of a column keep the whole column alive, not themselves.
        auto source = createColumn("Nullable(String)");
        const auto & source_nullable = assert_cast<const ColumnNullable &>(*source);
        const auto & source_string = assert_cast<const ColumnString &>(source_nullable.getNestedColumn());

        auto slice = source->slice(0, 20);
        const auto & slice_nullable = assert_cast<const ColumnNullable &>(*slice);
        const auto & slice_string = assert_cast<const ColumnString &>(slice_nullable.getNestedColumn());
        EXPECT_EQ(slice_string.getChars().data(), source_string.getChars().data());
        EXPECT_EQ(slice_string.getOffsets().data(), source_string.getOffsets().data());
        EXPECT_EQ(slice_nullable.tryGetNullMapColumn()->getData().data(), source_nullable.tryGetNullMapColumn()->getData().data());
        EXPECT_EQ(source->use_count(), 4);
        EXPECT_EQ(source_nullable.getNestedColumnPtr()->use_count(), 1);
        EXPECT_EQ(source_nullable.tryGetNullMapColumn()->use_count(), 1);

        /// The offsets of a range that does not start from the first row are a copy.
        auto middle = source->slice(10, 20);
        const auto & middle_nullable = assert_cast<const ColumnNullable &>(*middle);
        const auto & middle_string = assert_cast<const ColumnString &>(middle_nullable.getNestedColumn());
        EXPECT_EQ(middle_string.getChars().data(), source_string.getChars().data() + source_string.getOffsets()[9]);
        EXPECT_EQ(middle_nullable.tryGetNullMapColumn()->getData().data(), source_nullable.tryGetNullMapColumn()->getData().data() + 10);
        EXPECT_EQ(source->use_count(), 6);

        /// A slice is not filtered in place, also when it is a column of several parts.
        EXPECT_FALSE(canInplaceFilter(middle));

        /// The in-place filter of a slice never writes to the memory of the source.
        middle->assumeMutableRef().filter(filterFor(20));
        EXPECT_EQ(source->use_count(), 4);

        ColumnPtr owned_slice = IColumn::mutate(std::move(slice));
        EXPECT_EQ(source->use_count(), 1);
        EXPECT_TRUE(canInplaceFilter(owned_slice));
    }

    /// `mutate` and `ensureOwnership` leave nothing that refers to the source, whatever the column consists of.
    for (const auto * type_name : type_names)
    {
        SCOPED_TRACE(type_name);
        auto source = createColumn(type_name);
        auto expected = source->cut(10, 50);

        auto slice = IColumn::mutate(source->slice(10, 50));
        EXPECT_EQ(source->use_count(), 1);
        EXPECT_TRUE(equalColumns(*slice, *expected));

        auto prefix = source->slice(0, 50)->slice(0, 20);
        prefix->assumeMutableRef().ensureOwnership();
        EXPECT_EQ(source->use_count(), 1);
        EXPECT_TRUE(equalColumns(*prefix, *source->cut(0, 20)));
    }
}

/// An in-place method can get a view of the borrowed memory of the column itself as its argument.
/// The memory stays alive until the method returns, also when the column is its only holder.
TEST(ColumnSlice, InPlaceMethodsWithTheirOwnMemoryAsArgument)
{
    auto make_mask = []
    {
        auto column = ColumnUInt8::create();
        for (size_t i = 0; i < num_rows; ++i)
            column->insertValue(static_cast<UInt8>(i % 3 == 0 ? 0 : i));
        return column;
    };

    /// A slice of a column that is gone: the slice is the only holder of the memory it refers to.
    auto make_slice = [](ColumnPtr source)
    {
        ColumnPtr slice = source->slice(10, 60);
        source.reset();
        return slice;
    };

    {
        ColumnPtr slice = make_slice(make_mask());
        auto & column = assert_cast<ColumnUInt8 &>(slice->assumeMutableRef());
        ASSERT_TRUE(column.refersToBorrowedMemory());
        const auto & mask = std::as_const(column).getData();
        auto expected = copyOf(*column.filter(mask, -1));
        column.filter(mask);
        ASSERT_TRUE(equalColumns(column, *expected));
    }

    {
        ColumnPtr slice = make_slice(make_mask());
        auto & column = assert_cast<ColumnUInt8 &>(slice->assumeMutableRef());
        ASSERT_TRUE(column.refersToBorrowedMemory());
        auto expected = copyOf(column);
        column.applyZeroMap(std::as_const(column).getData(), true);
        ASSERT_TRUE(equalColumns(column, *expected));
    }

    {
        ColumnPtr slice = make_slice(ColumnNullable::create(ColumnUInt64::create(num_rows, 1), make_mask()));
        auto & nullable = assert_cast<ColumnNullable &>(slice->assumeMutableRef());
        ASSERT_TRUE(std::as_const(nullable).tryGetNullMapColumn()->refersToBorrowedMemory());
        auto expected = copyOf(nullable);
        nullable.applyNullMap(std::as_const(nullable));
        ASSERT_TRUE(equalColumns(nullable, *expected));
    }
}
