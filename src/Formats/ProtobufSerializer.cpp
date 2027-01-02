#include <Formats/ProtobufSerializer.h>
#include <Common/Arena.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <base/sanitizer_defs.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#if USE_PROTOBUF
#    include <AggregateFunctions/IAggregateFunction.h>
#    include <Columns/ColumnAggregateFunction.h>
#    include <Columns/ColumnArray.h>
#    include <Columns/ColumnDecimal.h>
#    include <Columns/ColumnFixedString.h>
#    include <Columns/ColumnLowCardinality.h>
#    include <Columns/ColumnMap.h>
#    include <Columns/ColumnNullable.h>
#    include <Columns/ColumnString.h>
#    include <Columns/ColumnTuple.h>
#    include <Columns/ColumnVector.h>
#    include <Core/AccurateComparison.h>
#    include <Core/DecimalComparison.h>
#    include <DataTypes/DataTypeAggregateFunction.h>
#    include <DataTypes/DataTypeArray.h>
#    include <DataTypes/DataTypeDateTime64.h>
#    include <DataTypes/DataTypeEnum.h>
#    include <DataTypes/DataTypeFixedString.h>
#    include <DataTypes/DataTypeLowCardinality.h>
#    include <DataTypes/DataTypeMap.h>
#    include <DataTypes/DataTypeNullable.h>
#    include <DataTypes/DataTypeString.h>
#    include <DataTypes/DataTypeTuple.h>
#    include <DataTypes/DataTypesDecimal.h>
#    include <DataTypes/Serializations/SerializationDecimal.h>
#    include <DataTypes/Serializations/SerializationFixedString.h>
#    include <Formats/ProtobufReader.h>
#    include <Formats/ProtobufWriter.h>
#    include <Formats/RowInputMissingColumnsFiller.h>
#    include <Functions/DateTimeTransforms.h>
#    include <IO/Operators.h>
#    include <IO/ReadBufferFromString.h>
#    include <IO/ReadHelpers.h>
#    include <IO/WriteBufferFromString.h>
#    include <IO/WriteHelpers.h>
#    include <base/range.h>
#    include <base/scope_guard.h>
#    include <base/sort.h>
#    include <Common/PODArray.h>
#    include <Common/checkStackSize.h>
#    include <Common/logger_useful.h>
#    include <Common/quoteString.h>

#    include <boost/algorithm/string.hpp>
#    include <boost/container/flat_map.hpp>
#    include <boost/container/flat_set.hpp>
#    include <algorithm>
#    include <memory>
#    include <google/protobuf/descriptor.h>
#    include <google/protobuf/descriptor.pb.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int NO_COLUMNS_SERIALIZED_TO_PROTOBUF_FIELDS;
    extern const int MULTIPLE_COLUMNS_SERIALIZED_TO_SAME_PROTOBUF_FIELD;
    extern const int NO_COLUMN_SERIALIZED_TO_REQUIRED_PROTOBUF_FIELD;
    extern const int DATA_TYPE_INCOMPATIBLE_WITH_PROTOBUF_FIELD;
    extern const int PROTOBUF_FIELD_NOT_REPEATED;
    extern const int PROTOBUF_BAD_CAST;
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_COLUMN;
    extern const int TOO_DEEP_RECURSION;
}

namespace
{
    using FieldDescriptor = google::protobuf::FieldDescriptor;
    using MessageDescriptor = google::protobuf::Descriptor;
    using FieldTypeId = google::protobuf::FieldDescriptor::Type;
    using OneofDescriptor = google::protobuf::OneofDescriptor;

    /// Returns a mutable reference to a column that is borrowed from the caller.
    /// Used in `ProtobufSerializer` where columns are passed for mutation during deserialization,
    /// but the caller retains a reference for lifetime management, so `use_count > 1`.
    /// The caller guarantees mutability by contract.
    ///
    /// We do not assert on `use_count` here: legitimate ownership in `ProtobufSerializer`
    /// includes the caller's storage, the message-level `mutable_columns` cache, and
    /// each leaf field serializer's stored `ColumnPtr` for the same column, which can
    /// add up to more than two owners even on the happy path.
    ///
    /// Mutability is instead validated at the read-mode entry point in
    /// `ProtobufSerializerMessage::setColumns(const MutableColumnPtr *)`: that overload
    /// chasserts that each input column has `use_count() == 1`, which is the contract
    /// of `MutableColumnPtr` (move-only, unique-ownership). Internal sharing past that
    /// point is bounded by `ProtobufSerializer` itself and is safe to mutate through
    /// this helper.
    IColumn & borrowColumnRef(const ColumnPtr & col)
    {
        return const_cast<IColumn &>(*col);
    }

    /// Removes the last `n` rows of a column while a partially read row is rolled back.
    /// The sub-columns of a composite column are also held by the serializers of its nested
    /// fields, so `IColumn::popBack` of the composite column would reach them through the
    /// non-const `WrappedPtr` dereference and fail its exclusive-ownership assertion.
    /// Walk the composite columns through the borrowed sub-column pointers instead.
    void popBackBorrowed(IColumn & column, size_t n)
    {
        if (n == 0)
            return;

        if (auto * column_array = typeid_cast<ColumnArray *>(&column))
        {
            const auto & const_array = std::as_const(*column_array);
            const auto & offsets = const_array.getOffsets();
            if (n > offsets.size())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot pop {} rows from {}: there are only {} rows", n, column.getName(), offsets.size());
            size_t nested_n = offsets.back() - (n == offsets.size() ? 0 : offsets[offsets.size() - n - 1]);
            popBackBorrowed(borrowColumnRef(const_array.getDataPtr()), nested_n);
            borrowColumnRef(const_array.getOffsetsPtr()).popBack(n);
        }
        else if (auto * column_tuple = typeid_cast<ColumnTuple *>(&column))
        {
            /// A tuple without elements keeps its own length and has no sub-columns to borrow.
            /// Otherwise its size is the size of its elements.
            if (column_tuple->tupleSize() == 0)
            {
                column_tuple->popBack(n);
                return;
            }
            for (const auto & element : std::as_const(*column_tuple).getColumns())
                popBackBorrowed(borrowColumnRef(element), n);
        }
        else if (auto * column_map = typeid_cast<ColumnMap *>(&column))
        {
            popBackBorrowed(borrowColumnRef(std::as_const(*column_map).getNestedColumnPtr()), n);
        }
        else if (auto * column_nullable = typeid_cast<ColumnNullable *>(&column))
        {
            const auto & const_nullable = std::as_const(*column_nullable);
            popBackBorrowed(borrowColumnRef(const_nullable.getNestedColumnPtr()), n);
            /// A column without a null map has no NULLs, and its size is the size of the nested column.
            if (const auto * null_map = const_nullable.tryGetNullMapColumn())
                const_cast<ColumnUInt8 &>(*null_map).popBack(n);
        }
        else
        {
            column.popBack(n);
        }
    }
    enum class EnumWrapperDefault
    {
        TypeDefault,
        Zero,
        EmptyName,
    };

    /// Appends the value an empty Google wrapper stands for to an `Enum` column, if the `Enum` has it.
    template <typename EnumType>
    bool insertEnumWrapperDefault(const EnumType & enum_type, IColumn & column, EnumWrapperDefault enum_default)
    {
        typename EnumType::FieldType value{};
        if (enum_default == EnumWrapperDefault::EmptyName ? !enum_type.tryGetValue(value, std::string_view{}) : !enum_type.hasValue(0))
            return false;
        assert_cast<ColumnVector<typename EnumType::FieldType> &>(column).insertValue(value);
        return true;
    }

    /// Appends a default row to a column, walking composite columns through the borrowed
    /// sub-column pointers for the same reason as `popBackBorrowed`: `IColumn::insertDefault`
    /// of a composite column would reach sub-columns that are also held by the serializers
    /// of its nested fields through the non-const `WrappedPtr` dereference.
    /// Exception-safe: on failure, the already appended sub-columns are rolled back.
    /// With `type`, a scalar gets the default of its type (e.g. the first element of an `Enum`), not the column's.
    /// With `enum_default`, an `Enum` gets the value an empty wrapper stands for: 0 for a numeric wrapper, the element
    /// named '' for a string or bytes wrapper. An `Enum` without that element gets its type default.
    void insertDefaultBorrowed(IColumn & column, const IDataType * type = nullptr, EnumWrapperDefault enum_default = EnumWrapperDefault::TypeDefault)
    {
        if (auto * column_array = typeid_cast<ColumnArray *>(&column))
        {
            /// A default array is empty: only the offsets grow.
            auto & offsets = assert_cast<ColumnArray::ColumnOffsets &>(borrowColumnRef(std::as_const(*column_array).getOffsetsPtr())).getData();
            auto last_offset = offsets.back(); /// By value: `push_back` may reallocate.
            offsets.push_back(last_offset);
        }
        else if (auto * column_tuple = typeid_cast<ColumnTuple *>(&column))
        {
            /// A tuple without elements keeps its own length and has no sub-columns to borrow.
            if (column_tuple->tupleSize() == 0)
            {
                column_tuple->insertDefault();
                return;
            }
            const auto & elements = std::as_const(*column_tuple).getColumns();
            const auto * tuple_type = typeid_cast<const DataTypeTuple *>(type);
            size_t i = 0;
            try
            {
                for (; i < elements.size(); ++i)
                    insertDefaultBorrowed(borrowColumnRef(elements[i]), tuple_type ? tuple_type->getElement(i).get() : nullptr, enum_default);
            }
            catch (...)
            {
                for (size_t rollback = 0; rollback < i; ++rollback)
                    popBackBorrowed(borrowColumnRef(elements[rollback]), 1);
                throw;
            }
        }
        else if (auto * column_map = typeid_cast<ColumnMap *>(&column))
        {
            insertDefaultBorrowed(borrowColumnRef(std::as_const(*column_map).getNestedColumnPtr()));
        }
        else if (auto * column_nullable = typeid_cast<ColumnNullable *>(&column))
        {
            /// The default row is NULL, so the null map is needed. It is created before the nested column grows,
            /// and `materializeNullMap` only reads the size of the nested column, so it is safe while
            /// the nested column is also held by the serializer of the nested field.
            column_nullable->materializeNullMap();
            const auto & const_nullable = std::as_const(*column_nullable);
            auto & nested_column = borrowColumnRef(const_nullable.getNestedColumnPtr());
            insertDefaultBorrowed(nested_column);
            try
            {
                const_cast<ColumnUInt8 &>(*const_nullable.tryGetNullMapColumn()).getData().push_back(true);
            }
            catch (...)
            {
                popBackBorrowed(nested_column, 1);
                throw;
            }
        }
        else if (const auto * enum8 = typeid_cast<const DataTypeEnum8 *>(type); enum_default != EnumWrapperDefault::TypeDefault && enum8 && insertEnumWrapperDefault(*enum8, column, enum_default))
        {
        }
        else if (const auto * enum16 = typeid_cast<const DataTypeEnum16 *>(type); enum_default != EnumWrapperDefault::TypeDefault && enum16 && insertEnumWrapperDefault(*enum16, column, enum_default))
        {
        }
        else if (type)
        {
            type->insertDefaultInto(column);
        }
        else
        {
            column.insertDefault();
        }
    }

    /// The maximum nesting depth of messages we process. The schema is provided by the user,
    /// and a chain of distinct messages, each having a field of the type of the next one, is not limited
    /// by the protobuf library, while the functions below process it recursively.
    constexpr size_t MAX_PROTOBUF_MESSAGE_NESTING_DEPTH = 1000;


    /// Compares column's name with protobuf field's name.
    /// This comparison is case-insensitive and ignores the difference between '.' and '_'
    struct ColumnNameWithProtobufFieldNameComparator
    {
        static bool equals(char c1, char c2)
        {
            return convertChar(c1) == convertChar(c2);
        }

        static bool equals(std::string_view s1, std::string_view s2)
        {
            return (s1.length() == s2.length())
                && std::equal(s1.begin(), s1.end(), s2.begin(), [](char c1, char c2) { return convertChar(c1) == convertChar(c2); });
        }

        static bool less(std::string_view s1, std::string_view s2)
        {
            return std::lexicographical_compare(s1.begin(), s1.end(), s2.begin(), s2.end(), [](char c1, char c2) { return convertChar(c1) < convertChar(c2); });
        }

        static bool startsWith(std::string_view s1, std::string_view s2)
        {
            return (s1.length() >= s2.length()) && equals(s1.substr(0, s2.length()), s2);
        }

        static char convertChar(char c)
        {
            c = static_cast<char>(tolower(c));
            if (c == '.')
                c = '_';
            return c;
        }
    };

    bool isGoogleWrapperMessage(const MessageDescriptor & message_descriptor)
    {
        auto message_type = message_descriptor.well_known_type();
        return (message_type >= google::protobuf::Descriptor::WELLKNOWNTYPE_DOUBLEVALUE)
            && (message_type <= google::protobuf::Descriptor::WELLKNOWNTYPE_BOOLVALUE);
    }

    bool isGoogleWrapperField(const FieldDescriptor & field_descriptor)
    {
        const auto * message_descriptor = field_descriptor.message_type();
        if (message_descriptor == nullptr)
            return false;
        return isGoogleWrapperMessage(*message_descriptor);
    }

    bool isGoogleWrapperField(const FieldDescriptor * field_descriptor)
    {
        if (field_descriptor == nullptr)
            return false;
        return isGoogleWrapperField(*field_descriptor);
    }

    std::string_view googleWrapperColumnName(const FieldDescriptor & field_descriptor)
    {
        chassert(isGoogleWrapperField(field_descriptor));
        return field_descriptor.message_type()->field(0)->name();
    }

    // Should we omit null values (zero for numbers / empty string for strings) while storing them.
    bool shouldSkipZeroOrEmpty(const FieldDescriptor & field_descriptor, bool google_wrappers_special_treatment = false)
    {
        /// `FieldDescriptor::is_optional` was removed along with the rest of the label accessors;
        /// a singular field is one that is neither repeated nor required.
        if (field_descriptor.is_repeated() || field_descriptor.is_required())
            return false;
        if (field_descriptor.containing_type()->options().map_entry())
            return false;
        if (google_wrappers_special_treatment && isGoogleWrapperField(field_descriptor))
            return false;
        return field_descriptor.message_type() || !field_descriptor.has_presence();
    }

    // Should we pack repeated values while storing them.
    bool shouldPackRepeated(const FieldDescriptor & field_descriptor)
    {
        if (!field_descriptor.is_repeated())
            return false;
        switch (field_descriptor.type())
        {
            case FieldTypeId::TYPE_INT32:
            case FieldTypeId::TYPE_UINT32:
            case FieldTypeId::TYPE_SINT32:
            case FieldTypeId::TYPE_INT64:
            case FieldTypeId::TYPE_UINT64:
            case FieldTypeId::TYPE_SINT64:
            case FieldTypeId::TYPE_FIXED32:
            case FieldTypeId::TYPE_SFIXED32:
            case FieldTypeId::TYPE_FIXED64:
            case FieldTypeId::TYPE_SFIXED64:
            case FieldTypeId::TYPE_FLOAT:
            case FieldTypeId::TYPE_DOUBLE:
            case FieldTypeId::TYPE_BOOL:
            case FieldTypeId::TYPE_ENUM:
                break;
            default:
                return false;
        }
        return field_descriptor.is_packed();
    }

    WriteBuffer & writeIndent(WriteBuffer & out, size_t size) { return out << String(size * 4, ' '); }


    [[noreturn]] void wrongNumberOfColumns(size_t number_of_columns, const String & expected)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong number of columns: expected {}, specified {}", expected, number_of_columns);
    }


    struct ProtobufReaderOrWriter
    {
        ProtobufReaderOrWriter(ProtobufReader & reader_) : reader(&reader_) {} // NOLINT(google-explicit-constructor)
        ProtobufReaderOrWriter(ProtobufWriter & writer_) : writer(&writer_) {} // NOLINT(google-explicit-constructor)
        ProtobufReader * const reader = nullptr;
        ProtobufWriter * const writer = nullptr;
    };


    /// Base class for all serializers which serialize a single value.
    class ProtobufSerializerSingleValue : public ProtobufSerializer
    {
    protected:
        ProtobufSerializerSingleValue(
            std::string_view column_name_,
            const FieldDescriptor & field_descriptor_,
            const ProtobufReaderOrWriter & reader_or_writer_)
            : column_name(column_name_)
            , field_descriptor(field_descriptor_)
            , field_typeid(field_descriptor_.type())
            , field_tag(field_descriptor.number())
            , reader(reader_or_writer_.reader)
            , writer(reader_or_writer_.writer)
            , skip_zero_or_empty(shouldSkipZeroOrEmpty(field_descriptor))
        {
        }

        void setColumns(const ColumnPtr * columns, size_t num_columns) override
        {
            if (num_columns != 1)
                wrongNumberOfColumns(num_columns, "1");
            column = columns[0];
        }

        void setColumns(const MutableColumnPtr * columns, size_t num_columns) override
        {
            if (num_columns != 1)
                wrongNumberOfColumns(num_columns, "1");
            column = columns[0]->getPtr();
        }

        /// Returns a mutable reference to the column for deserialization.
        /// The column is borrowed from the caller who guarantees mutability,
        /// but it is stored as `ColumnPtr` (shared with the caller), so we cannot use `assumeMutableRef`.
        /// Routed through `borrowColumnRef` so all single-value field serializers share the same helper.
        [[nodiscard]] IColumn & columnRef() const { return borrowColumnRef(column); }

        template <typename NumberType>
        void writeInt(NumberType value)
        {
            auto cast = castNumber<Int64>(value);
            if (cast != 0 || !skip_zero_or_empty)
                writer->writeInt(field_tag, cast);
        }

        template <typename NumberType>
        void writeSInt(NumberType value)
        {
            auto cast = castNumber<Int64>(value);
            if (cast != 0 || !skip_zero_or_empty)
                writer->writeSInt(field_tag, cast);
        }

        template <typename NumberType>
        void writeUInt(NumberType value)
        {
            auto cast = castNumber<UInt64>(value);
            if (cast != 0 || !skip_zero_or_empty)
                writer->writeUInt(field_tag, cast);
        }

        template <typename FieldType, typename NumberType>
        void writeFixed(NumberType value)
        {
            auto cast = castNumber<FieldType>(value);
            if (cast != 0 || !skip_zero_or_empty)
                writer->writeFixed(field_tag, cast);
        }

        Int64 readInt() { return reader->readInt(); }
        Int64 readSInt() { return reader->readSInt(); }
        UInt64 readUInt() { return reader->readUInt(); }

        /// A 32-bit field keeps the low 32 bits of the varint, as Protobuf parsers do.
        Int32 readInt32() { return static_cast<Int32>(reader->readUInt()); }
        Int32 readSInt32() { return decodeZigZag32(static_cast<UInt32>(reader->readUInt())); }
        UInt32 readUInt32() { return static_cast<UInt32>(reader->readUInt()); }

        template <typename FieldType>
        FieldType readFixed()
        {
            return reader->readFixed<FieldType>();
        }

        void writeStr(std::string_view str)
        {
            if (!str.empty() || !skip_zero_or_empty)
                writer->writeString(field_tag, str);
        }

        void readStr(String & str) { reader->readString(str); }
        void readStrAndAppend(PaddedPODArray<UInt8> & str) { reader->readStringAndAppend(str); }

        template <typename DestType>
        [[nodiscard]] DestType parseFromStr(std::string_view str) const
        {
            try
            {
                DestType result{};
                ReadBufferFromMemory buf(str.data(), str.length());
                if constexpr (is_integer<DestType>)
                    readIntText<ReadIntTextCheckOverflow::CHECK_OVERFLOW>(result, buf);
                else
                    readText(result, buf);
                assertEOF(buf);
                return result;
            }
            catch (const Exception &)
            {
                cannotConvertValue(str, "String", TypeName<DestType>);
            }
        }

        template <typename DestType, typename SrcType>
        [[nodiscard]] DestType castNumber(SrcType value) const
        {
            if constexpr (std::is_same_v<DestType, SrcType>)
                return value;
            else
            {
                DestType result{};
                if (!tryCastNumber(value, result))
                    cannotConvertValue(toString(value), TypeName<SrcType>, TypeName<DestType>);
                return result;
            }
        }

        /// Like `accurate::convertNumeric`, but a float is accepted when its integer part fits, as a cast truncates it.
        template <typename DestType, typename SrcType>
        static bool tryCastNumber(SrcType value, DestType & result)
        {
            if constexpr (std::is_same_v<SrcType, IPv4>)
                return tryCastNumber(value.toUnderType(), result);
            else if constexpr (std::is_same_v<DestType, IPv4>)
            {
                if constexpr (std::is_integral_v<SrcType> && std::is_signed_v<SrcType>)
                {
                    /// Signed 32-bit fields hold the addresses from `128.0.0.0` up as negative numbers.
                    if (value < 0)
                    {
                        Int32 address{};
                        if (!accurate::convertNumeric<SrcType, Int32, /* strict= */ false>(value, address))
                            return false;
                        result = IPv4(static_cast<IPv4::UnderlyingType>(address));
                        return true;
                    }
                }
                IPv4::UnderlyingType address{};
                if (!tryCastNumber(value, address))
                    return false;
                result = IPv4(address);
                return true;
            }
            else if constexpr (is_floating_point<SrcType> && !is_floating_point<DestType>)
            {
                /// Not `convertNumeric` alone: it orders a `Float32` infinity below the largest 256- and 512-bit integers.
                return isFinite(value) && accurate::convertNumeric<SrcType, DestType, /* strict= */ false>(std::trunc(value), result);
            }
            else
                return accurate::convertNumeric<SrcType, DestType, /* strict= */ false>(value, result);
        }

        [[noreturn]] void incompatibleColumnType(std::string_view column_type) const
        {
            throw Exception(
                ErrorCodes::DATA_TYPE_INCOMPATIBLE_WITH_PROTOBUF_FIELD,
                "The column {} ({}) cannot be serialized to the field {} ({}) due to their types are not compatible",
                quoteString(column_name),
                column_type,
                quoteString(field_descriptor.full_name()),
                field_descriptor.type_name());
        }

        [[noreturn]] void cannotConvertValue(std::string_view src_value, std::string_view src_type_name, std::string_view dest_type_name) const
        {
            throw Exception(ErrorCodes::PROTOBUF_BAD_CAST,
                            "Could not convert value '{}' from type {} to type {} while {} field {} {} column {}",
                            String{src_value}, String{src_type_name}, String{dest_type_name},
                            (reader ? "reading" : "writing"), quoteString(field_descriptor.name()),
                            (reader ? "for inserting into" : "extracted from"), quoteString(column_name));
        }

        const String column_name;
        const FieldDescriptor & field_descriptor;
        const FieldTypeId field_typeid;
        const int field_tag;
        ProtobufReader * const reader;
        ProtobufWriter * const writer;
        ColumnPtr column;

    private:
        const bool skip_zero_or_empty;
    };


    /// Serializes any ColumnVector<NumberType> to a field of any type except TYPE_MESSAGE, TYPE_GROUP.
    /// NumberType must be one of the following types: Int8, UInt8, Int16, UInt16, Int32, UInt32, Int64, UInt64,
    /// Int128, UInt128, Int256, UInt256, Int512, UInt512, Float32, Float64.
    /// And the field's type cannot be TYPE_ENUM if NumberType is Float32 or Float64.
    template <typename NumberType>
    class ProtobufSerializerNumber : public ProtobufSerializerSingleValue
    {
    public:
        using ColumnType = ColumnVector<NumberType>;

        ProtobufSerializerNumber(std::string_view column_name_, const FieldDescriptor & field_descriptor_, const ProtobufReaderOrWriter & reader_or_writer_)
            : ProtobufSerializerSingleValue(column_name_, field_descriptor_, reader_or_writer_)
        {
            setFunctions();
        }

        void writeRow(size_t row_num) override
        {
            const auto & column_vector = assert_cast<const ColumnType &>(*column);
            write_function(column_vector.getElement(row_num));
        }

        void readRow(size_t row_num) override
        {
            NumberType value = read_function();
            auto & column_vector = assert_cast<ColumnType &>(columnRef());
            if (row_num < column_vector.size())
                column_vector.getElement(row_num) = value;
            else
                column_vector.insertValue(value);
        }

        void insertDefaults(size_t row_num) override
        {
            auto & column_vector = assert_cast<ColumnType &>(columnRef());
            if (row_num < column_vector.size())
                return;
            column_vector.insertValue(getDefaultNumber());
        }

        void describeTree(WriteBuffer & out, size_t indent) const override
        {
            writeIndent(out, indent) << "ProtobufSerializerNumber<" << TypeName<NumberType> << ">: column " << quoteString(column_name)
                                     << " -> field " << quoteString(field_descriptor.full_name()) << " (" << field_descriptor.type_name()
                                     << ")\n";
        }

    private:
        void setFunctions()
        {
            switch (field_typeid)
            {
                case FieldTypeId::TYPE_INT32:
                {
                    write_function = [this](NumberType value) { writeInt(castNumber<Int32>(castNumber<Int64>(value))); };
                    read_function = [this]() -> NumberType { return castNumber<NumberType>(readInt32()); };
                    default_function = [this]() -> NumberType { return castNumber<NumberType>(field_descriptor.default_value_int32()); };
                    break;
                }

                case FieldTypeId::TYPE_SINT32:
                {
                    write_function = [this](NumberType value) { writeSInt(castNumber<Int32>(castNumber<Int64>(value))); };
                    read_function = [this]() -> NumberType { return castNumber<NumberType>(readSInt32()); };
                    default_function = [this]() -> NumberType { return castNumber<NumberType>(field_descriptor.default_value_int32()); };
                    break;
                }

                case FieldTypeId::TYPE_UINT32:
                {
                    write_function = [this](NumberType value) { writeUInt(castNumber<UInt32>(castNumber<UInt64>(value))); };
                    read_function = [this]() -> NumberType { return castNumber<NumberType>(readUInt32()); };
                    default_function = [this]() -> NumberType { return castNumber<NumberType>(field_descriptor.default_value_uint32()); };
                    break;
                }

                case FieldTypeId::TYPE_INT64:
                {
                    write_function = [this](NumberType value) { writeInt(value); };
                    read_function = [this]() -> NumberType { return castNumber<NumberType>(readInt()); };
                    default_function = [this]() -> NumberType { return castNumber<NumberType>(field_descriptor.default_value_int64()); };
                    break;
                }

                case FieldTypeId::TYPE_SINT64:
                {
                    write_function = [this](NumberType value) { writeSInt(value); };
                    read_function = [this]() -> NumberType { return castNumber<NumberType>(readSInt()); };
                    default_function = [this]() -> NumberType { return castNumber<NumberType>(field_descriptor.default_value_int64()); };
                    break;
                }

                case FieldTypeId::TYPE_UINT64:
                {
                    write_function = [this](NumberType value) { writeUInt(value); };
                    read_function = [this]() -> NumberType { return castNumber<NumberType>(readUInt()); };
                    default_function = [this]() -> NumberType { return castNumber<NumberType>(field_descriptor.default_value_uint64()); };
                    break;
                }

                case FieldTypeId::TYPE_FIXED32:
                {
                    write_function = [this](NumberType value) { writeFixed<UInt32>(value); };
                    read_function = [this]() -> NumberType { return castNumber<NumberType>(readFixed<UInt32>()); };
                    default_function = [this]() -> NumberType { return castNumber<NumberType>(field_descriptor.default_value_uint32()); };
                    break;
                }

                case FieldTypeId::TYPE_SFIXED32:
                {
                    write_function = [this](NumberType value) { writeFixed<Int32>(value); };
                    read_function = [this]() -> NumberType { return castNumber<NumberType>(readFixed<Int32>()); };
                    default_function = [this]() -> NumberType { return castNumber<NumberType>(field_descriptor.default_value_int32()); };
                    break;
                }

                case FieldTypeId::TYPE_FIXED64:
                {
                    write_function = [this](NumberType value) { writeFixed<UInt64>(value); };
                    read_function = [this]() -> NumberType { return castNumber<NumberType>(readFixed<UInt64>()); };
                    default_function = [this]() -> NumberType { return castNumber<NumberType>(field_descriptor.default_value_uint64()); };
                    break;
                }

                case FieldTypeId::TYPE_SFIXED64:
                {
                    write_function = [this](NumberType value) { writeFixed<Int64>(value); };
                    read_function = [this]() -> NumberType { return castNumber<NumberType>(readFixed<Int64>()); };
                    default_function = [this]() -> NumberType { return castNumber<NumberType>(field_descriptor.default_value_int64()); };
                    break;
                }

                case FieldTypeId::TYPE_FLOAT:
                {
                    write_function = [this](NumberType value) { writeFixed<Float32>(value); };
                    read_function = [this]() -> NumberType { return castNumber<NumberType>(readFixed<Float32>()); };
                    default_function = [this]() -> NumberType { return castNumber<NumberType>(field_descriptor.default_value_float()); };
                    break;
                }

                case FieldTypeId::TYPE_DOUBLE:
                {
                    write_function = [this](NumberType value) { writeFixed<Float64>(value); };
                    read_function = [this]() -> NumberType { return castNumber<NumberType>(readFixed<Float64>()); };
                    default_function = [this]() -> NumberType { return castNumber<NumberType>(field_descriptor.default_value_double()); };
                    break;
                }

                case FieldTypeId::TYPE_BOOL:
                {
                    write_function = [this](NumberType value)
                    {
                        if (value == 0)
                            writeUInt(0);
                        else if (value == 1)
                            writeUInt(1);
                        else
                            cannotConvertValue(toString(value), TypeName<NumberType>, field_descriptor.type_name());
                    };

                    read_function = [this]() -> NumberType
                    {
                        UInt64 u64 = readUInt();
                        if (u64 < 2)
                            return castNumber<NumberType>(u64);
                        cannotConvertValue(toString(u64), field_descriptor.type_name(), TypeName<NumberType>);
                    };

                    default_function = [this]() -> NumberType { return static_cast<NumberType>(field_descriptor.default_value_bool()); };
                    break;
                }

                case FieldTypeId::TYPE_STRING:
                case FieldTypeId::TYPE_BYTES:
                {
                    write_function = [this](NumberType value)
                    {
                        {
                            WriteBufferFromString buf{text_buffer};
                            writeText(value, buf);
                        }
                        writeStr(text_buffer);
                    };

                    read_function = [this]() -> NumberType
                    {
                        readStr(text_buffer);
                        return parseFromStr<NumberType>(text_buffer);
                    };

                    default_function = [this]() -> NumberType { return parseFromStr<NumberType>(field_descriptor.default_value_string()); };
                    break;
                }

                case FieldTypeId::TYPE_ENUM:
                {
                    if (is_floating_point<NumberType>)
                        incompatibleColumnType(TypeName<NumberType>);

                    write_function = [this](NumberType value)
                    {
                        int number = castNumber<int>(value);
                        checkProtobufEnumValue(number);
                        writeInt(number);
                    };

                    read_function = [this]() -> NumberType { return castNumber<NumberType>(readInt32()); };
                    default_function = [this]() -> NumberType { return castNumber<NumberType>(field_descriptor.default_value_enum()->number()); };
                    break;
                }

                default:
                    incompatibleColumnType(TypeName<NumberType>);
            }
        }

        NumberType getDefaultNumber()
        {
            if (!default_number)
                default_number = default_function();
            return *default_number;
        }

        void checkProtobufEnumValue(int value) const
        {
            const auto * enum_value_descriptor = field_descriptor.enum_type()->FindValueByNumber(value);
            if (!enum_value_descriptor)
                cannotConvertValue(toString(value), TypeName<NumberType>, field_descriptor.type_name());
        }

    protected:
        std::function<void(NumberType)> write_function;
        std::function<NumberType()> read_function;
        std::function<NumberType()> default_function;
        String text_buffer;

    private:
        std::optional<NumberType> default_number;
    };


    /// Serializes ColumnString or ColumnFixedString to a field of any type except TYPE_MESSAGE, TYPE_GROUP.
    template <bool is_fixed_string>
    class ProtobufSerializerString : public ProtobufSerializerSingleValue
    {
    public:
        using ColumnType = std::conditional_t<is_fixed_string, ColumnFixedString, ColumnString>;

        ProtobufSerializerString(
            std::string_view column_name_,
            const boost::intrusive_ptr<const DataTypeFixedString> & fixed_string_data_type_,
            const google::protobuf::FieldDescriptor & field_descriptor_,
            const ProtobufReaderOrWriter & reader_or_writer_)
            : ProtobufSerializerSingleValue(column_name_, field_descriptor_, reader_or_writer_)
            , fixed_string_data_type(fixed_string_data_type_)
            , n(fixed_string_data_type->getN())
        {
            static_assert(is_fixed_string, "This constructor for FixedString only");
            setFunctions();
            prepareEnumMapping();
        }

        ProtobufSerializerString(
            std::string_view column_name_,
            const google::protobuf::FieldDescriptor & field_descriptor_,
            const ProtobufReaderOrWriter & reader_or_writer_)
            : ProtobufSerializerSingleValue(column_name_, field_descriptor_, reader_or_writer_)
        {
            static_assert(!is_fixed_string, "This constructor for String only");
            setFunctions();
            prepareEnumMapping();
        }

        void writeRow(size_t row_num) override
        {
            const auto & column_string = assert_cast<const ColumnType &>(*column);
            write_function(std::string_view{column_string.getDataAt(row_num)});
        }

        void readRow(size_t row_num) override
        {
            auto & column_string = assert_cast<ColumnType &>(columnRef());
            const size_t old_size = column_string.size();
            typename ColumnType::Chars & data = column_string.getChars();
            const size_t old_data_size = data.size();

            if (row_num < old_size)
            {
                text_buffer.clear();
                read_function(text_buffer);
            }
            else
            {
                try
                {
                    read_function(data);
                }
                catch (...)
                {
                    data.resize_assume_reserved(old_data_size);
                    throw;
                }
            }

            if constexpr (is_fixed_string)
            {
                if (row_num < old_size)
                {
                    SerializationFixedString::alignStringLength(n, text_buffer, 0);
                    memcpy(data.data() + row_num * n, text_buffer.data(), n);
                }
                else
                    SerializationFixedString::alignStringLength(n, data, old_data_size);
            }
            else
            {
                if (row_num < old_size)
                {
                    if (row_num != old_size - 1)
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot replace a string in the middle of ColumnString");
                    column_string.popBack(1);
                }
                try
                {
                    if (row_num < old_size)
                        data.insert(text_buffer.data(), text_buffer.data() + text_buffer.size());
                    column_string.getOffsets().push_back(data.size());
                }
                catch (...)
                {
                    data.resize_assume_reserved(old_data_size);
                    column_string.getOffsets().resize_assume_reserved(old_size);
                    throw;
                }
            }
        }

        void insertDefaults(size_t row_num) override
        {
            auto & column_string = assert_cast<ColumnType &>(columnRef());
            const size_t old_size = column_string.size();
            if (row_num < old_size)
                return;

            const auto & default_str = getDefaultString();
            typename ColumnType::Chars & data = column_string.getChars();
            const size_t old_data_size = data.size();
            try
            {
                data.insert(default_str.data(), default_str.data() + default_str.size());
            }
            catch (...)
            {
                data.resize_assume_reserved(old_data_size);
                throw;
            }

            if constexpr (!is_fixed_string)
            {
                try
                {
                    column_string.getOffsets().push_back(data.size());
                }
                catch (...)
                {
                    data.resize_assume_reserved(old_data_size);
                    column_string.getOffsets().resize_assume_reserved(old_size);
                    throw;
                }
            }
        }

        void describeTree(WriteBuffer & out, size_t indent) const override
        {
            writeIndent(out, indent) << "ProtobufSerializerString<" << (is_fixed_string ? "fixed" : "") << ">: column "
                                     << quoteString(column_name) << " -> field " << quoteString(field_descriptor.full_name()) << " ("
                                     << field_descriptor.type_name() << ")\n";
        }

    private:
        /// ColumnFixedString::getDataAt returns all N bytes, including the trailing zero padding.
        /// Drop the padding before parsing a number, like CAST does (FunctionsConversion.h), so that
        /// a short FixedString value is not rejected as trailing garbage.
        template <typename DestType>
        DestType parseNumberFromStr(std::string_view str) const
        {
            if constexpr (is_fixed_string)
            {
                while (!str.empty() && str.back() == 0)
                    str.remove_suffix(1);
            }
            return parseFromStr<DestType>(str);
        }

        void setFunctions()
        {
            switch (field_typeid)
            {
                case FieldTypeId::TYPE_INT32:
                {
                    write_function = [this](std::string_view str) { writeInt(parseNumberFromStr<Int32>(str)); };
                    read_function = [this](PaddedPODArray<UInt8> & str) { toStringAppend(readInt32(), str); };
                    default_function = [this]() -> String { return toString(field_descriptor.default_value_int32()); };
                    break;
                }

                case FieldTypeId::TYPE_SINT32:
                {
                    write_function = [this](std::string_view str) { writeSInt(parseNumberFromStr<Int32>(str)); };
                    read_function = [this](PaddedPODArray<UInt8> & str) { toStringAppend(readSInt32(), str); };
                    default_function = [this]() -> String { return toString(field_descriptor.default_value_int32()); };
                    break;
                }

                case FieldTypeId::TYPE_UINT32:
                {
                    write_function = [this](std::string_view str) { writeUInt(parseNumberFromStr<UInt32>(str)); };
                    read_function = [this](PaddedPODArray<UInt8> & str) { toStringAppend(readUInt32(), str); };
                    default_function = [this]() -> String { return toString(field_descriptor.default_value_uint32()); };
                    break;
                }

                case FieldTypeId::TYPE_INT64:
                {
                    write_function = [this](std::string_view str) { writeInt(parseNumberFromStr<Int64>(str)); };
                    read_function = [this](PaddedPODArray<UInt8> & str) { toStringAppend(readInt(), str); };
                    default_function = [this]() -> String { return toString(field_descriptor.default_value_int64()); };
                    break;
                }

                case FieldTypeId::TYPE_SINT64:
                {
                    write_function = [this](std::string_view str) { writeSInt(parseNumberFromStr<Int64>(str)); };
                    read_function = [this](PaddedPODArray<UInt8> & str) { toStringAppend(readSInt(), str); };
                    default_function = [this]() -> String { return toString(field_descriptor.default_value_int64()); };
                    break;
                }

                case FieldTypeId::TYPE_UINT64:
                {
                    write_function = [this](std::string_view str) { writeUInt(parseNumberFromStr<UInt64>(str)); };
                    read_function = [this](PaddedPODArray<UInt8> & str) { toStringAppend(readUInt(), str); };
                    default_function = [this]() -> String { return toString(field_descriptor.default_value_uint64()); };
                    break;
                }

                case FieldTypeId::TYPE_FIXED32:
                {
                    write_function = [this](std::string_view str) { writeFixed<UInt32>(parseNumberFromStr<UInt32>(str)); };
                    read_function = [this](PaddedPODArray<UInt8> & str) { toStringAppend(readFixed<UInt32>(), str); };
                    default_function = [this]() -> String { return toString(field_descriptor.default_value_uint32()); };
                    break;
                }

                case FieldTypeId::TYPE_SFIXED32:
                {
                    write_function = [this](std::string_view str) { writeFixed<Int32>(parseNumberFromStr<Int32>(str)); };
                    read_function = [this](PaddedPODArray<UInt8> & str) { toStringAppend(readFixed<Int32>(), str); };
                    default_function = [this]() -> String { return toString(field_descriptor.default_value_int32()); };
                    break;
                }

                case FieldTypeId::TYPE_FIXED64:
                {
                    write_function = [this](std::string_view str) { writeFixed<UInt64>(parseNumberFromStr<UInt64>(str)); };
                    read_function = [this](PaddedPODArray<UInt8> & str) { toStringAppend(readFixed<UInt64>(), str); };
                    default_function = [this]() -> String { return toString(field_descriptor.default_value_uint64()); };
                    break;
                }

                case FieldTypeId::TYPE_SFIXED64:
                {
                    write_function = [this](std::string_view str) { writeFixed<Int64>(parseNumberFromStr<Int64>(str)); };
                    read_function = [this](PaddedPODArray<UInt8> & str) { toStringAppend(readFixed<Int64>(), str); };
                    default_function = [this]() -> String { return toString(field_descriptor.default_value_int64()); };
                    break;
                }

                case FieldTypeId::TYPE_FLOAT:
                {
                    write_function = [this](std::string_view str) { writeFixed<Float32>(parseNumberFromStr<Float32>(str)); };
                    read_function = [this](PaddedPODArray<UInt8> & str) { toStringAppend(readFixed<Float32>(), str); };
                    default_function = [this]() -> String { return toString(field_descriptor.default_value_float()); };
                    break;
                }

                case FieldTypeId::TYPE_DOUBLE:
                {
                    write_function = [this](std::string_view str) { writeFixed<Float64>(parseNumberFromStr<Float64>(str)); };
                    read_function = [this](PaddedPODArray<UInt8> & str) { toStringAppend(readFixed<Float64>(), str); };
                    default_function = [this]() -> String { return toString(field_descriptor.default_value_double()); };
                    break;
                }

                case FieldTypeId::TYPE_BOOL:
                {
                    write_function = [this](std::string_view str)
                    {
                        if (str == "true")
                            writeUInt(1);
                        else if (str == "false")
                            writeUInt(0);
                        else
                            cannotConvertValue(str, "String", field_descriptor.type_name());
                    };

                    read_function = [this](PaddedPODArray<UInt8> & str)
                    {
                        UInt64 u64 = readUInt();
                        if (u64 < 2)
                        {
                            std::string_view ref(u64 ? "true" : "false");
                            str.insert(ref.data(), ref.data() + ref.length());
                        }
                        else
                            cannotConvertValue(toString(u64), field_descriptor.type_name(), "String");
                    };

                    default_function = [this]() -> String
                    {
                        return field_descriptor.default_value_bool() ? "true" : "false";
                    };
                    break;
                }

                case FieldTypeId::TYPE_STRING:
                case FieldTypeId::TYPE_BYTES:
                {
                    write_function = [this](std::string_view str) { writeStr(str); };
                    read_function = [this](PaddedPODArray<UInt8> & str) { readStrAndAppend(str); };
                    default_function = [this]() -> String { return std::string(field_descriptor.default_value_string()); };
                    break;
                }

                case FieldTypeId::TYPE_ENUM:
                {
                    write_function = [this](std::string_view str) { writeInt(stringToProtobufEnumValue(str)); };
                    read_function = [this](PaddedPODArray<UInt8> & str) { protobufEnumValueToStringAppend(static_cast<int>(readInt()), str); };
                    default_function = [this]() -> String { return std::string(field_descriptor.default_value_enum()->name()); };
                    break;
                }

                default:
                    this->incompatibleColumnType(is_fixed_string ? "FixedString" : "String");
            }
        }

        const PaddedPODArray<UInt8> & getDefaultString()
        {
            if (!default_string)
            {
                PaddedPODArray<UInt8> arr;
                auto str = default_function();
                arr.insert(str.data(), str.data() + str.size());
                if constexpr (is_fixed_string)
                    SerializationFixedString::alignStringLength(n, arr, 0);
                default_string = std::move(arr);
            }
            return *default_string;
        }

        template <typename NumberType>
        void toStringAppend(NumberType value, PaddedPODArray<UInt8> & str)
        {
            auto buf = WriteBufferFromVector<PaddedPODArray<UInt8>>(str, AppendModeTag{});
            writeText(value, buf);
        }

        void prepareEnumMapping()
        {
            if ((field_typeid == google::protobuf::FieldDescriptor::TYPE_ENUM) && writer)
            {
                const auto & enum_descriptor = *field_descriptor.enum_type();
                for (int i = 0; i != enum_descriptor.value_count(); ++i)
                {
                    const auto & enum_value_descriptor = *enum_descriptor.value(i);
                    string_to_protobuf_enum_value_map.emplace(enum_value_descriptor.name(), enum_value_descriptor.number());
                }
            }
        }

        int stringToProtobufEnumValue(std::string_view str) const
        {
            auto it = string_to_protobuf_enum_value_map.find(str);
            if (it == string_to_protobuf_enum_value_map.end())
                cannotConvertValue(str, "String", field_descriptor.type_name());
            return it->second;
        }

        std::string_view protobufEnumValueToString(int value) const
        {
            const auto * enum_value_descriptor = field_descriptor.enum_type()->FindValueByNumber(value);
            if (!enum_value_descriptor)
                cannotConvertValue(toString(value), field_descriptor.type_name(), "String");
            return enum_value_descriptor->name();
        }

        void protobufEnumValueToStringAppend(int value, PaddedPODArray<UInt8> & str) const
        {
            auto name = protobufEnumValueToString(value);
            str.insert(name.data(), name.data() + name.length());
        }

        const boost::intrusive_ptr<const DataTypeFixedString> fixed_string_data_type;
        const size_t n = 0;
        std::function<void(std::string_view)> write_function;
        std::function<void(PaddedPODArray<UInt8> &)> read_function;
        std::function<String()> default_function;
        UnorderedMapWithMemoryTracking<std::string_view, int> string_to_protobuf_enum_value_map;
        PaddedPODArray<UInt8> text_buffer;
        std::optional<PaddedPODArray<UInt8>> default_string;
    };


    /// Serializes ColumnVector<NumberType> containing enum values to a field of any type
    /// except TYPE_MESSAGE, TYPE_GROUP, TYPE_FLOAT, TYPE_DOUBLE, TYPE_BOOL.
    /// NumberType can be either Int8 or Int16.
    template <typename NumberType>
    class ProtobufSerializerEnum : public ProtobufSerializerNumber<NumberType>
    {
    public:
        using ColumnType = ColumnVector<NumberType>;
        using EnumDataType = DataTypeEnum<NumberType>;
        using BaseClass = ProtobufSerializerNumber<NumberType>;

        ProtobufSerializerEnum(
            std::string_view column_name_,
            const boost::intrusive_ptr<const EnumDataType> & enum_data_type_,
            const FieldDescriptor & field_descriptor_,
            const ProtobufReaderOrWriter & reader_or_writer_)
            : BaseClass(column_name_, field_descriptor_, reader_or_writer_), enum_data_type(enum_data_type_)
        {
            chassert(enum_data_type);
            setFunctions();
            prepareEnumMapping();
        }

        void describeTree(WriteBuffer & out, size_t indent) const override
        {
            writeIndent(out, indent) << "ProtobufSerializerEnum<" << TypeName<NumberType> << ">: column " << quoteString(this->column_name)
                                     << " -> field " << quoteString(this->field_descriptor.full_name()) << " ("
                                     << this->field_descriptor.type_name() << ")\n";
        }

    private:
        void setFunctions()
        {
            switch (this->field_typeid)
            {
                case FieldTypeId::TYPE_INT32:
                case FieldTypeId::TYPE_SINT32:
                case FieldTypeId::TYPE_UINT32:
                case FieldTypeId::TYPE_INT64:
                case FieldTypeId::TYPE_SINT64:
                case FieldTypeId::TYPE_UINT64:
                case FieldTypeId::TYPE_FIXED32:
                case FieldTypeId::TYPE_SFIXED32:
                case FieldTypeId::TYPE_FIXED64:
                case FieldTypeId::TYPE_SFIXED64:
                {
                    auto base_read_function = this->read_function;
                    this->read_function = [this, base_read_function]() -> NumberType
                    {
                        NumberType value = base_read_function();
                        checkEnumDataTypeValue(value);
                        return value;
                    };

                    auto base_default_function = this->default_function;
                    this->default_function = [this, base_default_function]() -> NumberType
                    {
                        auto value = base_default_function();
                        checkEnumDataTypeValue(value);
                        return value;
                    };
                    break;
                }

                case FieldTypeId::TYPE_STRING:
                case FieldTypeId::TYPE_BYTES:
                {
                    this->write_function = [this](NumberType value)
                    {
                        writeStr(enumDataTypeValueToString(value));
                    };

                    this->read_function = [this]() -> NumberType
                    {
                        readStr(this->text_buffer);
                        return stringToEnumDataTypeValue(this->text_buffer);
                    };

                    this->default_function = [this]() -> NumberType
                    {
                        return stringToEnumDataTypeValue(this->field_descriptor.default_value_string());
                    };
                    break;
                }

                case FieldTypeId::TYPE_ENUM:
                {
                    this->write_function = [this](NumberType value) { writeInt(enumDataTypeValueToProtobufEnumValue(value)); };
                    this->read_function = [this]() -> NumberType { return protobufEnumValueToEnumDataTypeValue(static_cast<int>(readInt())); };
                    this->default_function = [this]() -> NumberType { return protobufEnumValueToEnumDataTypeValue(this->field_descriptor.default_value_enum()->number()); };
                    break;
                }

                default:
                    this->incompatibleColumnType(enum_data_type->getName());
            }
        }

        void checkEnumDataTypeValue(NumberType value)
        {
            (void)enum_data_type->getNameForValue(value); /// Throws an exception if the value isn't defined in the DataTypeEnum.
        }

        std::string_view enumDataTypeValueToString(NumberType value) const { return std::string_view{enum_data_type->getNameForValue(value)}; }
        NumberType stringToEnumDataTypeValue(const absl::string_view & str) const { return enum_data_type->getValue(str); }

        void prepareEnumMapping()
        {
            if (this->field_typeid != FieldTypeId::TYPE_ENUM)
                return;

            const auto & enum_descriptor = *this->field_descriptor.enum_type();

            /// We have two mappings:
            /// enum_data_type: "string->NumberType" and protobuf_enum: string->int".
            /// And here we want to make from those two mapping a new mapping "NumberType->int" (if we're writing protobuf data),
            /// or "int->NumberType" (if we're reading protobuf data).

            auto add_to_mapping = [&](NumberType enum_data_type_value, int protobuf_enum_value)
            {
                if (this->writer)
                    enum_data_type_value_to_protobuf_enum_value_map.emplace(enum_data_type_value, protobuf_enum_value);
                else
                    protobuf_enum_value_to_enum_data_type_value_map.emplace(protobuf_enum_value, enum_data_type_value);
            };

            auto iless = [](std::string_view s1, std::string_view s2) { return ColumnNameWithProtobufFieldNameComparator::less(s1, s2); };
            boost::container::flat_map<std::string_view, int, decltype(iless)> string_to_protobuf_enum_value_map;
            typename decltype(string_to_protobuf_enum_value_map)::sequence_type string_to_protobuf_enum_value_seq;
            for (int i : collections::range(enum_descriptor.value_count()))
                string_to_protobuf_enum_value_seq.emplace_back(enum_descriptor.value(i)->name(), enum_descriptor.value(i)->number());
            string_to_protobuf_enum_value_map.adopt_sequence(std::move(string_to_protobuf_enum_value_seq));

            VectorWithMemoryTracking<NumberType> not_found_by_name_values;
            not_found_by_name_values.reserve(enum_data_type->getValues().size());

            /// Find mapping between enum_data_type and protobuf_enum by name (case insensitively),
            /// i.e. we add to the mapping
            /// NumberType(enum_data_type) -> "NAME"(enum_data_type) ->
            /// -> "NAME"(protobuf_enum, same name) -> int(protobuf_enum)
            for (const auto & [name, value] : enum_data_type->getValues())
            {
                auto it = string_to_protobuf_enum_value_map.find(name);
                if (it != string_to_protobuf_enum_value_map.end())
                    add_to_mapping(value, it->second);
                else
                    not_found_by_name_values.push_back(value);
            }

            if (!not_found_by_name_values.empty())
            {
                /// Find mapping between two enum_data_type and protobuf_enum by value.
                /// If the same value has different names in enum_data_type and protobuf_enum
                /// we can still add it to our mapping, i.e. we add to the mapping
                /// NumberType(enum_data_type) -> int(protobuf_enum, same value)
                for (NumberType value : not_found_by_name_values)
                {
                    if (enum_descriptor.FindValueByNumber(value))
                        add_to_mapping(value, value);
                }
            }

            size_t num_mapped_values = this->writer ? enum_data_type_value_to_protobuf_enum_value_map.size()
                                                    : protobuf_enum_value_to_enum_data_type_value_map.size();

            if (!num_mapped_values && !enum_data_type->getValues().empty() && enum_descriptor.value_count())
            {
                throw Exception(ErrorCodes::DATA_TYPE_INCOMPATIBLE_WITH_PROTOBUF_FIELD,
                    "Couldn't find mapping between data type {} and the enum {} in the protobuf schema",
                    enum_data_type->getName(), quoteString(enum_descriptor.full_name()));
            }
        }

        int enumDataTypeValueToProtobufEnumValue(NumberType value) const
        {
            auto it = enum_data_type_value_to_protobuf_enum_value_map.find(value);
            if (it == enum_data_type_value_to_protobuf_enum_value_map.end())
                cannotConvertValue(toString(value), enum_data_type->getName(), this->field_descriptor.type_name());
            return it->second;
        }

        NumberType protobufEnumValueToEnumDataTypeValue(int value) const
        {
            auto it = protobuf_enum_value_to_enum_data_type_value_map.find(value);
            if (it == protobuf_enum_value_to_enum_data_type_value_map.end())
               cannotConvertValue(toString(value), this->field_descriptor.type_name(), enum_data_type->getName());
            return it->second;
        }

        Int64 readInt() { return ProtobufSerializerSingleValue::readInt(); }
        void writeInt(Int64 value) { ProtobufSerializerSingleValue::writeInt(value); }
        void writeStr(std::string_view str) { ProtobufSerializerSingleValue::writeStr(str); }
        void readStr(String & str) { ProtobufSerializerSingleValue::readStr(str); }
        [[noreturn]] void cannotConvertValue(std::string_view src_value, std::string_view src_type_name, std::string_view dest_type_name) const { ProtobufSerializerSingleValue::cannotConvertValue(src_value, src_type_name, dest_type_name); }

        const boost::intrusive_ptr<const EnumDataType> enum_data_type;
        UnorderedMapWithMemoryTracking<NumberType, int> enum_data_type_value_to_protobuf_enum_value_map;
        UnorderedMapWithMemoryTracking<int, NumberType> protobuf_enum_value_to_enum_data_type_value_map;
    };


    /// Serializes a ColumnDecimal<DecimalType> to any field except TYPE_MESSAGE, TYPE_GROUP, TYPE_ENUM.
    /// DecimalType must be one of the following types: Decimal32, Decimal64, Decimal128, Decimal256, DateTime64.
    template <typename DecimalType>
    class ProtobufSerializerDecimal : public ProtobufSerializerSingleValue
    {
    public:
        using ColumnType = ColumnDecimal<DecimalType>;

        ProtobufSerializerDecimal(
            std::string_view column_name_,
            const DataTypeDecimalBase<DecimalType> & decimal_data_type_,
            const FieldDescriptor & field_descriptor_,
            const ProtobufReaderOrWriter & reader_or_writer_)
            : ProtobufSerializerSingleValue(column_name_, field_descriptor_, reader_or_writer_)
            , precision(decimal_data_type_.getPrecision())
            , scale(decimal_data_type_.getScale())
        {
            setFunctions();
        }

        void writeRow(size_t row_num) override
        {
            const auto & column_decimal = assert_cast<const ColumnType &>(*column);
            write_function(column_decimal.getElement(row_num));
        }

        void readRow(size_t row_num) override
        {
            DecimalType decimal = read_function();
            auto & column_decimal = assert_cast<ColumnType &>(columnRef());
            if (row_num < column_decimal.size())
                column_decimal.getElement(row_num) = decimal;
            else
                column_decimal.insertValue(decimal);
        }

        void insertDefaults(size_t row_num) override
        {
            auto & column_decimal = assert_cast<ColumnType &>(columnRef());
            if (row_num < column_decimal.size())
                return;
            column_decimal.insertValue(getDefaultDecimal());
        }

        void describeTree(WriteBuffer & out, size_t indent) const override
        {
            writeIndent(out, indent) << "ProtobufSerializerDecimal<" << TypeName<DecimalType> << ">: column " << quoteString(column_name)
                                     << " -> field " << quoteString(field_descriptor.full_name()) << " (" << field_descriptor.type_name()
                                     << ")\n";
        }

    private:
        void setFunctions()
        {
            switch (field_typeid)
            {
                case FieldTypeId::TYPE_INT32:
                {
                    write_function = [this](const DecimalType & decimal) { writeInt(decimalToNumber<Int32>(decimal)); };
                    read_function = [this]() -> DecimalType { return numberToDecimal(readInt32()); };
                    default_function = [this]() -> DecimalType { return numberToDecimal(field_descriptor.default_value_int32()); };
                    break;
                }

                case FieldTypeId::TYPE_SINT32:
                {
                    write_function = [this](const DecimalType & decimal) { writeSInt(decimalToNumber<Int32>(decimal)); };
                    read_function = [this]() -> DecimalType { return numberToDecimal(readSInt32()); };
                    default_function = [this]() -> DecimalType { return numberToDecimal(field_descriptor.default_value_int32()); };
                    break;
                }

                case FieldTypeId::TYPE_UINT32:
                {
                    write_function = [this](const DecimalType & decimal) { writeUInt(decimalToNumber<UInt32>(decimal)); };
                    read_function = [this]() -> DecimalType { return numberToDecimal(readUInt32()); };
                    default_function = [this]() -> DecimalType { return numberToDecimal(field_descriptor.default_value_uint32()); };
                    break;
                }

                case FieldTypeId::TYPE_INT64:
                {
                    write_function = [this](const DecimalType & decimal) { writeInt(decimalToNumber<Int64>(decimal)); };
                    read_function = [this]() -> DecimalType { return numberToDecimal(readInt()); };
                    default_function = [this]() -> DecimalType { return numberToDecimal(field_descriptor.default_value_int64()); };
                    break;
                }

                case FieldTypeId::TYPE_SINT64:
                {
                    write_function = [this](const DecimalType & decimal) { writeSInt(decimalToNumber<Int64>(decimal)); };
                    read_function = [this]() -> DecimalType { return numberToDecimal(readSInt()); };
                    default_function = [this]() -> DecimalType { return numberToDecimal(field_descriptor.default_value_int64()); };
                    break;
                }

                case FieldTypeId::TYPE_UINT64:
                {
                    write_function = [this](const DecimalType & decimal) { writeUInt(decimalToNumber<UInt64>(decimal)); };
                    read_function = [this]() -> DecimalType { return numberToDecimal(readUInt()); };
                    default_function = [this]() -> DecimalType { return numberToDecimal(field_descriptor.default_value_uint64()); };
                    break;
                }

                case FieldTypeId::TYPE_FIXED32:
                {
                    write_function = [this](const DecimalType & decimal) { writeFixed<UInt32>(decimalToNumber<UInt32>(decimal)); };
                    read_function = [this]() -> DecimalType { return numberToDecimal(readFixed<UInt32>()); };
                    default_function = [this]() -> DecimalType { return numberToDecimal(field_descriptor.default_value_uint32()); };
                    break;
                }

                case FieldTypeId::TYPE_SFIXED32:
                {
                    write_function = [this](const DecimalType & decimal) { writeFixed<Int32>(decimalToNumber<Int32>(decimal)); };
                    read_function = [this]() -> DecimalType { return numberToDecimal(readFixed<Int32>()); };
                    default_function = [this]() -> DecimalType { return numberToDecimal(field_descriptor.default_value_int32()); };
                    break;
                }

                case FieldTypeId::TYPE_FIXED64:
                {
                    write_function = [this](const DecimalType & decimal) { writeFixed<UInt64>(decimalToNumber<UInt64>(decimal)); };
                    read_function = [this]() -> DecimalType { return numberToDecimal(readFixed<UInt64>()); };
                    default_function = [this]() -> DecimalType { return numberToDecimal(field_descriptor.default_value_uint64()); };
                    break;
                }

                case FieldTypeId::TYPE_SFIXED64:
                {
                    write_function = [this](const DecimalType & decimal) { writeFixed<Int64>(decimalToNumber<Int64>(decimal)); };
                    read_function = [this]() -> DecimalType { return numberToDecimal(readFixed<Int64>()); };
                    default_function = [this]() -> DecimalType { return numberToDecimal(field_descriptor.default_value_int64()); };
                    break;
                }

                case FieldTypeId::TYPE_FLOAT:
                {
                    write_function = [this](const DecimalType & decimal) { writeFixed<Float32>(decimalToNumber<Float32>(decimal)); };
                    read_function = [this]() -> DecimalType { return numberToDecimal(readFixed<Float32>()); };
                    default_function = [this]() -> DecimalType { return numberToDecimal(field_descriptor.default_value_float()); };
                    break;
                }

                case FieldTypeId::TYPE_DOUBLE:
                {
                    write_function = [this](const DecimalType & decimal) { writeFixed<Float64>(decimalToNumber<Float64>(decimal)); };
                    read_function = [this]() -> DecimalType { return numberToDecimal(readFixed<Float64>()); };
                    default_function = [this]() -> DecimalType { return numberToDecimal(field_descriptor.default_value_double()); };
                    break;
                }

                case FieldTypeId::TYPE_BOOL:
                {
                    if (std::is_same_v<DecimalType, DateTime64>)
                        incompatibleColumnType(TypeName<DecimalType>);
                    else
                    {
                        write_function = [this](const DecimalType & decimal)
                        {
                            if (decimal.value == 0)
                                writeInt(0);
                            else if (DecimalComparison<DecimalType, int, EqualsOp>::compare(
                                         decimal, 1, scale, 0, /* check overflow */ true))
                                writeInt(1);
                            else
                            {
                                WriteBufferFromOwnString buf;
                                writeText(decimal, scale, buf, false);
                                cannotConvertValue(buf.str(), TypeName<DecimalType>, field_descriptor.type_name());
                            }
                        };

                        read_function = [this]() -> DecimalType
                        {
                            UInt64 u64 = readUInt();
                            if (u64 < 2)
                                return numberToDecimal(static_cast<UInt64>(u64 != 0));
                            cannotConvertValue(toString(u64), field_descriptor.type_name(), TypeName<DecimalType>);
                        };

                        default_function = [this]() -> DecimalType
                        {
                            return numberToDecimal(static_cast<Int64>(field_descriptor.default_value_bool()));
                        };
                    }
                    break;
                }

                case FieldTypeId::TYPE_STRING:
                case FieldTypeId::TYPE_BYTES:
                {
                    write_function = [this](const DecimalType & decimal)
                    {
                        decimalToString(decimal, text_buffer);
                        writeStr(text_buffer);
                    };

                    read_function = [this]() -> DecimalType
                    {
                        readStr(text_buffer);
                        return stringToDecimal(text_buffer);
                    };

                    default_function = [this]() -> DecimalType { return stringToDecimal(field_descriptor.default_value_string()); };
                    break;
                }

                default:
                    incompatibleColumnType(TypeName<DecimalType>);
            }
        }

        DecimalType getDefaultDecimal()
        {
            if (!default_decimal)
                default_decimal = default_function();
            return *default_decimal;
        }

        template <typename NumberType>
        DecimalType numberToDecimal(NumberType value) const
        {
            return convertToDecimal<DataTypeNumber<NumberType>, DataTypeDecimal<DecimalType>>(value, scale);
        }

        template <typename NumberType>
        NumberType decimalToNumber(const DecimalType & decimal) const
        {
            return DecimalUtils::convertTo<NumberType>(decimal, scale);
        }

        void decimalToString(const DecimalType & decimal, String & str) const
        {
            WriteBufferFromString buf{str};
            if constexpr (std::is_same_v<DecimalType, DateTime64>)
                writeDateTimeText(decimal, scale, buf);
            else
                writeText(decimal, scale, buf, false);
        }

        DecimalType stringToDecimal(const absl::string_view & str) const
        {
            ReadBufferFromString buf(str);
            DecimalType decimal{0};
            if constexpr (std::is_same_v<DecimalType, DateTime64>)
                readDateTime64Text(decimal, scale, buf);
            else
                SerializationDecimal<DecimalType>::readText(decimal, buf, precision, scale);
            return decimal;
        }

        const UInt32 precision;
        const UInt32 scale;
        std::function<void(const DecimalType &)> write_function;
        std::function<DecimalType()> read_function;
        std::function<DecimalType()> default_function;
        std::optional<DecimalType> default_decimal;
        String text_buffer;
    };

    using ProtobufSerializerDateTime64 = ProtobufSerializerDecimal<DateTime64>;


    bool isGoogleTimestampField(const FieldDescriptor & field_descriptor)
    {
        const auto * message_descriptor = field_descriptor.message_type();
        if (message_descriptor == nullptr)
            return false;
        return message_descriptor->well_known_type() == google::protobuf::Descriptor::WELLKNOWNTYPE_TIMESTAMP;
    }


    /// Serializes a DateTime or DateTime64 column to/from a google.protobuf.Timestamp message field.
    template <typename ColumnType>
    class ProtobufSerializerTimestamp : public ProtobufSerializerSingleValue
    {
    public:
        ProtobufSerializerTimestamp(
            std::string_view column_name_,
            UInt32 scale_,
            bool nested_in_nullable_,
            const FieldDescriptor & field_descriptor_,
            const ProtobufReaderOrWriter & reader_or_writer_)
            : ProtobufSerializerSingleValue(column_name_, field_descriptor_, reader_or_writer_)
            , ticks_per_second(DecimalUtils::scaleMultiplier<Int64>(scale_))
            , nanos_per_tick(DecimalUtils::scaleMultiplier<Int64>(9 - scale_))
            , skip_if_empty(!nested_in_nullable_ && shouldSkipZeroOrEmpty(field_descriptor_))
        {
            const auto * message_type = field_descriptor.message_type();
            const auto * seconds_field = message_type ? message_type->FindFieldByName("seconds") : nullptr;
            const auto * nanos_field = message_type ? message_type->FindFieldByName("nanos") : nullptr;
            if (!seconds_field || !nanos_field)
                incompatibleColumnType(is_datetime64 ? "DateTime64" : "DateTime");
            seconds_field_number = seconds_field->number();
            nanos_field_number = nanos_field->number();
        }

        void writeRow(size_t row_num) override
        {
            Int64 seconds = 0;
            Int64 nanos = 0;
            ticksToSecondsAndNanos(getTicks(row_num), seconds, nanos);

            writer->startNestedMessage();
            if (seconds != 0)
                writer->writeInt(seconds_field_number, seconds);
            if (nanos != 0)
                writer->writeInt(nanos_field_number, nanos);
            writer->endNestedMessage(field_tag, /* is_group = */ false, skip_if_empty);
        }

        void readRow(size_t row_num) override
        {
            Int64 seconds = 0;
            Int64 nanos = 0;

            /// Merge repeated fields.
            if (row_num < column->size())
                ticksToSecondsAndNanos(getTicks(row_num), seconds, nanos);

            reader->startNestedMessage();
            int field_number = 0;
            while (reader->readFieldNumber(field_number))
            {
                if (field_number == seconds_field_number)
                    seconds = reader->readInt();
                else if (field_number == nanos_field_number)
                    nanos = reader->readInt();
            }
            reader->endNestedMessage();

            if (nanos < 0 || nanos >= nanos_per_second)
                cannotConvertValue(toString(nanos), field_descriptor.message_type()->full_name(), is_datetime64 ? "DateTime64" : "DateTime");

            if constexpr (is_datetime64)
            {
                if (seconds < MIN_DATETIME64_TIMESTAMP || seconds > MAX_DATETIME64_TIMESTAMP)
                    cannotConvertValue(toString(seconds), field_descriptor.message_type()->full_name(), "DateTime64");
            }

            Int64 ticks = 0;
            if (!DecimalUtils::multiplyAdd<Int64, false>(seconds, ticks_per_second, nanos / nanos_per_tick, ticks))
                cannotConvertValue(toString(seconds), field_descriptor.message_type()->full_name(), is_datetime64 ? "DateTime64" : "DateTime");

            setTicks(row_num, ticks);
        }

        void insertDefaults(size_t row_num) override
        {
            auto & column_data = assert_cast<ColumnType &>(column->assumeMutableRef());
            if (row_num < column_data.size())
                return;
            column_data.insertDefault();
        }

        void describeTree(WriteBuffer & out, size_t indent) const override
        {
            writeIndent(out, indent) << "ProtobufSerializerTimestamp: column " << quoteString(column_name) << " -> field "
                                     << quoteString(field_descriptor.full_name()) << " (" << field_descriptor.type_name() << ")\n";
        }

    private:
        static constexpr bool is_datetime64 = std::is_same_v<ColumnType, ColumnDecimal<DateTime64>>;
        static constexpr Int64 nanos_per_second = 1'000'000'000;

        void ticksToSecondsAndNanos(Int64 ticks, Int64 & seconds, Int64 & nanos) const
        {
            seconds = ticks / ticks_per_second;
            Int64 frac = ticks % ticks_per_second;
            if (frac < 0)
            {
                frac += ticks_per_second;
                --seconds;
            }
            nanos = frac * nanos_per_tick;
        }

        Int64 getTicks(size_t row_num) const
        {
            const auto & column_data = assert_cast<const ColumnType &>(*column);
            if constexpr (is_datetime64)
                return column_data.getElement(row_num).value;
            else
                return static_cast<Int64>(column_data.getElement(row_num));
        }

        void setTicks(size_t row_num, Int64 ticks)
        {
            auto & column_data = assert_cast<ColumnType &>(column->assumeMutableRef());
            if constexpr (is_datetime64)
            {
                const DateTime64 value{ticks};
                if (row_num < column_data.size())
                    column_data.getElement(row_num) = value;
                else
                    column_data.insertValue(value);
            }
            else
            {
                if (ticks < 0 || ticks > std::numeric_limits<UInt32>::max())
                    cannotConvertValue(toString(ticks), field_descriptor.message_type()->full_name(), "DateTime");
                const auto value = static_cast<UInt32>(ticks);
                if (row_num < column_data.size())
                    column_data.getElement(row_num) = value;
                else
                    column_data.insertValue(value);
            }
        }

        const Int64 ticks_per_second;
        const Int64 nanos_per_tick;
        const bool skip_if_empty;
        int seconds_field_number = 1;
        int nanos_field_number = 2;
    };


    /// Serializes a ColumnVector<UInt16> containing dates to a field of any type except TYPE_MESSAGE, TYPE_GROUP, TYPE_BOOL, TYPE_ENUM.
    class ProtobufSerializerDate : public ProtobufSerializerNumber<UInt16>
    {
    public:
        ProtobufSerializerDate(
            std::string_view column_name_,
            const FieldDescriptor & field_descriptor_,
            const ProtobufReaderOrWriter & reader_or_writer_)
            : ProtobufSerializerNumber<UInt16>(column_name_, field_descriptor_, reader_or_writer_)
        {
            setFunctions();
        }

        void describeTree(WriteBuffer & out, size_t indent) const override
        {
            writeIndent(out, indent) << "ProtobufSerializerDate: column " << quoteString(column_name) << " -> field "
                                     << quoteString(field_descriptor.full_name()) << " (" << field_descriptor.type_name() << ")\n";
        }

    private:
        void setFunctions()
        {
            switch (field_typeid)
            {
                case FieldTypeId::TYPE_INT32:
                case FieldTypeId::TYPE_SINT32:
                case FieldTypeId::TYPE_UINT32:
                case FieldTypeId::TYPE_INT64:
                case FieldTypeId::TYPE_SINT64:
                case FieldTypeId::TYPE_UINT64:
                case FieldTypeId::TYPE_FIXED32:
                case FieldTypeId::TYPE_SFIXED32:
                case FieldTypeId::TYPE_FIXED64:
                case FieldTypeId::TYPE_SFIXED64:
                case FieldTypeId::TYPE_FLOAT:
                case FieldTypeId::TYPE_DOUBLE:
                    break; /// already set in ProtobufSerializerNumber<UInt16>::setFunctions().

                case FieldTypeId::TYPE_STRING:
                case FieldTypeId::TYPE_BYTES:
                {
                    write_function = [this](UInt16 value)
                    {
                        dateToString(static_cast<DayNum>(value), text_buffer);
                        writeStr(text_buffer);
                    };

                    read_function = [this]() -> UInt16
                    {
                        readStr(text_buffer);
                        return stringToDate(text_buffer);
                    };

                    default_function = [this]() -> UInt16 { return stringToDate(field_descriptor.default_value_string()); };
                    break;
                }

                default:
                    incompatibleColumnType("Date");
            }
        }

        static void dateToString(DayNum date, String & str)
        {
            WriteBufferFromString buf{str};
            writeText(date, buf);
        }

        static DayNum stringToDate(const absl::string_view & str)
        {
            DayNum date;
            ReadBufferFromString buf{str};
            readDateText(date, buf);
            return date;
        }
    };

    class ProtobufSerializerDate32 : public ProtobufSerializerNumber<Int32>
    {
    public:
        ProtobufSerializerDate32(
            std::string_view column_name_,
            const FieldDescriptor & field_descriptor_,
            const ProtobufReaderOrWriter & reader_or_writer_)
            : ProtobufSerializerNumber<Int32>(column_name_, field_descriptor_, reader_or_writer_)
        {
            setFunctions();
        }

        void describeTree(WriteBuffer & out, size_t indent) const override
        {
            writeIndent(out, indent) << "ProtobufSerializerDate32: column " << quoteString(column_name) << " -> field "
                                     << quoteString(field_descriptor.full_name()) << " (" << field_descriptor.type_name() << ")\n";
        }

    private:
        void setFunctions()
        {
            switch (field_typeid)
            {
                case FieldTypeId::TYPE_INT32:
                case FieldTypeId::TYPE_SINT32:
                case FieldTypeId::TYPE_UINT32:
                case FieldTypeId::TYPE_INT64:
                case FieldTypeId::TYPE_SINT64:
                case FieldTypeId::TYPE_UINT64:
                case FieldTypeId::TYPE_FIXED32:
                case FieldTypeId::TYPE_SFIXED32:
                case FieldTypeId::TYPE_FIXED64:
                case FieldTypeId::TYPE_SFIXED64:
                case FieldTypeId::TYPE_FLOAT:
                case FieldTypeId::TYPE_DOUBLE:
                    break; /// already set in ProtobufSerializerNumber<Int32>::setFunctions().

                case FieldTypeId::TYPE_STRING:
                case FieldTypeId::TYPE_BYTES:
                {
                    write_function = [this](Int32 value)
                    {
                        dateToString(static_cast<ExtendedDayNum>(value), text_buffer);
                        writeStr(text_buffer);
                    };

                    read_function = [this]() -> Int32
                    {
                        readStr(text_buffer);
                        return stringToDate(text_buffer);
                    };

                    default_function = [this]() -> Int32 { return stringToDate(field_descriptor.default_value_string()); };
                    break;
                }

                default:
                    incompatibleColumnType("Date32");
            }
        }

        static void dateToString(ExtendedDayNum date, String & str)
        {
            WriteBufferFromString buf{str};
            writeDateText(date, buf);
        }

        static ExtendedDayNum stringToDate(const absl::string_view & str)
        {
            ExtendedDayNum date;
            ReadBufferFromString buf{str};
            readDateText(date, buf);
            return date;
        }
    };

    class ProtobufSerializerIPv4 : public ProtobufSerializerNumber<IPv4>
    {
    public:
        ProtobufSerializerIPv4(
            std::string_view column_name_,
            const FieldDescriptor & field_descriptor_,
            const ProtobufReaderOrWriter & reader_or_writer_)
            : ProtobufSerializerNumber<IPv4>(column_name_, field_descriptor_, reader_or_writer_)
        {
            setFunctions();
        }

        void describeTree(WriteBuffer & out, size_t indent) const override
        {
            writeIndent(out, indent) << "ProtobufSerializerDate: column " << quoteString(column_name) << " -> field "
                                     << quoteString(field_descriptor.full_name()) << " (" << field_descriptor.type_name() << ")\n";
        }

    private:
        void setFunctions()
        {
            switch (field_typeid)
            {
                /// An address is written to a signed 32-bit field as the `Int32` with the same bits, and read back from it.
                case FieldTypeId::TYPE_INT32:
                    setSigned32BitFunctions([this](Int32 value) { writeInt(value); }, [this] { return readInt(); });
                    break;

                case FieldTypeId::TYPE_SINT32:
                    setSigned32BitFunctions([this](Int32 value) { writeSInt(value); }, [this] { return readSInt(); });
                    break;

                case FieldTypeId::TYPE_SFIXED32:
                    setSigned32BitFunctions([this](Int32 value) { writeFixed<Int32>(value); }, [this] { return readFixed<Int32>(); });
                    break;

                case FieldTypeId::TYPE_UINT32:
                case FieldTypeId::TYPE_INT64:
                case FieldTypeId::TYPE_SINT64:
                case FieldTypeId::TYPE_UINT64:
                case FieldTypeId::TYPE_FIXED32:
                case FieldTypeId::TYPE_FIXED64:
                case FieldTypeId::TYPE_SFIXED64:
                case FieldTypeId::TYPE_FLOAT:
                case FieldTypeId::TYPE_DOUBLE:
                    break; /// already set in ProtobufSerializerNumber<IPv4>::setFunctions().

                case FieldTypeId::TYPE_STRING:
                case FieldTypeId::TYPE_BYTES:
                {
                    write_function = [this](IPv4 value)
                    {
                        ipv4ToString(value, text_buffer);
                        writeStr(text_buffer);
                    };

                    read_function = [this]() -> IPv4
                    {
                        readStr(text_buffer);
                        return stringToIPv4(text_buffer);
                    };

                    default_function = [this]() -> IPv4 { return stringToIPv4(field_descriptor.default_value_string()); };
                    break;
                }

                default:
                    incompatibleColumnType("IPv4");
            }
        }

        template <typename WriteFunction, typename ReadFunction>
        void setSigned32BitFunctions(WriteFunction write, ReadFunction read)
        {
            write_function = [write](IPv4 value) { write(static_cast<Int32>(value.toUnderType())); };
            read_function = [read]() -> IPv4 { return IPv4(static_cast<UInt32>(static_cast<Int32>(read()))); };
            default_function = [this]() -> IPv4 { return IPv4(static_cast<UInt32>(field_descriptor.default_value_int32())); };
        }

        static void ipv4ToString(IPv4 value, String & str)
        {
            WriteBufferFromString buf{str};
            writeIPv4Text(value, buf);
        }

        static IPv4 stringToIPv4(const absl::string_view & str)
        {
            IPv4 value;
            ReadBufferFromString buf{str};
            readIPv4Text(value, buf);
            return value;
        }
    };

    /// Serializes a ColumnVector<UInt32> containing datetimes to a field of any type except TYPE_MESSAGE, TYPE_GROUP, TYPE_BOOL, TYPE_ENUM.
    class ProtobufSerializerDateTime : public ProtobufSerializerNumber<UInt32>
    {
    public:
        ProtobufSerializerDateTime(
            std::string_view column_name_,
            const DataTypeDateTime & type,
            const FieldDescriptor & field_descriptor_,
            const ProtobufReaderOrWriter & reader_or_writer_)
            : ProtobufSerializerNumber<UInt32>(column_name_, field_descriptor_, reader_or_writer_),
            date_lut(type.getTimeZone())
        {
            setFunctions();
        }

        void describeTree(WriteBuffer & out, size_t indent) const override
        {
            writeIndent(out, indent) << "ProtobufSerializerDateTime: column " << quoteString(column_name) << " -> field "
                                     << quoteString(field_descriptor.full_name()) << " (" << field_descriptor.type_name() << ")\n";
        }

    protected:
        const DateLUTImpl & date_lut;

        void setFunctions()
        {
            switch (field_typeid)
            {
                case FieldTypeId::TYPE_INT32:
                case FieldTypeId::TYPE_SINT32:
                case FieldTypeId::TYPE_UINT32:
                case FieldTypeId::TYPE_INT64:
                case FieldTypeId::TYPE_SINT64:
                case FieldTypeId::TYPE_UINT64:
                case FieldTypeId::TYPE_FIXED32:
                case FieldTypeId::TYPE_SFIXED32:
                case FieldTypeId::TYPE_FIXED64:
                case FieldTypeId::TYPE_SFIXED64:
                case FieldTypeId::TYPE_FLOAT:
                case FieldTypeId::TYPE_DOUBLE:
                    break; /// already set in ProtobufSerializerNumber<UInt32>::setFunctions().

                case FieldTypeId::TYPE_STRING:
                case FieldTypeId::TYPE_BYTES:
                {
                    write_function = [this](UInt32 value)
                    {
                        dateTimeToString(value, text_buffer, date_lut);
                        writeStr(text_buffer);
                    };

                    read_function = [this]() -> UInt32
                    {
                        readStr(text_buffer);
                        return static_cast<UInt32>(stringToDateTime(text_buffer, date_lut));
                    };

                    default_function = [this]() -> UInt32
                    {
                        return static_cast<UInt32>(stringToDateTime(std::string(field_descriptor.default_value_string()), date_lut));
                    };
                    break;
                }

                default:
                    incompatibleColumnType("DateTime");
            }
        }

        static void dateTimeToString(time_t tm, String & str, const DateLUTImpl & lut)
        {
            WriteBufferFromString buf{str};
            writeDateTimeText(tm, buf, lut);
        }

        static time_t stringToDateTime(const String & str, const DateLUTImpl & lut)
        {
            ReadBufferFromString buf{str};
            time_t tm = 0;
            readDateTimeText(tm, buf, lut);
            return std::max<time_t>(tm, 0);
        }
    };


    /// Serializes a ColumnVector<UUID> containing UUIDs to a field of type TYPE_STRING or TYPE_BYTES.
    class ProtobufSerializerUUID : public ProtobufSerializerSingleValue
    {
    public:
        ProtobufSerializerUUID(
            std::string_view column_name_,
            const google::protobuf::FieldDescriptor & field_descriptor_,
            const ProtobufReaderOrWriter & reader_or_writer_)
            : ProtobufSerializerSingleValue(column_name_, field_descriptor_, reader_or_writer_)
        {
            setFunctions();
        }

        void writeRow(size_t row_num) override
        {
            const auto & column_vector = assert_cast<const ColumnVector<UUID> &>(*column);
            write_function(column_vector.getElement(row_num));
        }

        void readRow(size_t row_num) override
        {
            UUID value = read_function();
            auto & column_vector = assert_cast<ColumnVector<UUID> &>(columnRef());
            if (row_num < column_vector.size())
                column_vector.getElement(row_num) = value;
            else
                column_vector.insertValue(value);
        }

        void insertDefaults(size_t row_num) override
        {
            auto & column_vector = assert_cast<ColumnVector<UUID> &>(columnRef());
            if (row_num < column_vector.size())
                return;
            column_vector.insertDefault();
        }

        void describeTree(WriteBuffer & out, size_t indent) const override
        {
            writeIndent(out, indent) << "ProtobufSerializerUUID: column " << quoteString(column_name) << " -> field "
                                     << quoteString(field_descriptor.full_name()) << " (" << field_descriptor.type_name() << ")\n";
        }

    private:
        void setFunctions()
        {
            if ((field_typeid != FieldTypeId::TYPE_STRING) && (field_typeid != FieldTypeId::TYPE_BYTES))
                incompatibleColumnType("UUID");

            write_function = [this](UUID value)
            {
                uuidToString(value, text_buffer);
                writeStr(text_buffer);
            };

            read_function = [this]() -> UUID
            {
                readStr(text_buffer);
                return parse<UUID>(text_buffer);
            };

            default_function = [this]() -> UUID { return parse<UUID>(field_descriptor.default_value_string()); };
        }

        static void uuidToString(const UUID & uuid, String & str)
        {
            WriteBufferFromString buf{str};
            writeText(uuid, buf);
        }

        std::function<void(UUID)> write_function;
        std::function<UUID()> read_function;
        std::function<UUID()> default_function;
        String text_buffer;
    };

    /// Serializes a ColumnVector<IPv6> containing IPv6s to a field of type TYPE_STRING or TYPE_BYTES.
    class ProtobufSerializerIPv6 : public ProtobufSerializerSingleValue
    {
    public:
        ProtobufSerializerIPv6(
            std::string_view column_name_,
            const google::protobuf::FieldDescriptor & field_descriptor_,
            const ProtobufReaderOrWriter & reader_or_writer_)
            : ProtobufSerializerSingleValue(column_name_, field_descriptor_, reader_or_writer_)
        {
            setFunctions();
        }

        void writeRow(size_t row_num) override
        {
            const auto & column_vector = assert_cast<const ColumnVector<IPv6> &>(*column);
            write_function(column_vector.getElement(row_num));
        }

        void readRow(size_t row_num) override
        {
            IPv6 value = read_function();
            auto & column_vector = assert_cast<ColumnVector<IPv6> &>(columnRef());
            if (row_num < column_vector.size())
                column_vector.getElement(row_num) = value;
            else
                column_vector.insertValue(value);
        }

        void insertDefaults(size_t row_num) override
        {
            auto & column_vector = assert_cast<ColumnVector<IPv6> &>(columnRef());
            if (row_num < column_vector.size())
                return;
            column_vector.insertDefault();
        }

        void describeTree(WriteBuffer & out, size_t indent) const override
        {
            writeIndent(out, indent) << "ProtobufSerializer" << TypeName<IPv6> << ": column " << quoteString(column_name) << " -> field "
                                     << quoteString(field_descriptor.full_name()) << " (" << field_descriptor.type_name() << ")\n";
        }

    private:
        void setFunctions()
        {
            if ((field_typeid != FieldTypeId::TYPE_STRING) && (field_typeid != FieldTypeId::TYPE_BYTES))
                incompatibleColumnType(TypeName<IPv6>);

            write_function = [this](IPv6 value)
            {
                text_buffer = String(IPV6_BINARY_LENGTH, '\0');
                memcpy(text_buffer.data(), &value.toUnderType(), IPV6_BINARY_LENGTH);
                writeStr(text_buffer);
            };

            read_function = [this]() -> IPv6
            {
                readStr(text_buffer);
                if (text_buffer.size() != IPV6_BINARY_LENGTH)
                    throw Exception(ErrorCodes::PROTOBUF_BAD_CAST,
                                    "Could not convert bytes field {} to IPv6 for inserting into column {} - field size {} is not equal to IPv6 size {}",
                                    field_descriptor.full_name(), column_name, text_buffer.size(), IPV6_BINARY_LENGTH);
                IPv6 value;
                memcpy(&value.toUnderType(), text_buffer.data(), IPV6_BINARY_LENGTH);
                return value;
            };

            default_function = [this]() -> IPv6 { return parse<IPv6>(field_descriptor.default_value_string()); };
        }

        std::function<void(IPv6)> write_function;
        std::function<IPv6()> read_function;
        std::function<IPv6()> default_function;
        String text_buffer;
    };

    using ProtobufSerializerInterval = ProtobufSerializerNumber<Int64>;


    /// Serializes a ColumnAggregateFunction to a field of type TYPE_STRING or TYPE_BYTES.
    class ProtobufSerializerAggregateFunction : public ProtobufSerializerSingleValue
    {
    public:
        ProtobufSerializerAggregateFunction(
            std::string_view column_name_,
            const boost::intrusive_ptr<const DataTypeAggregateFunction> & aggregate_function_data_type_,
            const google::protobuf::FieldDescriptor & field_descriptor_,
            const ProtobufReaderOrWriter & reader_or_writer_)
            : ProtobufSerializerSingleValue(column_name_, field_descriptor_, reader_or_writer_)
            , aggregate_function_data_type(aggregate_function_data_type_)
            , aggregate_function(aggregate_function_data_type->getFunction())
        {
            if ((field_typeid != FieldTypeId::TYPE_STRING) && (field_typeid != FieldTypeId::TYPE_BYTES))
                incompatibleColumnType(aggregate_function_data_type->getName());
        }

        void writeRow(size_t row_num) override
        {
            const auto & column_af = assert_cast<const ColumnAggregateFunction &>(*column);
            dataToString(column_af.getData()[row_num], text_buffer);
            writeStr(text_buffer);
        }

        void readRow(size_t row_num) override
        {
            auto & column_af = assert_cast<ColumnAggregateFunction &>(columnRef());
            Arena & arena = column_af.createOrGetArena();
            AggregateDataPtr data = nullptr;
            readStr(text_buffer);
            data = stringToData(text_buffer, arena);

            if (row_num < column_af.size())
            {
                auto * old_data = std::exchange(column_af.getData()[row_num], data);
                aggregate_function->destroy(old_data);
            }
            else
                pushBackOrDestroy(column_af, data);
        }

        void insertDefaults(size_t row_num) override
        {
            auto & column_af = assert_cast<ColumnAggregateFunction &>(columnRef());
            if (row_num < column_af.size())
                return;

            Arena & arena = column_af.createOrGetArena();
            AggregateDataPtr data = stringToData(std::string(field_descriptor.default_value_string()), arena);
            pushBackOrDestroy(column_af, data);
        }

        void describeTree(WriteBuffer & out, size_t indent) const override
        {
            writeIndent(out, indent) << "ProtobufSerializerAggregateFunction: column " << quoteString(column_name) << " -> field "
                                     << quoteString(field_descriptor.full_name()) << " (" << field_descriptor.type_name() << ")\n";
        }

    private:
        /// `push_back` can throw, and until it succeeds nothing owns `data`: `destroy` walks only
        /// the column container, so a stranded state could never be freed.
        void pushBackOrDestroy(ColumnAggregateFunction & column_af, AggregateDataPtr data) const
        {
            try
            {
                column_af.getData().push_back(data);
            }
            catch (...)
            {
                aggregate_function->destroy(data);
                throw;
            }
        }

        void dataToString(ConstAggregateDataPtr data, String & str) const
        {
            WriteBufferFromString buf{str};
            aggregate_function->serialize(data, buf, aggregate_function_data_type->getVersion());
        }

        AggregateDataPtr stringToData(const String & str, Arena & arena) const
        {
            size_t size_of_state = aggregate_function->sizeOfData();
            AggregateDataPtr data = arena.alignedAlloc(size_of_state, aggregate_function->alignOfData());
            aggregate_function->create(data);
            try
            {
                ReadBufferFromMemory buf(str.data(), str.length());
                aggregate_function->deserialize(data, buf, aggregate_function_data_type->getVersion(), &arena);
                if (!buf.eof())
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "AggregateFunction state for `{}` has {} trailing byte(s) after deserialization",
                        aggregate_function->getName(),
                        buf.available());
                return data;
            }
            catch (...)
            {
                aggregate_function->destroy(data);
                throw;
            }
        }

        const boost::intrusive_ptr<const DataTypeAggregateFunction> aggregate_function_data_type;
        AggregateFunctionPtr aggregate_function;
        String text_buffer;
    };


    /// Wraps a protobuf `oneof` member and updates its presence column.
    /// The nested serializer can be null for a known message branch whose payload
    /// has no matching target columns. In that case the wrapper records presence,
    /// and `ProtobufReader` skips the unread field payload before reading the next field.
    class ProtobufSerializerOneOf : public ProtobufSerializer
    {
    public:
        explicit ProtobufSerializerOneOf(std::unique_ptr<ProtobufSerializer> nested_serializer_, std::string_view oneof_column_name_, size_t presence_column_idx_, int presence_value_)
            : nested_serializer(std::move(nested_serializer_))
            , oneof_column_name(oneof_column_name_)
            , presence_column_idx(presence_column_idx_)
            , presence_value(presence_value_)
        {
        }

        void setColumns(const ColumnPtr * columns, size_t num_columns) override
        {
            chassert(num_columns > presence_column_idx);

            Columns cols;
            cols.reserve(num_columns - 1);
            for (size_t i : collections::range(num_columns))
            {
                if (i == presence_column_idx)
                {
                    presence_column = borrowColumnRef(columns[presence_column_idx]).getPtr();
                }
                else
                {
                    cols.push_back(columns[i]->getPtr());
                }
            }
            if (nested_serializer)
                nested_serializer->setColumns(cols.data(), cols.size());
        }

        void setColumns(const MutableColumnPtr * columns, size_t num_columns) override
        {
            Columns cols;
            cols.reserve(num_columns);
            for (size_t i : collections::range(num_columns))
                cols.push_back(columns[i]->getPtr());
            setColumns(cols.data(), cols.size());
        }

        void writeRow([[maybe_unused]] size_t row_num) override
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "OneOf is not implemented for writes");
        }

        void readRow(size_t row_num) override
        {
            bool presence_inserted = false;
            if (presence_column)
            {
                if (row_num < presence_column->size())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid protobuf data: OneOf has more than one value to track via column `{}`", oneof_column_name);
                presence_column->insert(presence_value);
                presence_inserted = true;
            }
            if (nested_serializer)
                readNestedWithRollback(presence_inserted, [&] { nested_serializer->readRow(row_num); });
        }

        void insertDefaults(size_t row_num) override
        {
            /// Sibling `oneof` wrappers share this column; another branch may have
            /// already inserted the value for the current row.
            bool presence_inserted = false;
            if (row_num >= presence_column->size())
            {
                presence_column->insert(0);
                presence_inserted = true;
            }

            if (nested_serializer)
                readNestedWithRollback(presence_inserted, [&] { nested_serializer->insertDefaults(row_num); });
        }

        void resetState() override
        {
            if (nested_serializer)
                nested_serializer->resetState();
        }

        void throwPendingErrors() override
        {
            if (nested_serializer)
                nested_serializer->throwPendingErrors();
        }

        void setPendingErrorsFlag(bool * flag) override
        {
            if (nested_serializer)
                nested_serializer->setPendingErrorsFlag(flag);
        }

        /// The presence tag is published before the selected branch payload is read. If the nested
        /// step throws, take the tag back so the presence column does not run one row ahead of the
        /// branch columns (the same row-level rollback the `Nullable` and array serializers do).
        template <typename F>
        void readNestedWithRollback(bool presence_inserted, F && read_nested)
        {
            try
            {
                read_nested();
            }
            catch (...)
            {
                if (presence_inserted)
                    presence_column->popBack(1);
                throw;
            }
        }

        void describeTree(WriteBuffer & out, size_t indent) const override
        {
            writeIndent(out, indent) << "ProtobufSerializerOneOf " << oneof_column_name << ", idx " << presence_column_idx << "->\n";
            if (nested_serializer)
                nested_serializer->describeTree(out, indent + 1);
            else
                writeIndent(out, indent + 1) << "No serializer\n";
        }

    private:
        const std::unique_ptr<ProtobufSerializer> nested_serializer;
        std::string_view oneof_column_name;
        size_t presence_column_idx;
        int presence_value;
        MutableColumnPtr presence_column;
    };


    /// Serializes a ColumnNullable.
    class ProtobufSerializerNullable : public ProtobufSerializer
    {
    public:
        ProtobufSerializerNullable(DataTypePtr nested_type_, std::unique_ptr<ProtobufSerializer> nested_serializer_)
            : nested_type(std::move(nested_type_)), nested_serializer(std::move(nested_serializer_))
        {
        }

        void setColumns(const ColumnPtr * columns, size_t num_columns) override
        {
            if (num_columns != 1)
                wrongNumberOfColumns(num_columns, "1");
            column = columns[0];
            const auto & column_nullable = assert_cast<const ColumnNullable &>(*column);
            ColumnPtr nested_column = column_nullable.getNestedColumnPtr();
            nested_serializer->setColumns(&nested_column, 1);
        }

        void setColumns(const MutableColumnPtr * columns, size_t num_columns) override
        {
            if (num_columns != 1)
                wrongNumberOfColumns(num_columns, "1");
            ColumnPtr column0 = columns[0]->getPtr();
            setColumns(&column0, 1);
        }

        void writeRow(size_t row_num) override
        {
            const auto & column_nullable = assert_cast<const ColumnNullable &>(*column);
            if (!column_nullable.isNullAt(row_num))
                nested_serializer->writeRow(row_num);
        }

        void readRow(size_t row_num) override
        {
            auto & column_nullable = assert_cast<ColumnNullable &>(borrowColumnRef(column));
            /// The nested column and null-map column are stored inside `ColumnNullable` as `WrappedPtr`s,
            /// and the leaf serializer holds its own `ColumnPtr` to the nested column, so `use_count > 1`.
            /// Bypass the `assumeMutableRef` assertion by borrowing through the column pointers directly.
            auto & nested_column = borrowColumnRef(column_nullable.getNestedColumnPtr());
            auto & null_map_column = assert_cast<ColumnUInt8 &>(borrowColumnRef(column_nullable.getNullMapColumnPtr()));
            auto & null_map = null_map_column.getData();
            size_t old_size = null_map.size();

            /// A NULL `Tuple` row holds defaults of the column, not read data,
            /// so a later read of the message or repeated field goes into a new row, as the first read does.
            bool null_row_removed = false;
            if (row_num < old_size && null_map[row_num] && isTuple(nested_type))
            {
                if (row_num + 1 != old_size)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot replace an element in the middle of ColumnNullable");
                popBackBorrowed(column_nullable, 1);
                old_size = row_num;
                null_row_removed = true;
            }

            try
            {
                nested_serializer->readRow(row_num);
            }
            catch (...)
            {
                if (null_row_removed)
                {
                    /// Put the NULL row back: the enclosing message rolls back to the size at the start of its occurrence.
                    LockMemoryExceptionInThread lock(VariableContext::Global);
                    if (nested_column.size() > row_num)
                        popBackBorrowed(nested_column, nested_column.size() - row_num);
                    insertDefaults(row_num);
                }
                throw;
            }

            if (row_num < old_size)
            {
                null_map[row_num] = false;
            }
            else
            {
                size_t new_size = nested_column.size();
                if (new_size != old_size + 1)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Size of ColumnNullable is unexpected");
                try
                {
                    null_map.push_back(false);
                }
                catch (...)
                {
                    popBackBorrowed(nested_column, 1);
                    throw;
                }
            }
        }

        void insertDefaults(size_t row_num) override
        {
            auto & column_nullable = assert_cast<ColumnNullable &>(borrowColumnRef(column));
            if (row_num < column_nullable.size())
                return;
            /// `ColumnNullable::insertDefault` goes through `getNestedColumn()` non-const, which dereferences
            /// the nested `WrappedPtr` and triggers the `use_count == 1` assertion; the nested serializer
            /// holds an additional `ColumnPtr` to the same column, so we borrow through pointers instead.
            /// The nested column can itself be composite (e.g. `Nullable(Tuple(...))`) with sub-columns
            /// held by the nested serializers, so it is also filled through the borrowed pointers.
            auto & nested_column = borrowColumnRef(column_nullable.getNestedColumnPtr());
            insertDefaultBorrowed(nested_column);
            /// Mirror `ColumnNullable::insertDefault`: keep the nested column and the null map
            /// in sync even if appending to the null map throws (e.g. on a memory limit).
            try
            {
                assert_cast<ColumnUInt8 &>(borrowColumnRef(column_nullable.getNullMapColumnPtr())).getData().push_back(true);
            }
            catch (...)
            {
                popBackBorrowed(nested_column, 1);
                throw;
            }
        }

        /// The value of an empty Google wrapper; with `is_null`, NULL over that value (an absent wrapper).
        void insertNestedDefaults(size_t row_num, EnumWrapperDefault enum_default, bool is_null = false)
        {
            auto & column_nullable = assert_cast<ColumnNullable &>(borrowColumnRef(column));
            if (row_num < column_nullable.size())
            {
                /// An earlier occurrence of the parent message did not have the wrapper.
                if (!is_null)
                    assert_cast<ColumnUInt8 &>(borrowColumnRef(column_nullable.getNullMapColumnPtr())).getData()[row_num] = false;
                return;
            }
            auto & nested_column = borrowColumnRef(column_nullable.getNestedColumnPtr());
            /// A `String` gets the text of the wrapper's default value, as without `Nullable`: formatting it cannot fail.
            if (isString(nested_type))
                nested_serializer->insertDefaults(row_num);
            else
                insertDefaultBorrowed(nested_column, nested_type.get(), enum_default);
            /// Same rollback contract as in `insertDefaults` above.
            try
            {
                assert_cast<ColumnUInt8 &>(borrowColumnRef(column_nullable.getNullMapColumnPtr())).getData().push_back(is_null);
            }
            catch (...)
            {
                popBackBorrowed(nested_column, 1);
                throw;
            }
        }

        void resetState() override
        {
            nested_serializer->resetState();
        }

        void throwPendingErrors() override { nested_serializer->throwPendingErrors(); }
        void setPendingErrorsFlag(bool * flag) override { nested_serializer->setPendingErrorsFlag(flag); }

        void describeTree(WriteBuffer & out, size_t indent) const override
        {
            writeIndent(out, indent) << "ProtobufSerializerNullable ->\n";
            nested_serializer->describeTree(out, indent + 1);
        }

    private:
        const DataTypePtr nested_type;
        const std::unique_ptr<ProtobufSerializer> nested_serializer;
        ColumnPtr column;
    };


    /// Serializes a ColumnMap.
    class ProtobufSerializerMap : public ProtobufSerializer
    {
    public:
        explicit ProtobufSerializerMap(std::unique_ptr<ProtobufSerializer> nested_serializer_)
            : nested_serializer(std::move(nested_serializer_))
        {
        }

        void setColumns(const ColumnPtr * columns, size_t num_columns) override
        {
            if (num_columns != 1)
                wrongNumberOfColumns(num_columns, "1");
            const auto & column_map = assert_cast<const ColumnMap &>(*columns[0]);
            ColumnPtr nested_column = column_map.getNestedColumnPtr();
            nested_serializer->setColumns(&nested_column, 1);
        }

        void setColumns(const MutableColumnPtr * columns, size_t num_columns) override
        {
            if (num_columns != 1)
                wrongNumberOfColumns(num_columns, "1");
            ColumnPtr column0 = columns[0]->getPtr();
            setColumns(&column0, 1);
        }

        void writeRow(size_t row_num) override { nested_serializer->writeRow(row_num); }
        void readRow(size_t row_num) override { nested_serializer->readRow(row_num); }
        void insertDefaults(size_t row_num) override { nested_serializer->insertDefaults(row_num); }
        void resetState() override { nested_serializer->resetState(); }

        void describeTree(WriteBuffer & out, size_t indent) const override
        {
            writeIndent(out, indent) << "ProtobufSerializerMap ->\n";
            nested_serializer->describeTree(out, indent + 1);
        }

    private:
        const std::unique_ptr<ProtobufSerializer> nested_serializer;
    };


    /// Serializes a ColumnLowCardinality.
    class ProtobufSerializerLowCardinality : public ProtobufSerializer
    {
    public:
        explicit ProtobufSerializerLowCardinality(std::unique_ptr<ProtobufSerializer> nested_serializer_)
            : nested_serializer(std::move(nested_serializer_))
        {
        }

        void setColumns(const ColumnPtr * columns, size_t num_columns) override
        {
            if (num_columns != 1)
                wrongNumberOfColumns(num_columns, "1");
            column = columns[0];
            const auto & column_lc = assert_cast<const ColumnLowCardinality &>(*column);
            ColumnPtr nested_column = column_lc.getDictionary().getNestedColumn();
            nested_serializer->setColumns(&nested_column, 1);
            read_value_column_set = false;
        }

        void setColumns(const MutableColumnPtr * columns, size_t num_columns) override
        {
            if (num_columns != 1)
                wrongNumberOfColumns(num_columns, "1");
            ColumnPtr column0 = columns[0]->getPtr();
            setColumns(&column0, 1);
        }

        void writeRow(size_t row_num) override
        {
            const auto & column_lc = assert_cast<const ColumnLowCardinality &>(*column);
            size_t unique_row_number = column_lc.getIndexes().getUInt(row_num);
            nested_serializer->writeRow(unique_row_number);
        }

        void readRow(size_t row_num) override
        {
            auto & column_lc = assert_cast<ColumnLowCardinality &>(borrowColumnRef(column));

            if (!read_value_column_set)
            {
                if (!read_value_column)
                {
                    ColumnPtr nested_column = column_lc.getDictionary().getNestedColumn();
                    read_value_column = nested_column->cloneEmpty();
                }
                nested_serializer->setColumns(&read_value_column, 1);
                read_value_column_set = true;
            }

            popBackBorrowed(*read_value_column, read_value_column->size());
            nested_serializer->readRow(0);

            if (row_num < column_lc.size())
            {
                if (row_num != column_lc.size() - 1)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot replace an element in the middle of ColumnLowCardinality");
                column_lc.popBack(1);
            }

            column_lc.insertFromFullColumn(*read_value_column, 0);
        }

        void insertDefaults(size_t row_num) override
        {
            auto & column_lc = assert_cast<ColumnLowCardinality &>(borrowColumnRef(column));
            if (row_num < column_lc.size())
                return;

            if (!default_value_column)
            {
                auto value_column = column_lc.getDictionary().getNestedColumn()->cloneEmpty();
                read_value_column_set = false;
                nested_serializer->setColumns(&value_column, 1);
                nested_serializer->insertDefaults(0);
                default_value_column = std::move(value_column);
            }

            column_lc.insertFromFullColumn(*default_value_column, 0);
        }

        /// The value of an empty Google wrapper, see `ProtobufSerializerNullable::insertNestedDefaults`.
        void insertNestedDefaults(size_t row_num, EnumWrapperDefault enum_default)
        {
            auto & column_lc = assert_cast<ColumnLowCardinality &>(borrowColumnRef(column));
            if (row_num < column_lc.size())
            {
                /// NULL here means an earlier occurrence of the parent message did not have the wrapper.
                if (row_num != column_lc.size() - 1 || !column_lc.isNullAt(row_num))
                    return;
                column_lc.popBack(1);
            }

            if (!empty_wrapper_value_column)
            {
                auto value_column = column_lc.getDictionary().getNestedColumn()->cloneEmpty();
                read_value_column_set = false;
                nested_serializer->setColumns(&value_column, 1);
                assert_cast<ProtobufSerializerNullable &>(*nested_serializer).insertNestedDefaults(0, enum_default);
                empty_wrapper_value_column = std::move(value_column);
            }

            column_lc.insertFromFullColumn(*empty_wrapper_value_column, 0);
        }

        void resetState() override
        {
            nested_serializer->resetState();
        }

        void describeTree(WriteBuffer & out, size_t indent) const override
        {
            writeIndent(out, indent) << "ProtobufSerializerLowCardinality ->\n";
            nested_serializer->describeTree(out, indent + 1);
        }

    private:
        const std::unique_ptr<ProtobufSerializer> nested_serializer;
        ColumnPtr column;
        MutableColumnPtr read_value_column;
        bool read_value_column_set = false;
        MutableColumnPtr default_value_column;
        MutableColumnPtr empty_wrapper_value_column;
    };


    /// Serializes a ColumnArray to a repeated field.
    class ProtobufSerializerArray : public ProtobufSerializer
    {
    public:
        explicit ProtobufSerializerArray(std::unique_ptr<ProtobufSerializer> element_serializer_)
            : element_serializer(std::move(element_serializer_))
        {
        }

        void setColumns(const ColumnPtr * columns, size_t num_columns) override
        {
            if (num_columns != 1)
                wrongNumberOfColumns(num_columns, "1");
            column = columns[0];
            const auto & column_array = assert_cast<const ColumnArray &>(*column);
            ColumnPtr data_column = column_array.getDataPtr();
            element_serializer->setColumns(&data_column, 1);
        }

        void setColumns(const MutableColumnPtr * columns, size_t num_columns) override
        {
            if (num_columns != 1)
                wrongNumberOfColumns(num_columns, "1");
            ColumnPtr column0 = columns[0]->getPtr();
            setColumns(&column0, 1);
        }

        void writeRow(size_t row_num) override
        {
            const auto & column_array = assert_cast<const ColumnArray &>(*column);
            const auto & offsets = column_array.getOffsets();
            for (size_t i : collections::range(offsets[static_cast<ssize_t>(row_num) - 1], offsets[row_num]))
                element_serializer->writeRow(i);
        }

        void readRow(size_t row_num) override
        {
            auto & column_array = assert_cast<ColumnArray &>(borrowColumnRef(column));
            auto & offsets = column_array.getOffsets();
            size_t old_size = offsets.size();
            if (row_num + 1 < old_size)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot replace an element in the middle of ColumnArray");
            auto data_column = column_array.getDataPtr();
            size_t old_data_size = data_column->size();

            try
            {
                element_serializer->readRow(old_data_size);
                size_t data_size = data_column->size();
                if (data_size != old_data_size + 1)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Size of ColumnArray is unexpected");

                if (row_num < old_size)
                    offsets.back() = data_size;
                else
                    offsets.push_back(data_size);
            }
            catch (...)
            {
                if (data_column->size() > old_data_size)
                    popBackBorrowed(borrowColumnRef(data_column), data_column->size() - old_data_size);
                if (offsets.size() > old_size)
                    column_array.getOffsetsColumn().popBack(offsets.size() - old_size);
                throw;
            }
        }

        void insertDefaults(size_t row_num) override
        {
            auto & column_array = assert_cast<ColumnArray &>(borrowColumnRef(column));
            if (row_num < column_array.size())
                return;
            column_array.insertDefault();
        }

        void resetState() override
        {
            element_serializer->resetState();
        }

        void describeTree(WriteBuffer & out, size_t indent) const override
        {
            writeIndent(out, indent) << "ProtobufSerializerArray ->\n";
            element_serializer->describeTree(out, indent + 1);
        }

    private:
        const std::unique_ptr<ProtobufSerializer> element_serializer;
        ColumnPtr column;
    };


    /// Serializes a ColumnTuple as a repeated field (just like we serialize arrays).
    class ProtobufSerializerTupleAsArray : public ProtobufSerializer
    {
    public:
        ProtobufSerializerTupleAsArray(
            std::string_view column_name_,
            const boost::intrusive_ptr<const DataTypeTuple> & tuple_data_type_,
            const FieldDescriptor & field_descriptor_,
            VectorWithMemoryTracking<std::unique_ptr<ProtobufSerializer>> element_serializers_)
            : column_name(column_name_)
            , tuple_data_type(tuple_data_type_)
            , tuple_size(tuple_data_type->getElements().size())
            , field_descriptor(field_descriptor_)
            , element_serializers(std::move(element_serializers_))
        {
            chassert(tuple_size == element_serializers.size());
        }

        void setColumns(const ColumnPtr * columns, size_t num_columns) override
        {
            if (num_columns != 1)
                wrongNumberOfColumns(num_columns, "1");
            column = columns[0];
            const auto & column_tuple = assert_cast<const ColumnTuple &>(*column);
            for (size_t i : collections::range(tuple_size))
            {
                auto element_column = column_tuple.getColumnPtr(i);
                element_serializers[i]->setColumns(&element_column, 1);
            }
            current_element_index = 0;
        }

        void setColumns(const MutableColumnPtr * columns, size_t num_columns) override
        {
            if (num_columns != 1)
                wrongNumberOfColumns(num_columns, "1");
            ColumnPtr column0 = columns[0]->getPtr();
            setColumns(&column0, 1);
        }

        void writeRow(size_t row_num) override
        {
            for (size_t i : collections::range(tuple_size))
                element_serializers[i]->writeRow(row_num);
        }

        void readRow(size_t row_num) override
        {
            auto & column_tuple = assert_cast<ColumnTuple &>(borrowColumnRef(column));

            size_t old_size = column_tuple.size();
            if (row_num >= old_size)
                current_element_index = 0;

            if (current_element_index >= tuple_size)
            {
                throw Exception(
                    ErrorCodes::PROTOBUF_BAD_CAST,
                    "Column {}: More than {} elements was read from the field {} to fit in the data type {}",
                    quoteString(column_name),
                    tuple_size,
                    quoteString(field_descriptor.full_name()),
                    tuple_data_type->getName());
            }

            /// A singular field supplies the only tuple element. Converting its default first can fail
            /// even when the value on the wire fits the column (e.g. an empty string versus `"2"` for `UInt64`).
            if (field_descriptor.is_repeated() || tuple_size != 1)
                insertDefaults(row_num);

            try
            {
                element_serializers[current_element_index]->readRow(row_num);
            }
            catch (...)
            {
                popRowsAddedSince(old_size);
                throw;
            }
            ++current_element_index;
        }

        void insertDefaults(size_t row_num) override
        {
            auto & column_tuple = assert_cast<ColumnTuple &>(borrowColumnRef(column));
            size_t old_size = column_tuple.size();
            if (row_num >= old_size)
                current_element_index = 0;

            if (row_num > old_size)
                return;

            /// A tuple without elements has no element serializers to add its rows.
            if (tuple_size == 0)
            {
                if (row_num == old_size)
                    insertDefaultBorrowed(column_tuple);
                return;
            }

            try
            {
                for (size_t i : collections::range(tuple_size))
                    element_serializers[i]->insertDefaults(row_num);
            }
            catch (...)
            {
                popRowsAddedSince(old_size);
                throw;
            }
        }

        void resetState() override
        {
            for (const auto & element_serializer : element_serializers)
                element_serializer->resetState();
        }

        void describeTree(WriteBuffer & out, size_t indent) const override
        {
            writeIndent(out, indent) << "ProtobufSerializerTupleAsArray: column " << quoteString(column_name) << " ("
                                     << tuple_data_type->getName() << ") -> field " << quoteString(field_descriptor.full_name()) << " ("
                                     << field_descriptor.type_name() << ") ->\n";
            for (const auto & element_serializer : element_serializers)
                element_serializer->describeTree(out, indent + 1);
        }

    private:
        void popRowsAddedSince(size_t old_size)
        {
            auto & column_tuple = assert_cast<ColumnTuple &>(borrowColumnRef(column));
            for (size_t i : collections::range(tuple_size))
            {
                auto & element_column = borrowColumnRef(column_tuple.getColumnPtr(i));
                if (element_column.size() > old_size)
                    popBackBorrowed(element_column, element_column.size() - old_size);
            }
        }

        const String column_name;
        const boost::intrusive_ptr<const DataTypeTuple> tuple_data_type;
        const size_t tuple_size;
        const FieldDescriptor & field_descriptor;
        const VectorWithMemoryTracking<std::unique_ptr<ProtobufSerializer>> element_serializers;
        ColumnPtr column;
        size_t current_element_index = 0;
    };


    /// Serializes a message (root or nested) in the protobuf schema.
    class ProtobufSerializerMessage : public ProtobufSerializer
    {
    public:
        struct FieldDesc
        {
            VectorWithMemoryTracking<size_t> column_indices;
            const FieldDescriptor * field_descriptor;
            std::unique_ptr<ProtobufSerializer> field_serializer;
        };

        ProtobufSerializerMessage(
            VectorWithMemoryTracking<FieldDesc> && field_descs_,
            const FieldDescriptor * parent_field_descriptor_,
            bool with_length_delimiter_,
            bool google_wrappers_special_treatment_,
            std::unique_ptr<RowInputMissingColumnsFiller> missing_columns_filler_,
            const ProtobufReaderOrWriter & reader_or_writer_)
            : parent_field_descriptor(parent_field_descriptor_)
            , with_length_delimiter(with_length_delimiter_)
            , google_wrappers_special_treatment(google_wrappers_special_treatment_)
            , missing_columns_filler(std::move(missing_columns_filler_))
            , should_skip_if_empty(parent_field_descriptor
                ? shouldSkipZeroOrEmpty(*parent_field_descriptor, google_wrappers_special_treatment_) : false)
            , reader(reader_or_writer_.reader)
            , writer(reader_or_writer_.writer)
        {
            field_infos.reserve(field_descs_.size());
            for (auto & desc : field_descs_)
                field_infos.emplace_back(std::move(desc.column_indices), desc.field_descriptor, std::move(desc.field_serializer));

            ::sort(field_infos.begin(), field_infos.end(),
                      [](const FieldInfo & lhs, const FieldInfo & rhs) { return lhs.field_tag < rhs.field_tag; });

            for (size_t i : collections::range(field_infos.size()))
                field_index_by_field_tag.emplace(field_infos[i].field_tag, i);

            ProtobufSerializerMessage::setPendingErrorsFlag(&own_tree_has_pending_errors);
        }

        void setHasEnvelopeAsParent()
        {
            has_envelope_as_parent = true;
        }

        void setColumns(const ColumnPtr * columns_, size_t num_columns_) override
        {
            if (!num_columns_)
                wrongNumberOfColumns(num_columns_, ">0");

            Columns field_columns;
            for (const FieldInfo & info : field_infos)
            {
                if (info.field_serializer)
                {
                    field_columns.clear();
                    field_columns.reserve(info.column_indices.size());
                    for (size_t column_index : info.column_indices)
                    {
                        if (column_index >= num_columns_)
                            throw Exception(
                                ErrorCodes::LOGICAL_ERROR,
                                "Wrong column index {}, expected column indices <{}",
                                column_index,
                                num_columns_);
                        field_columns.emplace_back(columns_[column_index]);
                    }
                    info.field_serializer->setColumns(field_columns.data(), field_columns.size());
                }
            }

            if (reader || (google_wrappers_special_treatment && isGoogleWrapperField(parent_field_descriptor)))
            {
                mutable_columns.resize(num_columns_);
                for (size_t i : collections::range(num_columns_))
                    mutable_columns[i] = borrowColumnRef(columns_[i]).getPtr();

                VectorWithMemoryTracking<UInt8> column_is_missing;
                column_is_missing.resize(num_columns_, true);
                for (const FieldInfo & info : field_infos)
                    for (size_t i : info.column_indices)
                        column_is_missing[i] = false;

                has_missing_columns = (std::find(column_is_missing.begin(), column_is_missing.end(), true) != column_is_missing.end());
            }
        }

        void setColumns(const MutableColumnPtr * columns_, size_t num_columns_) override
        {
            /// This is the read-mode entry point. `MutableColumnPtr` is move-only and represents
            /// unique ownership, so the caller's mutability claim is equivalent to `use_count() == 1`
            /// at this exact moment (before we add any references of our own via `getPtr()`).
            ///
            /// Validating here gives us a debug ownership check for the entire read path without
            /// false-positives from `ProtobufSerializer`-internal sharing (the message-level
            /// `mutable_columns` cache and each leaf field serializer's stored `ColumnPtr`), which
            /// only accrue after this point.
#if defined(DEBUG_OR_SANITIZER_BUILD)
            for (size_t i : collections::range(num_columns_))
                chassert(columns_[i]->use_count() == 1);
#endif

            Columns cols;
            cols.reserve(num_columns_);
            for (size_t i : collections::range(num_columns_))
                cols.push_back(columns_[i]->getPtr());
            setColumns(cols.data(), cols.size());
        }

        void writeRow(size_t row_num) override
        {
            if (parent_field_descriptor || has_envelope_as_parent)
                writer->startNestedMessage();
            else
                writer->startMessage();

            for (const FieldInfo & info : field_infos)
            {
                if (info.should_pack_repeated)
                    writer->startRepeatedPack();
                info.field_serializer->writeRow(row_num);
                if (info.should_pack_repeated)
                    writer->endRepeatedPack(info.field_tag, true);
            }

            if (parent_field_descriptor)
            {
                bool is_group = (parent_field_descriptor->type() == FieldTypeId::TYPE_GROUP);
                writer->endNestedMessage(parent_field_descriptor->number(), is_group,
                    should_skip_if_empty || (google_wrappers_special_treatment && isNullGoogleWrapper(row_num)));
            }
            else if (has_envelope_as_parent)
            {
                writer->endNestedMessage(1, false, should_skip_if_empty);
            }
            else
                writer->endMessage(with_length_delimiter);
        }

        void readRow(size_t row_num) override
        {
            if (parent_field_descriptor || has_envelope_as_parent)
                reader->startNestedMessage();
            else
                reader->startMessage(with_length_delimiter);

            size_t old_size = mutable_columns.empty() ? 0 : mutable_columns[0]->size();
            try
            {
                if (!field_infos.empty())
                {
                    last_field_index = 0;
                    last_field_tag = field_infos[0].field_tag;
                    const bool row_exists = row_num < old_size;

                    int field_tag = 0;
                    while (reader->readFieldNumber(field_tag))
                    {
                        size_t field_index = findFieldIndexByFieldTag(field_tag);
                        if (field_index == static_cast<size_t>(-1))
                            continue;
                        auto & info = field_infos[field_index];
                        /// A singular field keeps its last occurrence, also over an earlier occurrence of the parent message.
                        if ((info.field_read || row_exists) && info.keeps_last_occurrence)
                        {
                            popFieldRows(info, row_num);
                            info.pending_error = nullptr;
                        }
                        keepConversionError(info, [&] { info.field_serializer->readRow(row_num); });
                        info.field_read = true;
                    }

                    for (auto & info : field_infos)
                    {
                        if (!info.field_descriptor)
                            continue;

                        if (info.field_read)
                            info.field_read = false;
                        else
                        {
                            if (google_wrappers_special_treatment && isNullableGoogleWrapper(*info.field_descriptor, info.column_indices))
                            {
                                const auto enum_default = emptyWrapperDefault(*info.field_descriptor);
                                if (auto * low_cardinality_ser = dynamic_cast<ProtobufSerializerLowCardinality *>(info.field_serializer.get()))
                                    low_cardinality_ser->insertNestedDefaults(row_num, enum_default);
                                else if (auto * nullable_ser = dynamic_cast<ProtobufSerializerNullable *>(info.field_serializer.get()))
                                    nullable_ser->insertNestedDefaults(row_num, enum_default);
                                else
                                    info.field_serializer->insertDefaults(row_num);
                            }
                            else if (info.keeps_last_occurrence)
                            {
                                keepConversionError(info, [&] { info.field_serializer->insertDefaults(row_num); });
                            }
                            else
                            {
                                info.field_serializer->insertDefaults(row_num);
                            }
                        }
                    }
                }

                if (parent_field_descriptor || has_envelope_as_parent)
                    reader->endNestedMessage();
                else
                    reader->endMessage(false);

                addDefaultsToMissingColumns(row_num);

                /// A later occurrence of a singular parent message can still replace the values.
                if (*tree_has_pending_errors && (!parent_field_descriptor || parent_field_descriptor->is_repeated()))
                {
                    throwPendingErrors();
                    own_tree_has_pending_errors = false;
                }
            }
            catch (...)
            {
                popRowsAddedSince(old_size);
                if (row_num < old_size)
                {
                    LockMemoryExceptionInThread lock(VariableContext::Global);
                    for (auto & column : mutable_columns)
                        if (column->size() < old_size)
                            insertDefaultBorrowed(*column);
                }
                resetState();
                throw;
            }
        }

        void insertDefaults(size_t row_num) override
        {
            size_t old_size = mutable_columns.empty() ? 0 : mutable_columns[0]->size();
            try
            {
                for (FieldInfo & info : field_infos)
                {
                    if (!info.field_serializer)
                        continue;
                    /// An absent wrapper: NULL over the empty-wrapper value, so a later empty wrapper only clears the flag.
                    auto * nullable_ser = info.field_descriptor && google_wrappers_special_treatment
                            && isNullableGoogleWrapper(*info.field_descriptor, info.column_indices)
                        ? dynamic_cast<ProtobufSerializerNullable *>(info.field_serializer.get())
                        : nullptr;
                    if (nullable_ser)
                        nullable_ser->insertNestedDefaults(row_num, emptyWrapperDefault(*info.field_descriptor), /* is_null = */ true);
                    else if (info.keeps_last_occurrence && parent_field_descriptor && !parent_field_descriptor->is_repeated())
                        keepConversionError(info, [&] { info.field_serializer->insertDefaults(row_num); });
                    else
                        info.field_serializer->insertDefaults(row_num);
                }

                addDefaultsToMissingColumns(row_num);
            }
            catch (...)
            {
                popRowsAddedSince(old_size);
                throw;
            }
        }

        void resetState() override
        {
            for (auto & info : field_infos)
            {
                info.field_read = false;
                info.pending_error = nullptr;
                if (info.field_serializer)
                    info.field_serializer->resetState();
            }

            own_tree_has_pending_errors = false;
            last_field_tag = 0;
            last_field_index = static_cast<size_t>(-1);
        }

        void throwPendingErrors() override
        {
            for (auto & info : field_infos)
            {
                if (info.pending_error)
                    std::rethrow_exception(info.pending_error);
                if (info.field_serializer)
                    info.field_serializer->throwPendingErrors();
            }
        }

        void setPendingErrorsFlag(bool * flag) override
        {
            tree_has_pending_errors = flag;
            for (auto & info : field_infos)
                if (info.field_serializer)
                    info.field_serializer->setPendingErrorsFlag(flag);
        }

        void describeTree(WriteBuffer & out, size_t indent) const override
        {
            size_t num_columns = 0;
            for (const auto & field_info : field_infos)
                num_columns += field_info.column_indices.size();

            writeIndent(out, indent) << "ProtobufSerializerMessage: " << num_columns << " columns ->";
            if (parent_field_descriptor)
                out << " field " << quoteString(parent_field_descriptor->full_name()) << " (" << parent_field_descriptor->type_name() << ")";

            for (const auto & field_info : field_infos)
            {
                out << "\n";
                writeIndent(out, indent + 1) << "Columns #";
                for (size_t j = 0; j != field_info.column_indices.size(); ++j)
                {
                    if (j)
                        out << ", ";
                    out << field_info.column_indices[j];
                }
                out << " ->\n";
                if (field_info.field_serializer)
                {
                    out << " ->\n";
                    field_info.field_serializer->describeTree(out, indent + 2);
                }
                else
                {
                    out << " -> No serializer";
                }
            }
        }

    private:
        NO_SANITIZE_UNSIGNED_OVERFLOW
        size_t findFieldIndexByFieldTag(int field_tag)
        {
            while (true)
            {
                if (field_tag == last_field_tag)
                    return last_field_index;
                if (field_tag < last_field_tag)
                    break;
                ++last_field_index;
                if (last_field_index >= field_infos.size())
                    break;
                last_field_tag = field_infos[last_field_index].field_tag;
            }
            last_field_tag = field_tag;
            auto it = field_index_by_field_tag.find(field_tag);
            if (it == field_index_by_field_tag.end())
                last_field_index = static_cast<size_t>(-1);
            else
                last_field_index = it->second;
            return last_field_index;
        }

        void addDefaultsToMissingColumns(size_t row_num)
        {
            if (has_missing_columns)
                missing_columns_filler->addDefaults(mutable_columns, row_num);
        }

        void popRowsAddedSince(size_t old_size)
        {
            for (auto & column : mutable_columns)
            {
                if (column->size() > old_size)
                    popBackBorrowed(*column, column->size() - old_size);
            }
        }

        bool isNullGoogleWrapper(size_t row_num)
        {
            if (!isGoogleWrapperField(parent_field_descriptor))
                return false;
            const auto * value_field_descriptor = parent_field_descriptor->message_type()->field(0);
            for (const FieldInfo & info : field_infos)
            {
                if (info.field_descriptor == value_field_descriptor)
                    return info.column_indices.size() == 1 && mutable_columns[info.column_indices[0]]->isNullAt(row_num);
            }
            return false;
        }

        bool isNullableGoogleWrapper(const FieldDescriptor & field_descriptor, const VectorWithMemoryTracking<size_t> & column_indices)
        {
            return isGoogleWrapperField(parent_field_descriptor) && &field_descriptor == parent_field_descriptor->message_type()->field(0)
                && column_indices.size() == 1 && isColumnNullableOrLowCardinalityNullable(*mutable_columns[column_indices[0]]);
        }

        static EnumWrapperDefault emptyWrapperDefault(const FieldDescriptor & field_descriptor)
        {
            const bool is_string_wrapper = field_descriptor.type() == FieldTypeId::TYPE_STRING || field_descriptor.type() == FieldTypeId::TYPE_BYTES;
            return is_string_wrapper ? EnumWrapperDefault::EmptyName : EnumWrapperDefault::Zero;
        }

        struct FieldInfo
        {
            FieldInfo(
                VectorWithMemoryTracking<size_t> && column_indices_,
                const FieldDescriptor * field_descriptor_,
                std::unique_ptr<ProtobufSerializer> field_serializer_)
                : column_indices(std::move(column_indices_))
                , field_descriptor(field_descriptor_)
                , field_tag(field_descriptor_ ? field_descriptor_->number() : -1)
                , should_pack_repeated(field_descriptor_ ? shouldPackRepeated(*field_descriptor_) : false)
                , field_serializer(std::move(field_serializer_))
                , keeps_last_occurrence(field_descriptor && !field_descriptor->is_repeated() && !field_descriptor->message_type()
                    && !dynamic_cast<const ProtobufSerializerOneOf *>(field_serializer.get()))
            {
            }
            VectorWithMemoryTracking<size_t> column_indices;
            const FieldDescriptor * field_descriptor;
            int field_tag;
            bool should_pack_repeated;
            std::unique_ptr<ProtobufSerializer> field_serializer;
            bool keeps_last_occurrence;
            std::exception_ptr pending_error;
            bool field_read = false;
        };

        void popFieldRows(const FieldInfo & info, size_t row_num)
        {
            for (size_t column_index : info.column_indices)
            {
                auto & column = *mutable_columns[column_index];
                if (column.size() > row_num)
                    popBackBorrowed(column, column.size() - row_num);
            }
        }

        /// For a field that keeps its last occurrence, a value that does not fit fails the row only if no later
        /// occurrence of the field replaces it. Until then the row holds the column's default, which is never seen.
        template <typename Func>
        void keepConversionError(FieldInfo & info, Func && func)
        {
            try
            {
                func();
            }
            catch (...)
            {
                if (!info.keeps_last_occurrence || getCurrentExceptionCode() != ErrorCodes::PROTOBUF_BAD_CAST)
                    throw;
                info.pending_error = std::current_exception();
                *tree_has_pending_errors = true;
                for (size_t column_index : info.column_indices)
                    insertDefaultBorrowed(*mutable_columns[column_index]);
            }
        }

        const FieldDescriptor * const parent_field_descriptor;
        bool has_envelope_as_parent = false;
        const bool with_length_delimiter;
        const bool google_wrappers_special_treatment;
        const std::unique_ptr<RowInputMissingColumnsFiller> missing_columns_filler;
        const bool should_skip_if_empty;
        ProtobufReader * const reader;
        ProtobufWriter * const writer;
        VectorWithMemoryTracking<FieldInfo> field_infos;
        UnorderedMapWithMemoryTracking<int, size_t> field_index_by_field_tag;
        MutableColumns mutable_columns;
        bool has_missing_columns = false;
        /// Set when a message of this tree keeps an error, so that a row scans the tree for it only then.
        /// The outermost message passes its own flag down to every message below it.
        bool * tree_has_pending_errors = &own_tree_has_pending_errors;
        bool own_tree_has_pending_errors = false;
        int last_field_tag = 0;
        size_t last_field_index = static_cast<size_t>(-1);
    };

    /// Serializes a top-level envelope message in the protobuf schema.
    /// "Envelope" means that the contained subtree of serializers is enclosed in a message just once,
    /// i.e. only when the first and the last row read/write trigger a read/write of the msg header.
    class ProtobufSerializerEnvelope : public ProtobufSerializer
    {
    public:
        ProtobufSerializerEnvelope(
            std::unique_ptr<ProtobufSerializer>&& serializer_,
            const ProtobufReaderOrWriter & reader_or_writer_)
            : serializer_message(std::move(serializer_))
            , serializer(assert_cast<ProtobufSerializerMessage*>(serializer_message.get()))
            , reader(reader_or_writer_.reader)
            , writer(reader_or_writer_.writer)
        {
            // The inner serializer has a backreference of type protobuf::FieldDescriptor * to it's parent
            // serializer. If it is unset, it considers itself the top-level message, otherwise a nested
            // message and accordingly it makes start/endMessage() vs. startEndNestedMessage() calls into
            // Protobuf(Writer|Reader). There is no field descriptor because Envelopes merely forward calls
            // but don't contain data to be serialized. We must still force the inner serializer to act
            // as nested message.
            serializer->setHasEnvelopeAsParent();
        }

        void setColumns(const ColumnPtr * columns_, size_t num_columns_) override
        {
            serializer->setColumns(columns_, num_columns_);
        }

        void setColumns(const MutableColumnPtr * columns_, size_t num_columns_) override
        {
            serializer->setColumns(columns_, num_columns_);
        }

        void writeRow(size_t row_num) override
        {
            if (first_call_of_write_row)
            {
                writer->startMessage();
                first_call_of_write_row = false;
            }

            serializer->writeRow(row_num);
        }

        void finalizeWrite() override
        {
            /// Only write the envelope message if we actually wrote any rows.
            /// Otherwise we would write a zero-length message (a single 0x00 byte),
            /// which when read back would be interpreted as a message with default values.
            if (!first_call_of_write_row)
                writer->endMessage(/*with_length_delimiter = */ true);
        }

        void resetState() override
        {
            first_call_of_write_row = true;
            first_call_of_read_row = true;
            serializer->resetState();
        }

        void startReading() override
        {
            if (first_call_of_read_row)
            {
                reader->startMessage(/*with_length_delimiter = */ true);
                first_call_of_read_row = false;
            }
        }

        void readRow(size_t row_num) override
        {
            startReading();

            int field_tag = 0;
            if (!reader->readFieldNumber(field_tag))
                throw Exception(ErrorCodes::PROTOBUF_BAD_CAST, "Unexpected end of ProtobufList message");

            serializer->readRow(row_num);
        }

        void insertDefaults(size_t row_num) override
        {
            serializer->insertDefaults(row_num);
        }

        void describeTree(WriteBuffer & out, size_t indent) const override
        {
            writeIndent(out, indent) << "ProtobufSerializerEnvelope ->\n";
            serializer->describeTree(out, indent + 1);
        }

        std::unique_ptr<ProtobufSerializer> serializer_message; // just for ownerhip
        ProtobufSerializerMessage * serializer;
        ProtobufReader * const reader;
        ProtobufWriter * const writer;
        bool first_call_of_write_row = true;
        bool first_call_of_read_row = true;
    };

    /// Serializes a tuple with explicit names as a nested message.
    class ProtobufSerializerTupleAsNestedMessage : public ProtobufSerializer
    {
    public:
        explicit ProtobufSerializerTupleAsNestedMessage(std::unique_ptr<ProtobufSerializer> message_serializer_)
            : message_serializer(std::move(message_serializer_))
        {
        }

        void setColumns(const ColumnPtr * columns, size_t num_columns) override
        {
            if (num_columns != 1)
                wrongNumberOfColumns(num_columns, "1");
            const auto & column_tuple = assert_cast<const ColumnTuple &>(*columns[0]);
            size_t tuple_size = column_tuple.tupleSize();
            chassert(tuple_size);
            Columns element_columns;
            element_columns.reserve(tuple_size);
            for (size_t i : collections::range(tuple_size))
                element_columns.emplace_back(column_tuple.getColumnPtr(i));
            message_serializer->setColumns(element_columns.data(), element_columns.size());
        }

        void setColumns(const MutableColumnPtr * columns, size_t num_columns) override
        {
            if (num_columns != 1)
                wrongNumberOfColumns(num_columns, "1");
            ColumnPtr column0 = columns[0]->getPtr();
            setColumns(&column0, 1);
        }

        void writeRow(size_t row_num) override { message_serializer->writeRow(row_num); }
        void readRow(size_t row_num) override { message_serializer->readRow(row_num); }
        void insertDefaults(size_t row_num) override { message_serializer->insertDefaults(row_num); }
        void resetState() override { message_serializer->resetState(); }
        void throwPendingErrors() override { message_serializer->throwPendingErrors(); }
        void setPendingErrorsFlag(bool * flag) override { message_serializer->setPendingErrorsFlag(flag); }

        void describeTree(WriteBuffer & out, size_t indent) const override
        {
            writeIndent(out, indent) << "ProtobufSerializerTupleAsNestedMessage ->\n";
            message_serializer->describeTree(out, indent + 1);
        }

    private:
        const std::unique_ptr<ProtobufSerializer> message_serializer;
    };


    /// Serializes a flattened Nested data type (an array of tuples with explicit names)
    /// as a repeated nested message.
    class ProtobufSerializerFlattenedNestedAsArrayOfNestedMessages : public ProtobufSerializer
    {
    public:
        explicit ProtobufSerializerFlattenedNestedAsArrayOfNestedMessages(
            const VectorWithMemoryTracking<std::string_view> & column_names_,
            const FieldDescriptor * parent_field_descriptor_,
            std::unique_ptr<ProtobufSerializer> message_serializer_,
            const std::function<String(size_t)> & get_root_desc_function_)
            : parent_field_descriptor(parent_field_descriptor_)
            , message_serializer(std::move(message_serializer_))
            , get_root_desc_function(get_root_desc_function_)
        {
            column_names.reserve(column_names_.size());
            for (const auto & column_name : column_names_)
                column_names.emplace_back(column_name);
        }

        void setColumns(const ColumnPtr * columns, size_t num_columns) override
        {
            if (!num_columns)
                wrongNumberOfColumns(num_columns, ">0");
            data_columns.clear();
            data_columns.reserve(num_columns);
            offset_columns.clear();
            offset_columns.reserve(num_columns);

            for (size_t i : collections::range(num_columns))
            {
                const auto & column_array = assert_cast<const ColumnArray &>(*columns[i]);
                data_columns.emplace_back(column_array.getDataPtr());

                auto offset_column = column_array.getOffsetsPtr();
                if (std::binary_search(offset_columns.begin(), offset_columns.end(), offset_column))
                    continue;

                /// Keep `offset_columns` sorted.
                offset_columns.insert(std::upper_bound(offset_columns.begin(), offset_columns.end(), offset_column), offset_column);

                /// All the columns listed in `offset_columns` should have equal offsets.
                if (i >= 1)
                {
                    const auto & column_array0 = assert_cast<const ColumnArray &>(*columns[0]);
                    if (!column_array0.hasEqualOffsets(column_array))
                    {
                        throw Exception(ErrorCodes::PROTOBUF_BAD_CAST,
                                        "Column #{} {} and column #{} {} are supposed "
                                        "to have equal offsets according to the following serialization tree:\n{}",
                                        0, quoteString(column_names[0]),
                                        i, quoteString(column_names[i]), get_root_desc_function(0));
                    }
                }
            }

            message_serializer->setColumns(data_columns.data(), data_columns.size());
        }

        void setColumns(const MutableColumnPtr * columns, size_t num_columns) override
        {
            Columns cols;
            cols.reserve(num_columns);
            for (size_t i : collections::range(num_columns))
                cols.push_back(columns[i]->getPtr());
            setColumns(cols.data(), cols.size());
        }

        void writeRow(size_t row_num) override
        {
            const auto & offset_column0 = assert_cast<const ColumnArray::ColumnOffsets &>(*offset_columns[0]);
            size_t start_offset = row_num ? offset_column0.getElement(row_num - 1) : 0;
            size_t end_offset = offset_column0.getElement(row_num);
            for (size_t i : collections::range(start_offset, end_offset))
                message_serializer->writeRow(i);
        }

        void readRow(size_t row_num) override
        {
            size_t old_size = offset_columns[0]->size();
            if (row_num + 1 < old_size)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot replace an element in the middle of ColumnArray");

            size_t old_data_size = data_columns[0]->size();

            try
            {
                message_serializer->readRow(old_data_size);
                size_t data_size = data_columns[0]->size();
                if (data_size != old_data_size + 1)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected number of elements of ColumnArray has been read");

                if (row_num < old_size)
                {
                    for (auto & offset_column : offset_columns)
                        assert_cast<ColumnArray::ColumnOffsets &>(const_cast<IColumn &>(*offset_column)).getData().back() = data_size;
                }
                else
                {
                    for (auto & offset_column : offset_columns)
                        assert_cast<ColumnArray::ColumnOffsets &>(const_cast<IColumn &>(*offset_column)).getData().push_back(data_size);
                }
            }
            catch (...)
            {
                for (auto & data_column : data_columns)
                {
                    if (data_column->size() > old_data_size)
                        popBackBorrowed(borrowColumnRef(data_column), data_column->size() - old_data_size);
                }
                for (auto & offset_column : offset_columns)
                {
                    if (offset_column->size() > old_size)
                        const_cast<IColumn &>(*offset_column).popBack(offset_column->size() - old_size);
                }
                throw;
            }
        }

        void insertDefaults(size_t row_num) override
        {
            size_t old_size = offset_columns[0]->size();
            if (row_num < old_size)
                return;

            try
            {
                size_t data_size = data_columns[0]->size();
                for (auto & offset_column : offset_columns)
                    assert_cast<ColumnArray::ColumnOffsets &>(const_cast<IColumn &>(*offset_column)).getData().push_back(data_size);
            }
            catch (...)
            {
                for (auto & offset_column : offset_columns)
                {
                    if (offset_column->size() > old_size)
                        const_cast<IColumn &>(*offset_column).popBack(offset_column->size() - old_size);
                }
                throw;
            }
        }

        void resetState() override
        {
            message_serializer->resetState();
        }

        void describeTree(WriteBuffer & out, size_t indent) const override
        {
            writeIndent(out, indent) << "ProtobufSerializerFlattenedNestedAsArrayOfNestedMessages: columns ";
            for (size_t i = 0; i != column_names.size(); ++i)
            {
                if (i)
                    out << ", ";
                out << "#" << i << " " << quoteString(column_names[i]);
            }
            out << " ->";
            if (parent_field_descriptor)
                out << " field " << quoteString(parent_field_descriptor->full_name()) << " (" << parent_field_descriptor->type_name() << ") ->\n";
            message_serializer->describeTree(out, indent + 1);
        }

    private:
        Strings column_names;
        const FieldDescriptor * parent_field_descriptor;
        const std::unique_ptr<ProtobufSerializer> message_serializer;
        const std::function<String(size_t)> get_root_desc_function;
        Columns data_columns;
        Columns offset_columns;
    };


    /// Produces a tree of ProtobufSerializers which serializes a row as a protobuf message.
    class ProtobufSerializerBuilder
    {
    public:
        explicit ProtobufSerializerBuilder(const ProtobufReaderOrWriter & reader_or_writer_) : reader_or_writer(reader_or_writer_) {}

        std::unique_ptr<ProtobufSerializer> buildMessageSerializer(
            const Strings & column_names,
            const DataTypes & data_types,
            VectorWithMemoryTracking<size_t> & missing_column_indices,
            const MessageDescriptor & message_descriptor,
            bool with_length_delimiter,
            bool with_envelope,
            bool google_wrappers_special_treatment,
            bool oneof_presence)
        {
            root_serializer_ptr = std::make_shared<ProtobufSerializer *>();
            get_root_desc_function = [my_root_serializer_ptr = root_serializer_ptr](size_t indent) -> String
            {
                WriteBufferFromOwnString buf;
                (*my_root_serializer_ptr)->describeTree(buf, indent);
                return buf.str();
            };

            VectorWithMemoryTracking<size_t> used_column_indices;
            auto message_serializer = buildMessageSerializerImpl(
                /* num_columns = */ column_names.size(),
                column_names.data(),
                data_types.data(),
                message_descriptor,
                with_length_delimiter,
                google_wrappers_special_treatment,
                oneof_presence,
                /* parent_field_descriptor = */ nullptr,
                used_column_indices,
                /* columns_are_reordered_outside = */ false,
                /* check_nested_while_filling_missing_columns = */ true);

            if (!message_serializer)
            {
                throw Exception(ErrorCodes::NO_COLUMNS_SERIALIZED_TO_PROTOBUF_FIELDS,
                     "Not found matches between the names of the columns ({}) and the fields ({}) of the message {} in the protobuf schema",
                     boost::algorithm::join(column_names, ", "), boost::algorithm::join(getFieldNames(message_descriptor), ", "),
                     quoteString(message_descriptor.full_name()));
            }

            missing_column_indices.clear();
            chassert(column_names.size() >= used_column_indices.size());
            missing_column_indices.reserve(column_names.size() - used_column_indices.size());
            auto used_column_indices_sorted = std::move(used_column_indices);
            ::sort(used_column_indices_sorted.begin(), used_column_indices_sorted.end());
            std::ranges::set_difference(collections::range(column_names.size()), used_column_indices_sorted,
                                         std::back_inserter(missing_column_indices));

            if (!with_envelope)
            {
                *root_serializer_ptr = message_serializer.get();
#if 0
                LOG_INFO(getLogger("ProtobufSerializer"), "Serialization tree:\n{}", get_root_desc_function(0));
#endif
                return message_serializer;
            }

            auto envelope_serializer = std::make_unique<ProtobufSerializerEnvelope>(std::move(message_serializer), reader_or_writer);
            *root_serializer_ptr = envelope_serializer.get();
#    if 0
                LOG_INFO(getLogger("ProtobufSerializer"), "Serialization tree:\n{}", get_root_desc_function(0));
#    endif
            return envelope_serializer;
        }

    private:
        /// Collects all field names from the message (used only to format error messages).
        static Strings getFieldNames(const MessageDescriptor & message_descriptor)
        {
            Strings field_names;
            field_names.reserve(message_descriptor.field_count());
            for (int i : collections::range(message_descriptor.field_count()))
                field_names.emplace_back(message_descriptor.field(i)->name());
            return field_names;
        }

        static bool columnNameEqualsToFieldName(std::string_view column_name, const FieldDescriptor & field_descriptor)
        {
            std::string_view suffix;
            return columnNameStartsWithFieldName(column_name, field_descriptor, suffix) && suffix.empty();
        }

        /// Checks if a passed column's name starts with a specified field's name.
        /// The function also assigns `suffix` to the rest part of the column's name
        /// which doesn't match to the field's name.
        /// The function requires that rest part of the column's name to be started with a dot '.' or underscore '_',
        /// but doesn't include those '.' or '_' characters into `suffix`.
        static bool columnNameStartsWithFieldName(std::string_view column_name, const FieldDescriptor & field_descriptor, std::string_view & suffix)
        {
            size_t matching_length = 0;
            const MessageDescriptor & containing_type = *field_descriptor.containing_type();
            if (containing_type.options().map_entry())
            {
                /// Special case. Elements of the data type Map are named as "keys" and "values",
                /// but they're internally named as "key" and "value" in protobuf schema.
                if (field_descriptor.number() == 1)
                {
                    if (ColumnNameWithProtobufFieldNameComparator::startsWith(column_name, "keys"))
                        matching_length = strlen("keys");
                    else if (ColumnNameWithProtobufFieldNameComparator::startsWith(column_name, "key"))
                        matching_length = strlen("key");
                }
                else if (field_descriptor.number() == 2)
                {
                    if (ColumnNameWithProtobufFieldNameComparator::startsWith(column_name, "values"))
                        matching_length = strlen("values");
                    else if (ColumnNameWithProtobufFieldNameComparator::startsWith(column_name, "value"))
                        matching_length = strlen("value");
                }
            }
            if (!matching_length && ColumnNameWithProtobufFieldNameComparator::startsWith(column_name, field_descriptor.name()))
            {
                matching_length = field_descriptor.name().length();
            }
            if (!matching_length)
                return false;
            if (column_name.length() == matching_length)
                return true;
            if ((column_name.length() < matching_length + 2) || !field_descriptor.message_type())
                return false;
            char first_char_after_matching = column_name[matching_length];
            if (!ColumnNameWithProtobufFieldNameComparator::equals(first_char_after_matching, '.'))
                return false;
            suffix = column_name.substr(matching_length + 1);
            return true;
        }


        /// Checks if the column's name starts with the field's name in the same case, with '.' taken for '_'.
        static bool startsWithSameCase(std::string_view column_name, std::string_view field_name)
        {
            return column_name.size() >= field_name.size()
                && std::equal(field_name.begin(), field_name.end(), column_name.begin(),
                    [](char f, char c) { return f == c || ((f == '.' || f == '_') && (c == '.' || c == '_')); });
        }

        /// Checks if the column's name starts with the name of `field_descriptor` only case-insensitively,
        /// while another field of the message with the same name in another case starts it in the same case.
        static bool otherFieldMatchesWithSameCase(
            std::string_view column_name, const FieldDescriptor & field_descriptor, const MessageDescriptor & message_descriptor)
        {
            if (startsWithSameCase(column_name, std::string_view{field_descriptor.name()}))
                return false;

            for (int i : collections::range(message_descriptor.field_count()))
            {
                const auto & other_field_descriptor = *message_descriptor.field(i);
                std::string_view suffix;
                if (&other_field_descriptor != &field_descriptor && other_field_descriptor.name().length() == field_descriptor.name().length()
                    && startsWithSameCase(column_name, std::string_view{other_field_descriptor.name()})
                    && columnNameStartsWithFieldName(column_name, other_field_descriptor, suffix))
                    return true;
            }
            return false;
        }

        /// Finds fields in the protobuf message which can be considered as matching
        /// for a specified column's name. The found fields can be nested messages,
        /// for that case suffixes are also returned.
        /// This is only the first filter, buildMessageSerializerImpl() does other checks after calling this function.
        static bool findFieldsByColumnName(
            std::string_view column_name,
            const MessageDescriptor & message_descriptor,
            VectorWithMemoryTracking<std::pair<const FieldDescriptor *, std::string_view /* suffix */>> & out_field_descriptors_with_suffixes,
            bool google_wrappers_special_treatment)
        {
            out_field_descriptors_with_suffixes.clear();

            /// Find a field which has the same name as column's name (case-insensitively, a field with the same case wins);
            /// i.e. we're checking field_name == column_name.
            for (int i : collections::range(message_descriptor.field_count()))
            {
                const auto & field_descriptor = *message_descriptor.field(i);
                if (columnNameEqualsToFieldName(column_name, field_descriptor))
                {
                    bool same_case = column_name.size() == field_descriptor.name().size()
                        && startsWithSameCase(column_name, std::string_view{field_descriptor.name()});
                    if (!same_case && !out_field_descriptors_with_suffixes.empty())
                        continue;
                    std::string_view suffix =
                        google_wrappers_special_treatment && isGoogleWrapperField(field_descriptor)
                        ? googleWrapperColumnName(field_descriptor)
                        : "";
                    out_field_descriptors_with_suffixes.clear();
                    out_field_descriptors_with_suffixes.emplace_back(&field_descriptor, suffix);
                    if (same_case)
                        break;
                }
            }

            if (!out_field_descriptors_with_suffixes.empty())
                return true; /// We have an exact match, no need to compare prefixes.

            /// Find all fields which name is used as prefix in column's name; i.e. we're checking
            /// column_name == field_name + '.' + nested_message_field_name
            for (int i : collections::range(message_descriptor.field_count()))
            {
                const auto & field_descriptor = *message_descriptor.field(i);
                std::string_view suffix;
                if (columnNameStartsWithFieldName(column_name, field_descriptor, suffix)
                    && !otherFieldMatchesWithSameCase(column_name, field_descriptor, message_descriptor))
                {
                    out_field_descriptors_with_suffixes.emplace_back(&field_descriptor, suffix);
                }
            }

            /// Shorter suffixes first.
            ::sort(out_field_descriptors_with_suffixes.begin(), out_field_descriptors_with_suffixes.end(),
                      [](const std::pair<const FieldDescriptor *, std::string_view /* suffix */> & f1,
                         const std::pair<const FieldDescriptor *, std::string_view /* suffix */> & f2)
            {
                return f1.second.length() < f2.second.length();
            });

            return !out_field_descriptors_with_suffixes.empty();
        }

        /// Removes TypeIndex::Array from the specified vector of data types,
        /// and also removes corresponding elements from two other vectors.
        template <typename T1, typename T2>
        static void removeNonArrayElements(DataTypes & data_types, VectorWithMemoryTracking<T1> & elements1, VectorWithMemoryTracking<T2> & elements2)
        {
            size_t initial_size = data_types.size();
            chassert(initial_size == elements1.size() && initial_size == elements2.size());
            data_types.reserve(initial_size * 2);
            elements1.reserve(initial_size * 2);
            elements2.reserve(initial_size * 2);
            for (size_t i : collections::range(initial_size))
            {
                if (data_types[i]->getTypeId() == TypeIndex::Array)
                {
                    data_types.push_back(std::move(data_types[i]));
                    elements1.push_back(std::move(elements1[i]));
                    elements2.push_back(std::move(elements2[i]));
                }
            }
            data_types.erase(data_types.begin(), data_types.begin() + initial_size);
            elements1.erase(elements1.begin(), elements1.begin() + initial_size);
            elements2.erase(elements2.begin(), elements2.begin() + initial_size);
        }

        /// Treats specified column indices as indices in another vector of column indices.
        /// Useful for handling of nested messages.
        static void transformColumnIndices(VectorWithMemoryTracking<size_t> & column_indices, const VectorWithMemoryTracking<size_t> & outer_indices)
        {
            for (size_t & idx : column_indices)
                idx = outer_indices[idx];
        }

        /// Builds a serializer for a protobuf message (root or nested).
        ///
        /// Some of the passed columns might be skipped, the function sets `used_column_indices` to
        /// the list of those columns which match any fields in the protobuf message.
        ///
        /// Normally `columns_are_reordered_outside` should be false - if it's false it means that
        /// the used column indices will be passed to ProtobufSerializerMessage, which will write/read
        /// only those columns and set the rest of columns by default.
        /// Set `columns_are_reordered_outside` to true if you're going to reorder columns
        /// according to `used_column_indices` returned and pass to
        /// ProtobufSerializerMessage::setColumns() only the columns which are actually used.
        std::unique_ptr<ProtobufSerializer> buildMessageSerializerImpl(
            size_t num_columns,
            const String * column_names,
            const DataTypePtr * data_types,
            const MessageDescriptor & message_descriptor,
            bool with_length_delimiter,
            bool google_wrappers_special_treatment,
            bool oneof_presence,
            const FieldDescriptor * parent_field_descriptor,
            VectorWithMemoryTracking<size_t> & used_column_indices,
            bool columns_are_reordered_outside,
            bool check_nested_while_filling_missing_columns)
        {
            VectorWithMemoryTracking<std::string_view> column_names_sv;
            column_names_sv.reserve(num_columns);
            for (size_t i = 0; i != num_columns; ++i)
                column_names_sv.emplace_back(column_names[i]);

            return buildMessageSerializerImpl(
                num_columns,
                column_names_sv.data(),
                data_types,
                message_descriptor,
                with_length_delimiter,
                google_wrappers_special_treatment,
                oneof_presence,
                parent_field_descriptor,
                used_column_indices,
                columns_are_reordered_outside,
                check_nested_while_filling_missing_columns);
        }

        std::unique_ptr<ProtobufSerializer> buildMessageSerializerImpl(
            size_t num_columns,
            const std::string_view * column_names,
            const DataTypePtr * data_types,
            const MessageDescriptor & message_descriptor,
            bool with_length_delimiter,
            bool google_wrappers_special_treatment,
            bool oneof_presence,
            const FieldDescriptor * parent_field_descriptor,
            VectorWithMemoryTracking<size_t> & used_column_indices,
            bool columns_are_reordered_outside,
            bool check_nested_while_filling_missing_columns)
        {
            checkStackSize();

            if (message_nesting_depth >= MAX_PROTOBUF_MESSAGE_NESTING_DEPTH)
                throw Exception(
                    ErrorCodes::TOO_DEEP_RECURSION,
                    "Protobuf messages are nested too deeply (more than {} levels) at the message {}",
                    MAX_PROTOBUF_MESSAGE_NESTING_DEPTH,
                    quoteString(message_descriptor.full_name()));

            ++message_nesting_depth;
            SCOPE_EXIT({ --message_nesting_depth; });

            VectorWithMemoryTracking<ProtobufSerializerMessage::FieldDesc> field_descs;
            boost::container::flat_map<const FieldDescriptor *, std::string_view> field_descriptors_in_use;

            used_column_indices.clear();
            used_column_indices.reserve(num_columns);
            boost::container::flat_set<size_t> used_column_indices_sorted;
            used_column_indices_sorted.reserve(num_columns);
            size_t sequential_column_index = 0;

            auto add_field_serializer = [&](std::string_view column_name_,
                                            VectorWithMemoryTracking<size_t> && column_indices_,
                                            const FieldDescriptor & field_descriptor_,
                                            std::unique_ptr<ProtobufSerializer> field_serializer_)
            {
                chassert(&field_descriptor_);
                auto it = field_descriptors_in_use.find(&field_descriptor_);
                if (it != field_descriptors_in_use.end())
                {
                    throw Exception(
                        ErrorCodes::MULTIPLE_COLUMNS_SERIALIZED_TO_SAME_PROTOBUF_FIELD,
                        "Multiple columns ({}, {}) cannot be serialized to a single protobuf field {}",
                        backQuote(std::string_view{it->second}),
                        backQuote(std::string_view{column_name_}),
                        quoteString(field_descriptor_.full_name()));
                }

                if (oneof_presence)
                {
                    for (const auto & an_index : column_indices_)
                    {
                        if (used_column_indices_sorted.insert(an_index).second)
                        {
                            used_column_indices.push_back(an_index);
                        }
                    }
                }
                else
                {
                    used_column_indices.insert(used_column_indices.end(), column_indices_.begin(), column_indices_.end());
                    used_column_indices_sorted.insert(column_indices_.begin(), column_indices_.end());
                }

                auto column_indices_to_pass_to_message_serializer = std::move(column_indices_);
                if (columns_are_reordered_outside && !oneof_presence)
                {
                    for (auto & index : column_indices_to_pass_to_message_serializer)
                    {
                        index = sequential_column_index;
                        ++sequential_column_index;
                    }
                }

                field_descs.push_back(
                    {std::move(column_indices_to_pass_to_message_serializer), &field_descriptor_, std::move(field_serializer_)});
                field_descriptors_in_use.emplace(&field_descriptor_, column_name_);
            };

            /// transform passed indexes to used indexes
            auto oneof_adjust_column_nums = [&]()
            {
                for (auto & a_field_desc : field_descs)
                {
                    for (auto & index : a_field_desc.column_indices)
                    {
                        auto itused = used_column_indices_sorted.find(index);

                        chassert(itused != used_column_indices_sorted.end());
                        index = std::distance(used_column_indices_sorted.begin(), itused);
                    }
                }
            };


            auto throw_incompatible_oneof = [](std::string_view oneof_name)
            {
                throw Exception(
                    ErrorCodes::DATA_TYPE_INCOMPATIBLE_WITH_PROTOBUF_FIELD,
                    "Column `{}` is not suitable as OneOf presence indicator. Ensure that the Enum contains the value 0 "
                    "(which indicates an omitted element) and the tag number of every oneof case that has a matching column. "
                    "An integer column must be able to hold the tag number of every oneof case that has a matching column.",
                    oneof_name);
            };

            /// A materialized branch must have both its tag and the omitted marker 0 in
            /// the presence Enum. An unmaterialized message branch may omit its tag: it
            /// preserves the tag when available and otherwise records 0. Extra Enum
            /// values are allowed to keep the table schema independent of the full
            /// protobuf `oneof` definition.
            auto check_enum
                = [&throw_incompatible_oneof](const auto * data_type_enum, int field_tag, std::string_view oneof_name, bool strict_oneof_presence_check) -> int
            {
                bool has_omitted_marker = false;
                bool has_field_tag = false;
                for (const auto & elem : data_type_enum->getValues())
                {
                    has_omitted_marker |= (elem.second == 0);
                    has_field_tag |= (elem.second == field_tag);

                    if (has_omitted_marker && has_field_tag)
                        return field_tag;
                }

                if (!has_omitted_marker || strict_oneof_presence_check)
                    throw_incompatible_oneof(oneof_name);

                return 0;
            };

            /// A tag that does not fit into the integer type is handled like a tag missing from the Enum.
            auto check_int_type_suitable_for_oneof_presence
                = [&throw_incompatible_oneof](TypeIndex data_type_id, int field_tag, std::string_view oneof_name, bool strict_oneof_presence_check) -> int
            {
                if (!leastDecimalPrecisionFor(data_type_id))
                    throw_incompatible_oneof(oneof_name);

                bool has_field_tag = true;
                if (data_type_id == TypeIndex::Int8)
                    has_field_tag = field_tag <= std::numeric_limits<Int8>::max();
                else if (data_type_id == TypeIndex::UInt8)
                    has_field_tag = field_tag <= std::numeric_limits<UInt8>::max();
                else if (data_type_id == TypeIndex::Int16)
                    has_field_tag = field_tag <= std::numeric_limits<Int16>::max();
                else if (data_type_id == TypeIndex::UInt16)
                    has_field_tag = field_tag <= std::numeric_limits<UInt16>::max();

                if (has_field_tag)
                    return field_tag;

                if (strict_oneof_presence_check)
                    throw_incompatible_oneof(oneof_name);

                return 0;
            };

            /// presence_column_idx is the position of the presence column among the columns the wrapper receives.
            auto maybe_add_oneof_wrapper = [&](std::unique_ptr<ProtobufSerializer> & serializer_ptr_ref,
                                               const OneofDescriptor * oneof_descriptor,
                                               int field_tag,
                                               size_t num_columns_,
                                               const std::string_view * column_names_,
                                               const DataTypePtr * data_types_,
                                               VectorWithMemoryTracking<size_t> & used_columns_for_field,
                                               size_t presence_column_idx) -> bool
            {
                if (oneof_presence && oneof_descriptor)
                {
                    auto expected_name = oneof_descriptor->name();

                    for (size_t idx : collections::range(num_columns_))
                    {
                        auto name = column_names_[idx];
                        auto data_type_id = data_types_[idx]->getTypeId();

                        if (ColumnNameWithProtobufFieldNameComparator::equals(name, expected_name))
                        {
                            bool strict_oneof_presence_check = (serializer_ptr_ref != nullptr);
                            int oneof_presence_value = field_tag;
                            if (data_type_id == TypeIndex::Enum8)
                            {
                                const auto * data_type_enum8 = assert_cast<const DataTypeEnum8 *>(data_types_[idx].get());
                                oneof_presence_value = check_enum(data_type_enum8, field_tag, oneof_descriptor->name(), strict_oneof_presence_check);
                            }
                            else if (data_type_id == TypeIndex::Enum16)
                            {
                                const auto * data_type_enum16 = assert_cast<const DataTypeEnum16 *>(data_types_[idx].get());
                                oneof_presence_value = check_enum(data_type_enum16, field_tag, oneof_descriptor->name(), strict_oneof_presence_check);
                            }
                            else
                                oneof_presence_value = check_int_type_suitable_for_oneof_presence(data_type_id, field_tag, oneof_descriptor->name(), strict_oneof_presence_check);

                            serializer_ptr_ref = std::make_unique<ProtobufSerializerOneOf>(
                                std::move(serializer_ptr_ref), oneof_descriptor->name(), presence_column_idx, oneof_presence_value);

                            used_columns_for_field.push_back(idx);
                            return true;
                        }
                    }
                }

                return false;
            };

            VectorWithMemoryTracking<std::pair<const FieldDescriptor *, std::string_view>> field_descriptors_with_suffixes;
            VectorWithMemoryTracking<std::pair<const FieldDescriptor *, std::string_view>> other_field_descriptors_with_suffixes;

            /// We're going through all the passed columns.
            for (size_t column_idx : collections::range(num_columns))
            {
                if (used_column_indices_sorted.contains(column_idx))
                    continue;

                const auto & column_name = column_names[column_idx];
                const auto & data_type = data_types[column_idx];

                if (!findFieldsByColumnName(column_name, message_descriptor, field_descriptors_with_suffixes, google_wrappers_special_treatment))
                    continue;

                if ((field_descriptors_with_suffixes.size() == 1) && field_descriptors_with_suffixes[0].second.empty())
                {
                    /// Simple case: one column is serialized as one field.
                    const auto & field_descriptor = *field_descriptors_with_suffixes[0].first;
                    auto field_serializer = buildFieldSerializer(column_name, data_type,
                        field_descriptor, field_descriptor.is_repeated(), google_wrappers_special_treatment, oneof_presence);

                    if (field_serializer)
                    {
                        VectorWithMemoryTracking<size_t> idxs = {column_idx};

                        maybe_add_oneof_wrapper(
                            field_serializer,
                            field_descriptor.containing_oneof(),
                            field_descriptor.number(),
                            num_columns,
                            column_names,
                            data_types,
                            idxs,
                            /* presence_column_idx = */ idxs.size());

                        add_field_serializer(column_name, std::move(idxs), field_descriptor, std::move(field_serializer));
                        continue;
                    }
                }

                /// Complex case: one or more columns are serialized as a nested message.
                for (const auto & [field_descriptor, suffix] : field_descriptors_with_suffixes)
                {
                    if (suffix.empty())
                        continue;

                    VectorWithMemoryTracking<size_t> nested_column_indices;
                    VectorWithMemoryTracking<std::string_view> nested_column_names;
                    nested_column_indices.reserve(num_columns - used_column_indices.size());
                    nested_column_names.reserve(num_columns - used_column_indices.size());
                    nested_column_indices.push_back(column_idx);
                    nested_column_names.push_back(suffix);

                    for (size_t j : collections::range(column_idx + 1, num_columns))
                    {
                        if (used_column_indices_sorted.contains(j))
                            continue;
                        std::string_view other_suffix;
                        if (!columnNameStartsWithFieldName(column_names[j], *field_descriptor, other_suffix)
                            || otherFieldMatchesWithSameCase(column_names[j], *field_descriptor, message_descriptor))
                            continue;
                        /// Skip a column which exactly matches another field, it's read from that field.
                        findFieldsByColumnName(column_names[j], message_descriptor, other_field_descriptors_with_suffixes, google_wrappers_special_treatment);
                        auto other_it = std::find_if(other_field_descriptors_with_suffixes.begin(), other_field_descriptors_with_suffixes.end(),
                            [&](const auto & other) { return other.first == field_descriptor; });
                        if (other_it == other_field_descriptors_with_suffixes.end())
                            continue;
                        nested_column_indices.push_back(j);
                        /// Take the suffix found for the field: a column named exactly as a Google wrapper field is its `value`.
                        nested_column_names.push_back(other_it->second);
                    }

                    DataTypes nested_data_types;
                    nested_data_types.reserve(nested_column_indices.size());
                    for (size_t j : nested_column_indices)
                        nested_data_types.push_back(data_types[j]);

                    /// Now we have up to `nested_column_names.size()` columns
                    /// which can be serialized as one or many nested message(s)

                    /// If the field is repeated, and ALL matching columns are array, we serialize as an array of nested messages.
                    /// Otherwise, we first try to serialize those columns as one nested message,
                    /// then, if failed, as an array of nested messages (on condition if those columns are array).

                    bool repeated_field_matching_nested_columns_are_all_arrays = false;
                    bool repeated_field_matching_nested_columns_have_some_arrays = false;
                    if (field_descriptor->is_repeated())
                    {
                        repeated_field_matching_nested_columns_are_all_arrays = true;
                        for (const auto & nested_data_type : nested_data_types)
                        {
                            if (nested_data_type->getTypeId() == TypeIndex::Array)
                                repeated_field_matching_nested_columns_have_some_arrays = true;
                            else
                                repeated_field_matching_nested_columns_are_all_arrays = false;
                        }
                    }

                    VectorWithMemoryTracking<size_t> used_column_indices_in_nested;
                    auto attempt_build_serializer = [&](const DataTypes & passed_nested_data_types)
                    {
                        std::unique_ptr<ProtobufSerializer> message_serializer =  buildMessageSerializerImpl(
                            nested_column_names.size(),
                            nested_column_names.data(),
                            passed_nested_data_types.data(),
                            *field_descriptor->message_type(),
                            /* with_length_delimiter = */ false,
                            google_wrappers_special_treatment,
                            oneof_presence,
                            field_descriptor,
                            used_column_indices_in_nested,
                            /* columns_are_reordered_outside = */ true,
                            /* check_nested_while_filling_missing_columns = */ false);

                        /// `columns_are_reordered_outside` is true because column indices are
                        /// going to be transformed and then written to the outer message,
                        /// see next calls to add_field_serializer() further below.

                        bool wrapped = maybe_add_oneof_wrapper(
                            message_serializer,
                            field_descriptor->containing_oneof(),
                            field_descriptor->number(),
                            num_columns,
                            column_names,
                            data_types,
                            nested_column_indices,
                            /* presence_column_idx = */ used_column_indices_in_nested.size()
                        );
                        if (wrapped)
                        {
                            // If presence column is added, it is the latest one
                            used_column_indices_in_nested.push_back(nested_column_indices.size() - 1);
                        }

                        return message_serializer;
                    };

                    auto attempt_unwrap_and_build_array_serializer = [&]()
                    {
                        DataTypes unwrapped_nested_data_types;
                        unwrapped_nested_data_types.reserve(nested_data_types.size());

                        for (DataTypePtr & dt : nested_data_types)
                            unwrapped_nested_data_types.push_back(assert_cast<const DataTypeArray &>(*dt).getNestedType());

                        if (auto serializer = attempt_build_serializer(unwrapped_nested_data_types))
                        {
                            VectorWithMemoryTracking<std::string_view> column_names_used;
                            column_names_used.reserve(used_column_indices_in_nested.size());
                            for (const size_t i : used_column_indices_in_nested)
                                column_names_used.emplace_back(nested_column_names[i]);

                            auto array_serializer = std::make_unique<ProtobufSerializerFlattenedNestedAsArrayOfNestedMessages>(
                            std::move(column_names_used), field_descriptor, std::move(serializer), get_root_desc_function);

                            transformColumnIndices(used_column_indices_in_nested, nested_column_indices);
                            add_field_serializer(column_name, std::move(used_column_indices_in_nested), *field_descriptor, std::move(array_serializer));

                            return true;
                        }

                        return false;
                    };

                    /// if the protobuf field has the repeated label,
                    /// for ALL matching nested cols, since they are all of type array
                    /// try as ProtobufSerializerFlattenedNestedAsArrayOfNestedMessages
                    if (repeated_field_matching_nested_columns_are_all_arrays)
                    {
                        if (attempt_unwrap_and_build_array_serializer())
                            break;
                    }

                    /// for ALL matching nested cols
                    /// try as ProtobufSerializerMessage
                    try
                    {
                        if (auto serializer = attempt_build_serializer(nested_data_types))
                        {
                            transformColumnIndices(used_column_indices_in_nested, nested_column_indices);
                            add_field_serializer(column_name, std::move(used_column_indices_in_nested), *field_descriptor, std::move(serializer));
                            break;
                        }
                    }

                    catch (Exception & e)
                    {
                        if ((e.code() != ErrorCodes::PROTOBUF_FIELD_NOT_REPEATED) || !repeated_field_matching_nested_columns_have_some_arrays)
                            throw;
                    }

                    /// if the protobuf field has the repeated label,
                    /// only for the SUBSET of matching nested cols that are of type Array,
                    /// try as ProtobufSerializerFlattenedNestedAsArrayOfNestedMessages
                    if (repeated_field_matching_nested_columns_have_some_arrays)
                    {
                        removeNonArrayElements(nested_data_types, nested_column_names, nested_column_indices);
                        if (attempt_unwrap_and_build_array_serializer())
                            break;
                    }
                }
            }

            if (oneof_presence)
            {
                /// Synthesize a oneof-presence-only branch only when this message field has no
                /// remaining nested columns to materialize its payload. Otherwise the normal
                /// nested-serializer path must handle the branch.
                auto field_has_matching_nested_columns = [&](const FieldDescriptor & field_descriptor)
                {
                    for (size_t idx : collections::range(num_columns))
                    {
                        if (used_column_indices_sorted.contains(idx))
                            continue;

                        std::string_view suffix;
                        if (columnNameStartsWithFieldName(column_names[idx], field_descriptor, suffix) && !suffix.empty())
                            return true;
                    }

                    return false;
                };

                for (int i : collections::range(message_descriptor.field_count()))
                {
                    const auto & field_descriptor = *message_descriptor.field(i);
                    const auto * oneof_descriptor = field_descriptor.containing_oneof();

                    if (!oneof_descriptor || field_descriptors_in_use.contains(&field_descriptor)
                        || field_descriptor.type() != FieldTypeId::TYPE_MESSAGE
                        || !field_descriptor.message_type()
                        || field_has_matching_nested_columns(field_descriptor))
                    {
                        continue;
                    }

                    std::unique_ptr<ProtobufSerializer> field_serializer;
                    VectorWithMemoryTracking<size_t> idxs;
                    bool wrapped = maybe_add_oneof_wrapper(
                        field_serializer, oneof_descriptor, field_descriptor.number(), num_columns, column_names, data_types, idxs,
                        /* presence_column_idx = */ idxs.size());

                    if (wrapped)
                        add_field_serializer(field_descriptor.name(), std::move(idxs), field_descriptor, std::move(field_serializer));
                }
            }

            /// Check that we've found matching columns for all the required fields.
            if (reader_or_writer.writer)
            {
                for (int i : collections::range(message_descriptor.field_count()))
                {
                    const auto & field_descriptor = *message_descriptor.field(i);
                    if (field_descriptor.is_required() && !field_descriptors_in_use.contains(&field_descriptor))
                        throw Exception(
                            ErrorCodes::NO_COLUMN_SERIALIZED_TO_REQUIRED_PROTOBUF_FIELD,
                            "Field {} is required to be set",
                            quoteString(field_descriptor.full_name()));
                }
            }

            if (field_descs.empty())
                return nullptr;

            std::unique_ptr<RowInputMissingColumnsFiller> missing_columns_filler;
            if (reader_or_writer.reader)
            {
                missing_columns_filler = std::make_unique<RowInputMissingColumnsFiller>(
                    num_columns, column_names, data_types, check_nested_while_filling_missing_columns);
                if (columns_are_reordered_outside && oneof_presence)
                {
                    ::sort(used_column_indices.begin(), used_column_indices.end());
                    oneof_adjust_column_nums();
                }
            }

            return std::make_unique<ProtobufSerializerMessage>(
                std::move(field_descs),
                parent_field_descriptor,
                with_length_delimiter,
                google_wrappers_special_treatment,
                std::move(missing_columns_filler),
                reader_or_writer);
        }

        /// Builds a serializer for one-to-one match:
        /// one column is serialized as one field in the protobuf message.
        std::unique_ptr<ProtobufSerializer> buildFieldSerializer(
            std::string_view column_name,
            const DataTypePtr & data_type,
            const FieldDescriptor & field_descriptor,
            bool allow_repeat,
            bool google_wrappers_special_treatment,
            bool oneof_presence,
            bool nested_in_nullable = false)
        {
            auto serializer_ptr = buildFieldSerializerImpl(
                column_name, data_type, field_descriptor, allow_repeat, google_wrappers_special_treatment, oneof_presence, nested_in_nullable);
            return serializer_ptr;
        }

        /// Builds a serializer for one-to-one match:
        /// one column is serialized as one field in the protobuf message.
        std::unique_ptr<ProtobufSerializer> buildFieldSerializerImpl(
            std::string_view column_name,
            const DataTypePtr & data_type,
            const FieldDescriptor & field_descriptor,
            bool allow_repeat,
            bool google_wrappers_special_treatment,
            bool oneof_presence,
            bool nested_in_nullable = false)
        {
            auto data_type_id = data_type->getTypeId();
            switch (data_type_id)
            {
                case TypeIndex::UInt8: return std::make_unique<ProtobufSerializerNumber<UInt8>>(column_name, field_descriptor, reader_or_writer);
                case TypeIndex::UInt16: return std::make_unique<ProtobufSerializerNumber<UInt16>>(column_name, field_descriptor, reader_or_writer);
                case TypeIndex::UInt32: return std::make_unique<ProtobufSerializerNumber<UInt32>>(column_name, field_descriptor, reader_or_writer);
                case TypeIndex::UInt64: return std::make_unique<ProtobufSerializerNumber<UInt64>>(column_name, field_descriptor, reader_or_writer);
                case TypeIndex::UInt128: return std::make_unique<ProtobufSerializerNumber<UInt128>>(column_name, field_descriptor, reader_or_writer);
                case TypeIndex::UInt256: return std::make_unique<ProtobufSerializerNumber<UInt256>>(column_name, field_descriptor, reader_or_writer);
                case TypeIndex::UInt512: return std::make_unique<ProtobufSerializerNumber<UInt512>>(column_name, field_descriptor, reader_or_writer);
                case TypeIndex::Int8: return std::make_unique<ProtobufSerializerNumber<Int8>>(column_name, field_descriptor, reader_or_writer);
                case TypeIndex::Int16: return std::make_unique<ProtobufSerializerNumber<Int16>>(column_name, field_descriptor, reader_or_writer);
                case TypeIndex::Date32: return std::make_unique<ProtobufSerializerDate32>(column_name, field_descriptor, reader_or_writer);
                case TypeIndex::Int32: return std::make_unique<ProtobufSerializerNumber<Int32>>(column_name, field_descriptor, reader_or_writer);
                case TypeIndex::Int64: return std::make_unique<ProtobufSerializerNumber<Int64>>(column_name, field_descriptor, reader_or_writer);
                case TypeIndex::Int128: return std::make_unique<ProtobufSerializerNumber<Int128>>(column_name, field_descriptor, reader_or_writer);
                case TypeIndex::Int256: return std::make_unique<ProtobufSerializerNumber<Int256>>(column_name, field_descriptor, reader_or_writer);
                case TypeIndex::Int512: return std::make_unique<ProtobufSerializerNumber<Int512>>(column_name, field_descriptor, reader_or_writer);
                case TypeIndex::Float32: return std::make_unique<ProtobufSerializerNumber<Float32>>(column_name, field_descriptor, reader_or_writer);
                case TypeIndex::Float64: return std::make_unique<ProtobufSerializerNumber<Float64>>(column_name, field_descriptor, reader_or_writer);
                case TypeIndex::Date: return std::make_unique<ProtobufSerializerDate>(column_name, field_descriptor, reader_or_writer);
                case TypeIndex::DateTime:
                {
                    const auto & datetime_type = assert_cast<const DataTypeDateTime &>(*data_type);
                    if (isGoogleTimestampField(field_descriptor))
                        return std::make_unique<ProtobufSerializerTimestamp<ColumnVector<UInt32>>>(column_name, /* scale = */ 0, nested_in_nullable, field_descriptor, reader_or_writer);
                    return std::make_unique<ProtobufSerializerDateTime>(column_name, datetime_type, field_descriptor, reader_or_writer);
                }
                case TypeIndex::DateTime64:
                {
                    const auto & datetime64_type = assert_cast<const DataTypeDateTime64 &>(*data_type);
                    if (isGoogleTimestampField(field_descriptor))
                        return std::make_unique<ProtobufSerializerTimestamp<ColumnDecimal<DateTime64>>>(column_name, datetime64_type.getScale(), nested_in_nullable, field_descriptor, reader_or_writer);
                    return std::make_unique<ProtobufSerializerDateTime64>(column_name, datetime64_type, field_descriptor, reader_or_writer);
                }
                case TypeIndex::String: return std::make_unique<ProtobufSerializerString<false>>(column_name, field_descriptor, reader_or_writer);
                case TypeIndex::FixedString: return std::make_unique<ProtobufSerializerString<true>>(column_name, typeid_cast<boost::intrusive_ptr<const DataTypeFixedString>>(data_type), field_descriptor, reader_or_writer);
                case TypeIndex::Enum8: return std::make_unique<ProtobufSerializerEnum<Int8>>(column_name, typeid_cast<boost::intrusive_ptr<const DataTypeEnum8>>(data_type), field_descriptor, reader_or_writer);
                case TypeIndex::Enum16: return std::make_unique<ProtobufSerializerEnum<Int16>>(column_name, typeid_cast<boost::intrusive_ptr<const DataTypeEnum16>>(data_type), field_descriptor, reader_or_writer);
                case TypeIndex::Decimal32: return std::make_unique<ProtobufSerializerDecimal<Decimal32>>(column_name, assert_cast<const DataTypeDecimal<Decimal32> &>(*data_type), field_descriptor, reader_or_writer);
                case TypeIndex::Decimal64: return std::make_unique<ProtobufSerializerDecimal<Decimal64>>(column_name, assert_cast<const DataTypeDecimal<Decimal64> &>(*data_type), field_descriptor, reader_or_writer);
                case TypeIndex::Decimal128: return std::make_unique<ProtobufSerializerDecimal<Decimal128>>(column_name, assert_cast<const DataTypeDecimal<Decimal128> &>(*data_type), field_descriptor, reader_or_writer);
                case TypeIndex::Decimal256: return std::make_unique<ProtobufSerializerDecimal<Decimal256>>(column_name, assert_cast<const DataTypeDecimal<Decimal256> &>(*data_type), field_descriptor, reader_or_writer);
                case TypeIndex::Decimal512: return std::make_unique<ProtobufSerializerDecimal<Decimal512>>(column_name, assert_cast<const DataTypeDecimal<Decimal512> &>(*data_type), field_descriptor, reader_or_writer);
                case TypeIndex::UUID: return std::make_unique<ProtobufSerializerUUID>(column_name, field_descriptor, reader_or_writer);
                case TypeIndex::IPv4: return std::make_unique<ProtobufSerializerIPv4>(column_name, field_descriptor, reader_or_writer);
                case TypeIndex::IPv6: return std::make_unique<ProtobufSerializerIPv6>(column_name, field_descriptor, reader_or_writer);
                case TypeIndex::Interval: return std::make_unique<ProtobufSerializerInterval>(column_name, field_descriptor, reader_or_writer);
                case TypeIndex::AggregateFunction: return std::make_unique<ProtobufSerializerAggregateFunction>(column_name, typeid_cast<boost::intrusive_ptr<const DataTypeAggregateFunction>>(data_type), field_descriptor, reader_or_writer);

                case TypeIndex::Nullable:
                {
                    const auto & nullable_data_type = assert_cast<const DataTypeNullable &>(*data_type);
                    auto nested_serializer = buildFieldSerializer(
                        column_name,
                        nullable_data_type.getNestedType(),
                        field_descriptor,
                        allow_repeat,
                        google_wrappers_special_treatment,
                        oneof_presence,
                        /* nested_in_nullable = */ true);
                    if (!nested_serializer)
                        return nullptr;
                    return std::make_unique<ProtobufSerializerNullable>(nullable_data_type.getNestedType(), std::move(nested_serializer));
                }

                case TypeIndex::LowCardinality:
                {
                    const auto & low_cardinality_data_type = assert_cast<const DataTypeLowCardinality &>(*data_type);
                    auto nested_serializer = buildFieldSerializer(
                        column_name,
                        low_cardinality_data_type.getDictionaryType(),
                        field_descriptor,
                        allow_repeat,
                        google_wrappers_special_treatment,
                        oneof_presence);
                    if (!nested_serializer)
                        return nullptr;
                    return std::make_unique<ProtobufSerializerLowCardinality>(std::move(nested_serializer));
                }

                case TypeIndex::Map:
                {
                    const auto & map_data_type = assert_cast<const DataTypeMap &>(*data_type);
                    auto nested_serializer = buildFieldSerializer(
                        column_name,
                        map_data_type.getNestedType(),
                        field_descriptor,
                        allow_repeat,
                        google_wrappers_special_treatment,
                        oneof_presence);
                    if (!nested_serializer)
                        return nullptr;
                    return std::make_unique<ProtobufSerializerMap>(std::move(nested_serializer));
                }

                case TypeIndex::Array:
                {
                    /// Array is serialized as a repeated field.
                    const auto & array_data_type = assert_cast<const DataTypeArray &>(*data_type);

                    if (!allow_repeat)
                    {
                        /// Case of nested Arrays. Nested Array can be a message with one repeated field.
                        /// For example we have an column `arr Array(Array(UInt32))` and the next proto schema:
                        /// message Message {
                        ///     message NestedArray {
                        ///         repeated uint32 nested = 2;
                        ///     }
                        ///     repeated NestedArray arr = 1;
                        /// }
                        if (field_descriptor.message_type() && field_descriptor.message_type()->field_count() == 1)
                        {
                            Names column_names = {std::string(field_descriptor.message_type()->field(0)->name())};
                            DataTypes data_types = {data_type};
                            /// Try to serialize as a nested message.
                            VectorWithMemoryTracking<size_t> used_column_indices;
                            auto message_serializer = buildMessageSerializerImpl(
                                1,
                                column_names.data(),
                                data_types.data(),
                                *field_descriptor.message_type(),
                                /* with_length_delimiter = */ false,
                                google_wrappers_special_treatment,
                                oneof_presence,
                                &field_descriptor,
                                used_column_indices,
                                /* columns_are_reordered_outside = */ false,
                                /* check_nested_while_filling_missing_columns = */ false);

                            if (!message_serializer)
                                return nullptr;

                            return message_serializer;
                        }

                        throwFieldNotRepeated(field_descriptor, column_name);
                    }

                    auto nested_serializer = buildFieldSerializer(
                        column_name,
                        array_data_type.getNestedType(),
                        field_descriptor,
                        /* allow_repeat = */ false, // We do our repeating now, so for nested type we forget about the repeating.
                        google_wrappers_special_treatment,
                        oneof_presence);
                    if (!nested_serializer)
                        return nullptr;
                    return std::make_unique<ProtobufSerializerArray>(std::move(nested_serializer));
                }

                case TypeIndex::Tuple:
                {
                    /// Tuple is serialized in one of two ways:
                    /// 1) If the tuple has explicit names then it can be serialized as a nested message.
                    /// 2) Any tuple can be serialized as a repeated field, just like Array.
                    const auto & tuple_data_type = assert_cast<const DataTypeTuple &>(*data_type);
                    size_t size_of_tuple = tuple_data_type.getElements().size();

                    if (const auto * message_type = field_descriptor.message_type())
                    {
                        bool has_explicit_names = tuple_data_type.hasExplicitNames();
                        Names element_names;
                        if (has_explicit_names)
                        {
                            element_names = tuple_data_type.getElementNames();
                        }
                        else
                        {
                            /// Match unnamed Tuple elements and Message fields by position.
                            size_t field_count = message_type->field_count();
                            if (field_count != size_of_tuple)
                                throw Exception(
                                    ErrorCodes::NO_COLUMNS_SERIALIZED_TO_PROTOBUF_FIELDS,
                                    "The number of fields in Protobuf message ({}) is not equal to the number of elements in unnamed Tuple ({})",
                                    field_count,
                                    size_of_tuple);
                            for (size_t i = 0; i != field_count; ++i)
                                element_names.push_back(std::string(message_type->field(static_cast<int>(i))->name()));
                        }

                        /// Try to serialize as a nested message.
                        VectorWithMemoryTracking<size_t> used_column_indices;
                        auto message_serializer = buildMessageSerializerImpl(
                            size_of_tuple,
                            element_names.data(),
                            tuple_data_type.getElements().data(),
                            *message_type,
                            /* with_length_delimiter = */ false,
                            google_wrappers_special_treatment,
                            oneof_presence,
                            &field_descriptor,
                            used_column_indices,
                            /* columns_are_reordered_outside = */ false,
                            /* check_nested_while_filling_missing_columns = */ false);

                        if (!message_serializer)
                        {
                            throw Exception(ErrorCodes::NO_COLUMNS_SERIALIZED_TO_PROTOBUF_FIELDS,
                                 "Not found matches between the names of the tuple's elements ({}) and the fields ({}) "
                                 "of the message {} in the protobuf schema",
                                 boost::algorithm::join(tuple_data_type.getElementNames(), ", "),
                                 boost::algorithm::join(getFieldNames(*field_descriptor.message_type()), ", "),
                                 quoteString(field_descriptor.message_type()->full_name()));
                        }

                        return std::make_unique<ProtobufSerializerTupleAsNestedMessage>(std::move(message_serializer));
                    }

                    /// Serialize as a repeated field.
                    if (!allow_repeat && (size_of_tuple > 1))
                        throwFieldNotRepeated(field_descriptor, column_name);

                    VectorWithMemoryTracking<std::unique_ptr<ProtobufSerializer>> nested_serializers;
                    for (const auto & nested_data_type : tuple_data_type.getElements())
                    {
                        auto nested_serializer = buildFieldSerializer(
                            column_name,
                            nested_data_type,
                            field_descriptor,
                            /* allow_repeat = */ false, // We do our repeating now, so for nested type we forget about the repeating.
                            google_wrappers_special_treatment,
                            oneof_presence);

                        if (!nested_serializer)
                            break;
                        nested_serializers.push_back(std::move(nested_serializer));
                    }

                    if (nested_serializers.size() != size_of_tuple)
                        return nullptr;

                    return std::make_unique<ProtobufSerializerTupleAsArray>(
                        column_name,
                        typeid_cast<boost::intrusive_ptr<const DataTypeTuple>>(data_type),
                        field_descriptor,
                        std::move(nested_serializers));
                }

                default:
                    throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Type {} is not supported in Protobuf format", data_type->getName());
            }
        }

        [[noreturn]] static void throwFieldNotRepeated(const FieldDescriptor & field_descriptor, std::string_view column_name)
        {
            if (!field_descriptor.is_repeated())
                throw Exception(ErrorCodes::PROTOBUF_FIELD_NOT_REPEATED,
                                "The field {} must be repeated in the protobuf schema to match the column {}",
                                quoteString(field_descriptor.full_name()), backQuote(column_name));

            throw Exception(ErrorCodes::PROTOBUF_FIELD_NOT_REPEATED,
                            "The field {} is repeated but the level of repeatedness is not enough "
                            "to serialize a multidimensional array from the column {}. "
                            "It's recommended to make the parent field repeated as well.",
                            quoteString(field_descriptor.full_name()), backQuote(column_name));
        }

        const ProtobufReaderOrWriter reader_or_writer;
        std::function<String(size_t)> get_root_desc_function;
        std::shared_ptr<ProtobufSerializer *> root_serializer_ptr;

        /// The current depth of recursion of `buildMessageSerializerImpl`.
        size_t message_nesting_depth = 0;
    };

    template <typename Type>
    DataTypePtr getEnumDataType(const google::protobuf::EnumDescriptor * enum_descriptor)
    {
        typename EnumValues<Type>::Values values;
        for (int i = 0; i != enum_descriptor->value_count(); ++i)
        {
            const auto * enum_value_descriptor = enum_descriptor->value(i);
            /// With `allow_alias` several names share a number: keep the first one, as `FindValueByNumber` does.
            if (enum_descriptor->FindValueByNumber(enum_value_descriptor->number()) != enum_value_descriptor)
                continue;
            values.emplace_back(enum_value_descriptor->name(), enum_value_descriptor->number());
        }
        return make_intrusive<DataTypeEnum<Type>>(std::move(values));
    }

    template <typename Type>
    DataTypePtr getOneofPresenceDataType(const OneofDescriptor * oneof_descriptor)
    {
        typename EnumValues<Type>::Values values;
        values.emplace_back("omitted", 0);

        for (int fnum = 0; fnum < oneof_descriptor->field_count(); ++fnum)
        {
            /// collect set of values with their tags
            const FieldDescriptor * field_descriptor = oneof_descriptor->field(fnum);
            values.emplace_back(field_descriptor->name(), field_descriptor->number());
        }
        return make_intrusive<DataTypeEnum<Type>>(std::move(values));
    }

    std::optional<NameAndTypePair> getNameAndDataTypeFromField(
        const google::protobuf::FieldDescriptor * field_descriptor, bool skip_unsupported_fields, bool allow_repeat);

    std::optional<NameAndTypePair> getNameAndDataTypeFromFieldRecursive(
        const google::protobuf::FieldDescriptor * field_descriptor,
        bool skip_unsupported_fields,
        bool allow_repeat,
        UnorderedSetWithMemoryTracking<const google::protobuf::FieldDescriptor *> & unresolved_descriptors)
    {
        checkStackSize();

        chassert(unresolved_descriptors.contains(field_descriptor));

        /// `unresolved_descriptors` contains the chain of fields of nested messages leading to the current field.
        /// It protects only from recursive types, but not from long chains of distinct messages.
        if (unresolved_descriptors.size() > MAX_PROTOBUF_MESSAGE_NESTING_DEPTH)
            throw Exception(
                ErrorCodes::TOO_DEEP_RECURSION,
                "Protobuf messages are nested too deeply (more than {} levels) at the field {}",
                MAX_PROTOBUF_MESSAGE_NESTING_DEPTH,
                quoteString(field_descriptor->full_name()));
        if (allow_repeat && field_descriptor->is_map())
        {
            /// We don't add the same unresolved descriptor again since we are trying to re-resolve and put in under a Tuple
            auto name_and_type
                = getNameAndDataTypeFromFieldRecursive(field_descriptor, skip_unsupported_fields, false, unresolved_descriptors);
            if (!name_and_type)
                return std::nullopt;
            const auto * tuple_type = assert_cast<const DataTypeTuple *>(name_and_type->type.get());
            /// The key or the value of the map entry was skipped as unsupported, so the map is skipped as a whole.
            if (tuple_type->getElements().size() != 2)
                return std::nullopt;
            return NameAndTypePair{name_and_type->name, make_intrusive<DataTypeMap>(tuple_type->getElements())};
        }

        if (allow_repeat && field_descriptor->is_repeated())
        {
            /// We don't add the same unresolved descriptor again since we are trying to re-resolve and put in under an Array
            auto name_and_type
                = getNameAndDataTypeFromFieldRecursive(field_descriptor, skip_unsupported_fields, false, unresolved_descriptors);
            if (!name_and_type)
                return std::nullopt;
            return NameAndTypePair{name_and_type->name, make_intrusive<DataTypeArray>(name_and_type->type)};
        }

        switch (field_descriptor->type())
        {
            case FieldTypeId::TYPE_SFIXED32:
            case FieldTypeId::TYPE_SINT32:
            case FieldTypeId::TYPE_INT32:
                return NameAndTypePair{std::string(field_descriptor->name()), make_intrusive<DataTypeInt32>()};
            case FieldTypeId::TYPE_SFIXED64:
            case FieldTypeId::TYPE_SINT64:
            case FieldTypeId::TYPE_INT64:
                return NameAndTypePair{std::string(field_descriptor->name()), make_intrusive<DataTypeInt64>()};
            case FieldTypeId::TYPE_BOOL:
                return NameAndTypePair{std::string(field_descriptor->name()), make_intrusive<DataTypeUInt8>()};
            case FieldTypeId::TYPE_FLOAT:
                return NameAndTypePair{std::string(field_descriptor->name()), make_intrusive<DataTypeFloat32>()};
            case FieldTypeId::TYPE_DOUBLE:
                return NameAndTypePair{std::string(field_descriptor->name()), make_intrusive<DataTypeFloat64>()};
            case FieldTypeId::TYPE_UINT32:
            case FieldTypeId::TYPE_FIXED32:
                return NameAndTypePair{std::string(field_descriptor->name()), make_intrusive<DataTypeUInt32>()};
            case FieldTypeId::TYPE_UINT64:
            case FieldTypeId::TYPE_FIXED64:
                return NameAndTypePair{std::string(field_descriptor->name()), make_intrusive<DataTypeUInt64>()};
            case FieldTypeId::TYPE_BYTES:
            case FieldTypeId::TYPE_STRING:
                return NameAndTypePair{std::string(field_descriptor->name()), make_intrusive<DataTypeString>()};
            case FieldTypeId::TYPE_ENUM:
            {
                const auto * enum_descriptor = field_descriptor->enum_type();
                if (enum_descriptor->value_count() == 0)
                {
                    if (skip_unsupported_fields)
                        return std::nullopt;
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Empty enum field");
                }
                int min_number = enum_descriptor->value(0)->number();
                int max_number = min_number;
                for (int i = 1; i != enum_descriptor->value_count(); ++i)
                {
                    min_number = std::min(enum_descriptor->value(i)->number(), min_number);
                    max_number = std::max(enum_descriptor->value(i)->number(), max_number);
                }
                if (min_number >= std::numeric_limits<Int8>::min() && max_number <= std::numeric_limits<Int8>::max())
                    return NameAndTypePair{std::string(field_descriptor->name()), getEnumDataType<Int8>(enum_descriptor)};
                if (min_number >= std::numeric_limits<Int16>::min() && max_number <= std::numeric_limits<Int16>::max())
                    return NameAndTypePair{std::string(field_descriptor->name()), getEnumDataType<Int16>(enum_descriptor)};

                if (skip_unsupported_fields)
                    return std::nullopt;
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "ClickHouse supports only 8-bit and 16-bit enums");
            }
            case FieldTypeId::TYPE_GROUP:
            case FieldTypeId::TYPE_MESSAGE:
            {
                const auto * message_descriptor = field_descriptor->message_type();
                if (message_descriptor->field_count() == 0)
                {
                    if (skip_unsupported_fields)
                        return std::nullopt;
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Empty messages are not supported");
                }
                if (message_descriptor->field_count() == 1)
                {
                    const auto * nested_field_descriptor = message_descriptor->field(0);
                    if (auto p = unresolved_descriptors.emplace(nested_field_descriptor); !p.second)
                    {
                        if (skip_unsupported_fields)
                            return std::nullopt;
                        throw Exception(
                            ErrorCodes::BAD_ARGUMENTS,
                            "ClickHouse doesn't support type recursion ({})",
                            nested_field_descriptor->full_name());
                    }

                    /// Remove the descriptor on every exit, including skipping an unsupported field,
                    /// so that `unresolved_descriptors` contains only the chain of fields leading to the current one.
                    SCOPE_EXIT({ unresolved_descriptors.erase(nested_field_descriptor); });

                    auto nested_name_and_type = getNameAndDataTypeFromFieldRecursive(
                        nested_field_descriptor, skip_unsupported_fields, true, unresolved_descriptors);
                    if (!nested_name_and_type)
                        return std::nullopt;
                    return NameAndTypePair{fmt::format("{}_{}", field_descriptor->name(), nested_name_and_type->name), nested_name_and_type->type};
                }

                DataTypes nested_types;
                Strings nested_names;
                for (int i = 0; i != message_descriptor->field_count(); ++i)
                {
                    if (auto p = unresolved_descriptors.emplace(message_descriptor->field(i)); !p.second)
                    {
                        if (skip_unsupported_fields)
                            continue;
                        throw Exception(
                            ErrorCodes::BAD_ARGUMENTS,
                            "ClickHouse doesn't support type recursion ({})",
                            message_descriptor->field(i)->full_name());
                    }
                    SCOPE_EXIT({ unresolved_descriptors.erase(message_descriptor->field(i)); });

                    auto nested_name_and_type = getNameAndDataTypeFromFieldRecursive(
                        message_descriptor->field(i), skip_unsupported_fields, true, unresolved_descriptors);
                    if (!nested_name_and_type)
                        continue;
                    nested_types.push_back(nested_name_and_type->type);
                    nested_names.push_back(nested_name_and_type->name);
                }

                if (nested_types.empty())
                    return std::nullopt;

                return NameAndTypePair{
                    std::string(field_descriptor->name()),
                    make_intrusive<DataTypeTuple>(std::move(nested_types), std::move(nested_names))
                };
            }
        }

        UNREACHABLE();
    }

    std::optional<NameAndTypePair> getNameAndDataTypeFromField(
        const google::protobuf::FieldDescriptor * field_descriptor, bool skip_unsupported_fields, bool allow_repeat = true)
    {
        /// Keep track of the fields that are pending resolution to avoid recursive types, which are unsupported
        UnorderedSetWithMemoryTracking<const google::protobuf::FieldDescriptor *> unresolved_descriptors{};
        unresolved_descriptors.emplace(field_descriptor);
        return getNameAndDataTypeFromFieldRecursive(field_descriptor, skip_unsupported_fields, allow_repeat, unresolved_descriptors);
    }
}

std::unique_ptr<ProtobufSerializer> ProtobufSerializer::create(
    const Strings & column_names,
    const DataTypes & data_types,
    VectorWithMemoryTracking<size_t> & missing_column_indices,
    const ProtobufSchemas::DescriptorHolder & descriptor,
    bool with_length_delimiter,
    bool with_envelope,
    bool flatten_google_wrappers,
    bool oneof_presence,
    ProtobufReader & reader)
{
    return ProtobufSerializerBuilder(reader).buildMessageSerializer(
        column_names,
        data_types,
        missing_column_indices,
        *descriptor.message_descriptor,
        with_length_delimiter,
        with_envelope,
        flatten_google_wrappers,
        oneof_presence);
}

std::unique_ptr<ProtobufSerializer> ProtobufSerializer::create(
    const Strings & column_names,
    const DataTypes & data_types,
    const ProtobufSchemas::DescriptorHolder & descriptor,
    bool with_length_delimiter,
    bool with_envelope,
    bool defaults_for_nullable_google_wrappers,
    ProtobufWriter & writer)
{
    VectorWithMemoryTracking<size_t> missing_column_indices;
    return ProtobufSerializerBuilder(writer).buildMessageSerializer(
        column_names, data_types, missing_column_indices,
        *descriptor.message_descriptor,
        with_length_delimiter, with_envelope, defaults_for_nullable_google_wrappers, false);
}

NamesAndTypesList protobufSchemaToCHSchema(const google::protobuf::Descriptor * message_descriptor, bool skip_unsupported_fields, bool oneof_presence)
{
    NamesAndTypesList schema;
    NamesAndTypesList oneofs;

    SetWithMemoryTracking<std::string_view> known_oneofs;

    auto add_oneof_column = [&](const OneofDescriptor * oneof_descriptor)
    {
        if (known_oneofs.contains(oneof_descriptor->name()))
            return;

        int max_number = 0;
        for (int fnum = 0; fnum < oneof_descriptor->field_count(); ++fnum)
            max_number = std::max(oneof_descriptor->field(fnum)->number(), max_number);

        if (max_number <= std::numeric_limits<Int8>::max())
            oneofs.push_back({String(oneof_descriptor->name()), getOneofPresenceDataType<Int8>(oneof_descriptor)});
        else if (max_number <= std::numeric_limits<Int16>::max())
            oneofs.push_back({String(oneof_descriptor->name()), getOneofPresenceDataType<Int16>(oneof_descriptor)});
        else if (!skip_unsupported_fields)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Cannot infer the presence column of oneof '{}': field tag {} does not fit in Enum16",
                oneof_descriptor->name(), max_number);
        known_oneofs.insert(oneof_descriptor->name());
    };

    for (int i = 0; i != message_descriptor->field_count(); ++i)
    {
        const FieldDescriptor * field_descriptor = message_descriptor->field(i);
        const OneofDescriptor * oneof_descriptor = oneof_presence ? field_descriptor->containing_oneof() : nullptr;
        if (oneof_descriptor)
        {
            if (field_descriptor->type() == FieldTypeId::TYPE_MESSAGE)
            {
                const auto * message_type = field_descriptor->message_type();
                if (message_type && message_type->field_count() == 0)
                {
                    add_oneof_column(oneof_descriptor);
                    continue;
                }
            }
        }

        if (auto name_and_type = getNameAndDataTypeFromField(message_descriptor->field(i), skip_unsupported_fields))
        {
            schema.push_back(*name_and_type);
            if (oneof_descriptor)
            {
                add_oneof_column(oneof_descriptor);
            }
        }
    }
    if (!oneofs.empty())
        schema.splice(schema.end(), oneofs);
    if (schema.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot convert Protobuf schema to ClickHouse table schema, all fields have unsupported types");
    return schema;
}
}
#endif
