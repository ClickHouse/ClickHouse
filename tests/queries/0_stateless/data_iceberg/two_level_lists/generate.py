# Makes the data files of this directory, which the test 06071_iceberg_map_key_field_id puts into its table: Parquet files
# with two-level lists, the ones without the middle `list` group, as Parquet writers made them before the three-level lists
# (https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#lists). No available writer makes them with field
# ids, so they are made from the data file that ClickHouse writes for the table of the test with required elements:
#
#     clickhouse local -q "
#         SET allow_insert_into_iceberg = 1;
#         CREATE TABLE t (id Int64, c Array(Int64), oc Array(Int64), a Array(Tuple(x Int64, y Nullable(String))), oa Array(Tuple(x Int64, y Nullable(String))))
#             ENGINE = IcebergLocal('<table directory>/', 'Parquet');
#         INSERT INTO t VALUES (1, [1, 2], [3, 4], [(5, 'a'), (6, NULL)], [(7, 'b'), (8, NULL)]), (2, [], [], [], [])"
#     python3 generate.py <table directory>/data/*.parquet .
#
# Only the footer is rewritten: the middle group of each list is removed and its element, which is required, becomes
# the repeated field, so the levels of the data pages stay valid.
#  - table_field_ids.parquet: the fields have the field ids of the table.
#  - other_element_field_ids.parquet: the elements of the lists have other field ids (900 + the id of the element).
import struct
import sys

# The types of the Thrift compact protocol, in which the footer is written.
STOP, TRUE, FALSE, BYTE, I16, I32, I64, DOUBLE, BINARY, LIST, SET, MAP, STRUCT = range(13)

# The ids of the fields of the Thrift structs of the footer (parquet.thrift).
FILE_METADATA_SCHEMA = 2
FILE_METADATA_ROW_GROUPS = 4
SCHEMA_ELEMENT_REPETITION_TYPE = 3
SCHEMA_ELEMENT_NAME = 4
SCHEMA_ELEMENT_NUM_CHILDREN = 5
SCHEMA_ELEMENT_FIELD_ID = 9
ROW_GROUP_COLUMNS = 1
COLUMN_CHUNK_META_DATA = 3
COLUMN_META_DATA_PATH_IN_SCHEMA = 3
REQUIRED = 0
REPEATED = 2


class Reader:
    """Reads a Thrift struct without its definition, as a list of [field id, type, value]."""

    def __init__(self, data):
        self.data = data
        self.pos = 0

    def byte(self):
        self.pos += 1
        return self.data[self.pos - 1]

    def varint(self):
        result = 0
        shift = 0
        while True:
            byte = self.byte()
            result |= (byte & 0x7F) << shift
            if not byte & 0x80:
                return result
            shift += 7

    def zigzag(self):
        value = self.varint()
        return (value >> 1) ^ -(value & 1)

    def read(self, size):
        self.pos += size
        return self.data[self.pos - size : self.pos]

    def value(self, typ):
        if typ in (TRUE, FALSE):
            return typ == TRUE
        if typ == BYTE:
            return self.byte()
        if typ in (I16, I32, I64):
            return self.zigzag()
        if typ == DOUBLE:
            return self.read(8)
        if typ == BINARY:
            return self.read(self.varint())
        if typ in (LIST, SET):
            header = self.byte()
            size = header >> 4 if header >> 4 != 15 else self.varint()
            element_type = header & 0x0F
            # A boolean in a list is a byte.
            return (element_type, [self.byte() if element_type in (TRUE, FALSE) else self.value(element_type) for _ in range(size)])
        if typ == STRUCT:
            return self.struct()
        raise ValueError(f"Thrift type {typ} is not supported")

    def struct(self):
        fields = []
        field_id = 0
        while True:
            header = self.byte()
            if header == STOP:
                return fields
            typ = header & 0x0F
            field_id = field_id + (header >> 4) if header >> 4 else self.zigzag()
            fields.append([field_id, typ, self.value(typ)])


def write_varint(value):
    out = bytearray()
    while value >= 0x80:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def write_zigzag(value):
    return write_varint((value << 1) ^ (value >> 63))


def write_value(typ, value):
    if typ in (TRUE, FALSE):
        return b""
    if typ == BYTE:
        return bytes([value])
    if typ in (I16, I32, I64):
        return write_zigzag(value)
    if typ == DOUBLE:
        return value
    if typ == BINARY:
        return write_varint(len(value)) + value
    if typ in (LIST, SET):
        element_type, elements = value
        header = bytes([(len(elements) << 4) | element_type]) if len(elements) < 15 else bytes([0xF0 | element_type]) + write_varint(len(elements))
        return header + b"".join(bytes([element]) if element_type in (TRUE, FALSE) else write_value(element_type, element) for element in elements)
    if typ == STRUCT:
        return write_struct(value)
    raise ValueError(f"Thrift type {typ} is not supported")


def write_struct(fields):
    out = bytearray()
    previous_field_id = 0
    for field_id, typ, value in fields:
        if typ in (TRUE, FALSE):
            typ = TRUE if value else FALSE
        delta = field_id - previous_field_id
        out += bytes([(delta << 4) | typ]) if 0 < delta <= 15 else bytes([typ]) + write_zigzag(field_id)
        out += write_value(typ, value)
        previous_field_id = field_id
    out.append(STOP)
    return bytes(out)


def field(fields, field_id):
    return next(entry for entry in fields if entry[0] == field_id)


def generate(source, destination, lists, change_element_field_ids):
    data = open(source, "rb").read()
    footer_size = struct.unpack("<I", data[-8:-4])[0]
    footer = data[-8 - footer_size : -8]
    metadata = Reader(footer).struct()
    assert write_struct(metadata) == footer

    schema = field(metadata, FILE_METADATA_SCHEMA)[2][1]
    for name in lists:
        index = next(i for i, element in enumerate(schema) if field(element, SCHEMA_ELEMENT_NAME)[2] == name)
        middle = schema[index + 1]
        element = schema[index + 2]
        assert field(middle, SCHEMA_ELEMENT_REPETITION_TYPE)[2] == REPEATED and field(middle, SCHEMA_ELEMENT_NUM_CHILDREN)[2] == 1
        assert field(element, SCHEMA_ELEMENT_REPETITION_TYPE)[2] == REQUIRED
        del schema[index + 1]
        field(element, SCHEMA_ELEMENT_REPETITION_TYPE)[2] = REPEATED
        if change_element_field_ids:
            field(element, SCHEMA_ELEMENT_FIELD_ID)[2] += 900

        for row_group in field(metadata, FILE_METADATA_ROW_GROUPS)[2][1]:
            for column_chunk in field(row_group, ROW_GROUP_COLUMNS)[2][1]:
                path = field(field(column_chunk, COLUMN_CHUNK_META_DATA)[2], COLUMN_META_DATA_PATH_IN_SCHEMA)[2][1]
                if path[0] == name:
                    assert path[1] == field(middle, SCHEMA_ELEMENT_NAME)[2]
                    del path[1]

    footer = write_struct(metadata)
    with open(destination, "wb") as out:
        out.write(data[: -8 - footer_size] + footer + struct.pack("<I", len(footer)) + b"PAR1")


source, directory = sys.argv[1:]
generate(source, f"{directory}/table_field_ids.parquet", [b"c", b"oc", b"a", b"oa"], False)
generate(source, f"{directory}/other_element_field_ids.parquet", [b"c", b"oc", b"a", b"oa"], True)
