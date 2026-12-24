import bz2
import copy
import gzip
import io
import json
import logging
import lzma
import os
import random
import re
import threading
import urllib.parse
import urllib.request
import zlib
from datetime import timezone
from decimal import Context, Decimal

import pyarrow as pa
import pyarrow.orc as pa_orc
import pyarrow.parquet as pa_pq

import snappy  # python-snappy: hadoop framing, like ClickHouse's `snappy` file wrapper
import urllib3
import zstandard

import avro.schema
from avro.codecs import KNOWN_CODECS
from avro.datafile import DataFileReader, DataFileWriter
from avro.errors import AvroException
from avro.io import DatumReader, DatumWriter
from azure.core.exceptions import AzureError, ResourceNotFoundError
from minio import Minio
from minio.commonconfig import Tags
from minio.error import S3Error

from tests.integration.helpers.client import Client, QueryRuntimeException
from pyspark.sql.pandas.types import from_arrow_type, to_arrow_type
from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    ByteType,
    CharType,
    DateType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    MapType,
    ShortType,
    StringType,
    StructField,
    StructType,
    TimestampType,
    VarcharType,
)

try:
    from pyspark.sql.types import TimestampNTZType
except ImportError:
    TimestampNTZType = None

from .clickhousetospark import ClickHouseMapping, ClickHouseTypeMapper
from .laketables import (
    LakeCatalogs,
    LakeFormat,
    SparkColumn,
    TableStorage,
    quote_ch_table_path,
)

_TS_TYPES = (
    (TimestampType,) if TimestampNTZType is None else (TimestampType, TimestampNTZType)
)

# Avro names must be valid identifiers, unlike ClickHouse's
_AVRO_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

# snappy / zstandard registration depends on their optional packages being installed
_AVRO_CODECS = [
    c for c in ("null", "deflate", "snappy", "zstandard") if c in KNOWN_CODECS
]

logger = logging.getLogger(__name__)

# ClickHouse's user_files inside the container
_SERVER_USER_FILES = "/var/lib/clickhouse/user_files"

# ClickHouse compression method aliases, normalized
_COMPRESSION_ALIASES = {"auto": "none", "gz": "gzip", "lzma": "xz", "zst": "zstd"}

# The methods `auto` picks from these extensions, of the ones `_compress_bytes` writes
_EXTENSION_COMPRESSIONS = {
    "gz": "gzip",
    "gzip": "gzip",
    "deflate": "deflate",
    "xz": "xz",
    "lzma": "xz",
    "zst": "zstd",
    "zstd": "zstd",
    "bz2": "bz2",
    "snappy": "snappy",
}

# A remote storage that does not answer, e.g. while dolor restarts or pauses MinIO, Azurite or nginx
_STORAGE_UNAVAILABLE_ERRORS = (OSError, urllib3.exceptions.HTTPError, S3Error, AzureError)

# What ClickHouse reports for the same
_STORAGE_UNAVAILABLE_CODES = (
    "S3_ERROR",
    "AZURE_BLOB_STORAGE_ERROR",
    "NETWORK_ERROR",
    "SOCKET_TIMEOUT",
    "CANNOT_READ_FROM_SOCKET",
    "RECEIVED_ERROR_FROM_REMOTE_IO_SERVER",
    "POCO_EXCEPTION",
)

# Bounded calls to the remote storages, so a paused one does not hold the locks for minutes
_TIMEOUT_SECONDS = 30
_azure_call_options = {
    "connection_timeout": 5,
    "read_timeout": _TIMEOUT_SECONDS,
    "retry_total": 1,
}
_minio_clients: dict[tuple, Minio] = {}


def resolve_compression(path: str, compression: str) -> str:
    """The method a data file at `path` is wrapped with, normalized: for `auto`, the one ClickHouse
    picks from the extension."""
    method = compression.lower()
    if method == "auto":
        name = path.rsplit("/", 1)[-1]
        extension = name.rsplit(".", 1)[-1].lower() if "." in name else ""
        return _EXTENSION_COMPRESSIONS.get(extension, "none")
    return _COMPRESSION_ALIASES.get(method, method)


def _minio_client(cluster) -> Minio:
    key = (cluster.minio_ip, cluster.minio_port)
    if key not in _minio_clients:
        _minio_clients[key] = Minio(
            f"{cluster.minio_ip}:{cluster.minio_port}",
            access_key=cluster.minio_access_key,
            secret_key=cluster.minio_secret_key,
            secure=cluster.minio_certs_dir is not None,
            http_client=urllib3.PoolManager(
                cert_reqs="CERT_NONE",
                timeout=urllib3.Timeout(connect=5, read=_TIMEOUT_SECONDS),
                retries=urllib3.Retry(total=1),
            ),
        )
    return _minio_clients[key]

# Errors a corrupt or ClickHouse-overwritten data file can raise on read
_DATA_FILE_ERRORS = (
    pa.ArrowException,
    AvroException,
    OSError,
    EOFError,
    zlib.error,
    lzma.LZMAError,
    zstandard.ZstdError,
    snappy.UncompressError,
    # ClickHouse deleted the object, e.g. on TRUNCATE
    S3Error,
    ResourceNotFoundError,
)


_HADOOP_SNAPPY_BLOCK = 256 * 1024


def _compress_bytes(data: bytes, compression: str) -> bytes:
    """Apply the whole-file compression wrapper the engine declares, or picks from the extension."""
    if compression == "none":
        return data
    if compression == "gzip":
        return gzip.compress(data)
    if compression == "deflate":
        return zlib.compress(data)
    if compression == "xz":
        return lzma.compress(data)
    if compression == "zstd":
        return zstandard.ZstdCompressor().compress(data)
    if compression == "bz2":
        return bz2.compress(data)
    if compression == "snappy":
        # One block per 256 KiB, as Hadoop's default buffer: ClickHouse rejects a compressed block over 1 MiB.
        # No block for empty data, as Hadoop: python-snappy gives a zero-length block a subblock ClickHouse does not expect.
        compressor = snappy.HadoopStreamCompressor()
        return b"".join(
            compressor.add_chunk(data[i : i + _HADOOP_SNAPPY_BLOCK])
            for i in range(0, len(data), _HADOOP_SNAPPY_BLOCK)
        )
    raise ValueError(f"Unsupported file compression {compression}")


def _decompress_bytes(data: bytes, compression: str) -> bytes:
    if compression == "none":
        return data
    if compression == "gzip":
        return gzip.decompress(data)
    if compression == "deflate":
        return zlib.decompress(data)
    if compression == "xz":
        return lzma.decompress(data)
    if compression == "zstd":
        return zstandard.ZstdDecompressor().decompressobj().decompress(data)
    if compression == "bz2":
        return bz2.decompress(data)
    if compression == "snappy":
        return snappy.HadoopStreamDecompressor().decompress(data)
    raise ValueError(f"Unsupported file compression {compression}")


def host_data_path(cluster, server_path: str) -> str:
    """The host location of a file ClickHouse sees under its `user_files`. docker-compose
    bind-mounts `<instances_dir>/node0/database` onto the container `/var/lib/clickhouse`,
    so the host writes here what ClickHouse reads at `server_path`."""
    host_root = os.path.join(cluster.instances_dir, "node0", "database", "user_files")
    return server_path.replace(_SERVER_USER_FILES, host_root, 1)


def data_location(cluster, storage: str, path: str) -> str:
    """Where the data file of a table on `storage` is, seen from here, for its ClickHouse `path`."""
    if storage == "local":
        return host_data_path(cluster, path)
    if storage == "url":
        # The nginx of the cluster, through its port on the host
        return f"http://localhost:{cluster.nginx_port}{urllib.parse.urlsplit(path).path}"
    # The key in the bucket or container of the named collection
    return path.lstrip("/")


def put_data(cluster, storage: str, location: str, data: bytes, tags: dict | None = None):
    """Write the whole object at once, so a concurrent ClickHouse read never sees part of it."""
    if storage == "local":
        os.makedirs(os.path.dirname(location), exist_ok=True)
        with open(location + ".tmp", "wb") as out:
            out.write(data)
        os.replace(location + ".tmp", location)
    elif storage == "url":
        urllib.request.urlopen(
            urllib.request.Request(location, data=data, method="PUT"),
            timeout=_TIMEOUT_SECONDS,
        ).close()
    elif storage == "azure":
        cluster.blob_service_client.get_blob_client(
            cluster.azure_container_name, location
        ).upload_blob(data, overwrite=True, tags=tags, **_azure_call_options)
    else:
        object_tags = None
        if tags:
            object_tags = Tags(for_object=True)
            object_tags.update(tags)
        _minio_client(cluster).put_object(
            cluster.minio_bucket, location, io.BytesIO(data), len(data), tags=object_tags
        )


def delete_data(cluster, storage: str, location: str):
    """Delete an object of MinIO or Azurite, if it still exists."""
    if storage == "azure":
        try:
            cluster.blob_service_client.get_blob_client(
                cluster.azure_container_name, location
            ).delete_blob(**_azure_call_options)
        except ResourceNotFoundError:
            # ClickHouse moved or deleted it after processing, MinIO ignores a missing object too
            pass
    else:
        _minio_client(cluster).remove_object(cluster.minio_bucket, location)


def get_data(cluster, storage: str, location: str) -> bytes:
    if storage == "local":
        with open(location, "rb") as source:
            return source.read()
    if storage == "url":
        with urllib.request.urlopen(location, timeout=_TIMEOUT_SECONDS) as response:
            return response.read()
    if storage == "azure":
        return (
            cluster.blob_service_client.get_blob_client(
                cluster.azure_container_name, location
            )
            .download_blob(**_azure_call_options)
            .readall()
        )
    response = _minio_client(cluster).get_object(cluster.minio_bucket, location)
    try:
        return response.read()
    finally:
        response.close()
        response.release_conn()


class FileTable:
    """A data file written by Spark + pyarrow / Avro, read by a ClickHouse `File`, `S3`,
    `AzureBlobStorage` or `URL` engine table."""

    # No lake behind this table: SparkAndClickHouseCheck then skips the engine-match
    # and snapshot / time-travel branches, which key on the lake format.
    lake_format = None

    def __init__(
        self,
        database_name: str,
        table_name: str,
        columns: dict[str, SparkColumn],
        ch_column_names: set[str],
        deterministic: bool,
        file_format: str,
        path: str,
        compression: str,
        storage: str = "local",
    ):
        self.database_name = database_name
        self.table_name = table_name
        # Columns the data file contains; consumed by LakeDataGenerator._create_random_df,
        # like SparkTable.columns. May diverge from the ClickHouse-declared schema.
        self.columns = columns
        # Columns the ClickHouse table declares (extra file columns are ignored by name,
        # declared-but-missing file columns are filled with defaults on read)
        self.ch_column_names = ch_column_names
        self.deterministic = deterministic
        # "Arrow" (file format, footer at the end), "ArrowStream", "Parquet", "ORC" or "Avro"
        self.file_format = file_format
        # "local", "s3", "azure" or "url", and `path` the location on it from `data_location`
        self.storage = storage
        self.path = path
        # Whole-file wrapper the engine declares or picks from the extension, normalized ("gzip", "zstd", ...)
        self.compression = compression

    def get_clickhouse_path(self) -> str:
        return quote_ch_table_path(self.database_name, self.table_name)

    def get_table_full_path(self) -> str:
        """Spark-side reads go through a session-scoped temp view over the data file."""
        return "dolor_file_view"

    def for_check(self):
        """A copy restricted to the columns present on BOTH sides: comparing an extra file
        column (unknown to ClickHouse) or a skipped one (defaults on the ClickHouse side
        only) would always mismatch."""
        res = copy.copy(self)
        res.columns = {
            k: v for k, v in self.columns.items() if k in self.ch_column_names
        }
        return res


def avro_compatible(dtype, name) -> bool:
    """Avro cannot represent every Spark type or name: names must be identifiers and
    map keys must be strings."""
    if name is not None and not _AVRO_NAME_RE.match(name):
        return False
    if isinstance(
        dtype,
        (
            BooleanType,
            ByteType,
            ShortType,
            IntegerType,
            LongType,
            FloatType,
            DoubleType,
            StringType,
            CharType,
            VarcharType,
            BinaryType,
            DecimalType,
            DateType,
        )
        + _TS_TYPES,
    ):
        return True
    if isinstance(dtype, ArrayType):
        return avro_compatible(dtype.elementType, None)
    if isinstance(dtype, MapType):
        return isinstance(
            dtype.keyType, (StringType, CharType, VarcharType)
        ) and avro_compatible(dtype.valueType, None)
    if isinstance(dtype, StructType):
        return all(avro_compatible(f.dataType, f.name) for f in dtype.fields)
    return False


def _avro_type(dtype, nullable: bool, counter: list):
    """The Avro schema for a Spark type; nullable columns become a union with null."""
    if isinstance(dtype, BooleanType):
        base = "boolean"
    elif isinstance(dtype, (ByteType, ShortType, IntegerType)):
        base = "int"
    elif isinstance(dtype, LongType):
        base = "long"
    elif isinstance(dtype, FloatType):
        base = "float"
    elif isinstance(dtype, DoubleType):
        base = "double"
    elif isinstance(dtype, (StringType, CharType, VarcharType)):
        base = "string"
    elif isinstance(dtype, BinaryType):
        base = "bytes"
    elif isinstance(dtype, DecimalType):
        base = {
            "type": "bytes",
            "logicalType": "decimal",
            "precision": dtype.precision,
            "scale": dtype.scale,
        }
    elif isinstance(dtype, DateType):
        base = {"type": "int", "logicalType": "date"}
    elif isinstance(dtype, _TS_TYPES):
        base = {"type": "long", "logicalType": "timestamp-micros"}
    elif isinstance(dtype, ArrayType):
        base = {
            "type": "array",
            "items": _avro_type(dtype.elementType, dtype.containsNull, counter),
        }
    elif isinstance(dtype, MapType):
        base = {
            "type": "map",
            "values": _avro_type(dtype.valueType, dtype.valueContainsNull, counter),
        }
    elif isinstance(dtype, StructType):
        counter[0] += 1
        base = {
            "type": "record",
            "name": f"r{counter[0]}",
            "fields": [
                {"name": f.name, "type": _avro_type(f.dataType, f.nullable, counter)}
                for f in dtype.fields
            ],
        }
    else:
        raise ValueError(f"Spark type {dtype} is not representable in Avro")
    return ["null", base] if nullable else base


def _avro_value(value, dtype):
    """pyarrow's to_pylist output -> what Avro's DatumWriter expects."""
    if value is None:
        return None
    if isinstance(dtype, MapType):
        return {k: _avro_value(v, dtype.valueType) for k, v in value}
    if isinstance(dtype, ArrayType):
        return [_avro_value(v, dtype.elementType) for v in value]
    if isinstance(dtype, StructType):
        return {
            f.name: _avro_value(value.get(f.name), f.dataType) for f in dtype.fields
        }
    if isinstance(dtype, DecimalType):
        # The Avro writer stores the digits as given, so they must be at the schema's scale
        return value.quantize(
            Decimal(1).scaleb(-dtype.scale), context=Context(prec=dtype.precision)
        )
    if isinstance(dtype, _TS_TYPES) and value.tzinfo is None:
        # timestamp-micros requires an aware datetime
        return value.replace(tzinfo=timezone.utc)
    return value


def _from_avro_value(value, dtype):
    """Avro reader output -> what Spark's createDataFrame accepts."""
    if value is None:
        return None
    if isinstance(dtype, MapType):
        return {k: _from_avro_value(v, dtype.valueType) for k, v in value.items()}
    if isinstance(dtype, ArrayType):
        return [_from_avro_value(v, dtype.elementType) for v in value]
    if isinstance(dtype, StructType):
        return {
            f.name: _from_avro_value(value.get(f.name), f.dataType)
            for f in dtype.fields
        }
    if (
        TimestampNTZType is not None
        and isinstance(dtype, TimestampNTZType)
        and value.tzinfo is not None
    ):
        # NTZ columns want naive datetimes back
        return value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


# The setting that makes each engine read an empty data file as 0 rows
SKIP_EMPTY_FILES_SETTINGS = {
    "local": "engine_file_skip_empty_files",
    "s3": "s3_skip_empty_files",
    "azure": "azure_skip_empty_files",
    "url": "engine_url_skip_empty_files",
}

# The formats `serialize_data_file` writes, in lowercase
DATA_FILE_FORMATS = ("arrow", "arrowstream", "parquet", "orc", "avro")


def serialize_data_file(table: FileTable, arrow_table) -> bytes:
    """The data file of `table` with the rows of `arrow_table`. Format-level compression and
    batching options are randomized to also exercise ClickHouse's compressed and multi-batch
    reading paths."""
    fmt = table.file_format.lower()
    if fmt in ("arrow", "arrowstream"):
        options = pa.ipc.IpcWriteOptions(
            compression=random.choice([None, None, None, "lz4", "zstd"])
        )
        sink = pa.BufferOutputStream()
        if fmt == "arrow":
            writer = pa.ipc.new_file(sink, arrow_table.schema, options=options)
        else:
            writer = pa.ipc.new_stream(sink, arrow_table.schema, options=options)
        try:
            max_chunksize = (
                random.randint(1, 100)
                if arrow_table.num_rows > 0 and random.randint(1, 2) == 1
                else None
            )
            writer.write_table(arrow_table, max_chunksize=max_chunksize)
        finally:
            writer.close()
        payload = sink.getvalue().to_pybytes()
    elif fmt == "parquet":
        sink = pa.BufferOutputStream()
        pa_pq.write_table(
            arrow_table,
            sink,
            compression=random.choice(
                ["none", "snappy", "gzip", "lz4", "zstd", "brotli"]
            ),
            use_dictionary=random.randint(1, 2) == 1,
            row_group_size=(
                random.randint(1, 100)
                if arrow_table.num_rows > 0 and random.randint(1, 2) == 1
                else None
            ),
        )
        payload = sink.getvalue().to_pybytes()
    elif fmt == "orc":
        sink = pa.BufferOutputStream()
        pa_orc.write_table(
            arrow_table,
            sink,
            compression=random.choice(
                ["uncompressed", "snappy", "zlib", "lz4", "zstd"]
            ),
        )
        payload = sink.getvalue().to_pybytes()
    elif fmt == "avro":
        # ClickHouse reads an Avro decimal only into a column of the same precision and scale
        mapper = ClickHouseTypeMapper()
        file_types = {
            c.column_name: mapper.with_clickhouse_decimals(
                c.spark_type, c.clickhouse_type
            )
            for c in table.columns.values()
        }
        counter = [0]
        fields = [
            {
                "name": c.column_name,
                "type": _avro_type(file_types[c.column_name], c.nullable, counter),
            }
            for c in table.columns.values()
        ]
        schema = avro.schema.parse(
            json.dumps({"type": "record", "name": "row", "fields": fields})
        )
        codec = random.choice(_AVRO_CODECS)
        sink = io.BytesIO()
        with DataFileWriter(sink, DatumWriter(), schema, codec=codec) as writer:
            for rec in arrow_table.to_pylist():
                writer.append(
                    {
                        c.column_name: _avro_value(
                            rec.get(c.column_name), file_types[c.column_name]
                        )
                        for c in table.columns.values()
                    }
                )
            writer.flush()
            payload = sink.getvalue()
    else:
        raise ValueError(f"Unsupported file format {table.file_format}")
    return payload


def write_data_file(cluster, table: FileTable, arrow_table) -> None:
    """Write the data file, wrapped with the compression the engine declares."""
    payload = serialize_data_file(table, arrow_table)
    put_data(
        cluster, table.storage, table.path, _compress_bytes(payload, table.compression)
    )
    logger.info(
        f"Wrote {arrow_table.num_rows} rows to {table.get_clickhouse_path()} data file"
        f" ({table.file_format}, {table.compression} compression, {table.storage} storage)"
    )


def read_data_file(cluster, table: FileTable):
    """Read the data file back with a reader independent from ClickHouse: pyarrow for the
    arrow-family formats, the Apache Avro library for Avro. Returns a pyarrow table, or
    a list of records for Avro."""
    fmt = table.file_format.lower()
    payload = _decompress_bytes(
        get_data(cluster, table.storage, table.path), table.compression
    )
    if fmt == "arrow":
        return pa.ipc.open_file(pa.BufferReader(payload)).read_all()
    if fmt == "arrowstream":
        return pa.ipc.open_stream(pa.BufferReader(payload)).read_all()
    if fmt == "parquet":
        return pa_pq.read_table(pa.BufferReader(payload))
    if fmt == "orc":
        return pa_orc.read_table(pa.BufferReader(payload))
    if fmt == "avro":
        with DataFileReader(io.BytesIO(payload), DatumReader()) as reader:
            return list(reader)
    raise ValueError(f"Unsupported file format {table.file_format}")


# Spark's Arrow bridge has no unsigned integer types, so a ClickHouse-written file
# (e.g. after a truncating INSERT) with UInt* columns fails `createDataFrame`. Widen
# each unsigned type to the smallest signed type that holds all its values.
_UNSIGNED_TO_SIGNED = {
    pa.uint8(): pa.int16(),
    pa.uint16(): pa.int32(),
    pa.uint32(): pa.int64(),
    pa.uint64(): pa.decimal128(20, 0),
}

# Spark decimals hold at most 38 digits, the precision the type mapper already declares for a
# ClickHouse `Decimal256` / wide `Decimal(P, S)` column, so narrowing the file's type matches
# the view to it. A value needing more digits raises, and the caller regenerates the file.
_SPARK_MAX_DECIMAL_PRECISION = 38


def _spark_compatible_arrow_type(t):
    for unsigned, signed in _UNSIGNED_TO_SIGNED.items():
        if t.equals(unsigned):
            return signed
    # `arrow.json` (written for JSON columns) stores its own text, so unwrapping it renders the
    # same string on both sides. `arrow.uuid` stores the raw 16 bytes that ClickHouse prints as
    # canonical text and no arrow cast bridges the two, so leave it wrapped: Spark rejects the
    # column and the caller drops it from the comparison rather than comparing it as bytes.
    if isinstance(t, pa.BaseExtensionType):
        if pa.types.is_string(t.storage_type) or pa.types.is_large_string(t.storage_type):
            return _spark_compatible_arrow_type(t.storage_type)
        return t
    if pa.types.is_decimal(t) and t.precision > _SPARK_MAX_DECIMAL_PRECISION:
        return pa.decimal128(
            _SPARK_MAX_DECIMAL_PRECISION, min(_SPARK_MAX_DECIMAL_PRECISION, t.scale)
        )
    # Spark's bridge has no time-of-day type, and the mapper declares `Time`/`Time64` as
    # STRING; the arrow cast renders exactly the text ClickHouse prints for them
    if pa.types.is_time(t):
        return pa.string()
    if pa.types.is_large_list(t):
        return pa.large_list(_spark_compatible_field(t.value_field))
    if pa.types.is_list(t):
        return pa.list_(_spark_compatible_field(t.value_field))
    if pa.types.is_fixed_size_list(t):
        return pa.list_(_spark_compatible_field(t.value_field), t.list_size)
    if pa.types.is_map(t):
        return pa.map_(
            _spark_compatible_arrow_type(t.key_type),
            _spark_compatible_field(t.item_field),
        )
    if pa.types.is_struct(t):
        return pa.struct(
            [_spark_compatible_field(t.field(i)) for i in range(t.num_fields)]
        )
    return t


def _spark_compatible_field(f):
    return f.with_type(_spark_compatible_arrow_type(f.type))


def _spark_can_ingest(t) -> bool:
    """Whether Spark's Arrow bridge accepts the type. This is the same conversion
    `createDataFrame` runs, so a type failing it takes the whole run down rather than the
    single check; the exceptions it raises are pyspark's and pyarrow's, hence the broad catch.
    """
    try:
        to_arrow_type(from_arrow_type(t))
    except Exception:
        return False
    return True


def _to_spark_compatible_arrow(arrow_table):
    """Cast the types Spark's Arrow bridge rejects (unsigned integers, decimals wider than
    38 digits, text-backed extension types, time-of-day), nested ones included. A column it
    still cannot ingest - the union a ClickHouse-written `Variant` becomes, or an `arrow.uuid`
    whose bytes have no textual cast - is replaced with NULLs and its name returned, so the
    row count and every other column stay comparable."""
    unsupported = [
        f.name
        for f in arrow_table.schema
        if not _spark_can_ingest(_spark_compatible_arrow_type(f.type))
    ]
    for name in unsupported:
        arrow_table = arrow_table.set_column(
            arrow_table.schema.get_field_index(name),
            pa.field(name, pa.string()),
            pa.nulls(arrow_table.num_rows, pa.string()),
        )
    new_schema = pa.schema([_spark_compatible_field(f) for f in arrow_table.schema])
    if not new_schema.equals(arrow_table.schema):
        arrow_table = arrow_table.cast(new_schema)
    return arrow_table, unsupported


def _to_spark_column(mapper: ClickHouseTypeMapper, val: dict, is_avro: bool):
    """The Spark column of the ClickHouse column `val` from BuzzHouse, None when Avro cannot hold it."""
    mapper.increment()
    # A table created `AS` a lake table infers `Int64` where BuzzHouse has a wide integer
    mapper.wide_ints_as_decimal = False
    mapper.tuple_unreadable_in_avro = False
    _, nullable, spark_type = mapper.clickhouse_to_spark(
        val["type"], False, ClickHouseMapping.Spark
    )
    # ClickHouse finds the fields of an Avro record by name, so an unnamed tuple cannot be read back,
    # and it does not read an Avro string as an empty tuple
    if is_avro and (
        mapper.tuple_unreadable_in_avro or not avro_compatible(spark_type, val["name"])
    ):
        return None
    return SparkColumn(val["name"], spark_type, nullable, False, val["type"])


class FileHandler:
    """Manages ClickHouse `File` engine tables whose data file is written by Spark + pyarrow."""

    def __init__(self, spark_handler):
        self.logger = logging.getLogger(__name__)
        # Back-reference for Spark sessions and the data generator
        self.spark = spark_handler
        self.file_tables: dict[tuple[str, str], FileTable] = {}
        self.file_lock = threading.Lock()

    def _random_file_df(self, next_session, table: FileTable):
        """Build a random DataFrame for the table, collected to a driver-side pyarrow table."""
        df = self.spark.data_generator._create_random_df(
            next_session, table, random.randint(0, 100)
        )
        return df.toArrow()

    def random_data_file(self, columns: list, file_format: str) -> bytes:
        """A data file in `file_format` with random rows of the ClickHouse `columns`, e.g. the
        payload of one message of a streaming table."""
        mapper = ClickHouseTypeMapper()
        mapper.reset()
        is_avro = file_format.lower() == "avro"
        spark_columns = {}
        for val in columns:
            column = _to_spark_column(mapper, val, is_avro)
            if column is not None:
                spark_columns[val["name"]] = column
        if not spark_columns:
            return b""
        table = FileTable(
            "", "", spark_columns, set(spark_columns), False, file_format, "", "none"
        )
        # No Spark session: one per message would be slow, and no check reads these files back
        arrow_table = self.spark.data_generator.random_arrow_table(table, random.randint(0, 100))
        return serialize_data_file(table, arrow_table)

    def create_table(self, cluster, data) -> bool:
        mapper = ClickHouseTypeMapper()
        columns = {}
        mapper.reset()
        deterministic = data["deterministic"] > 0
        is_avro = data["format"].lower() == "avro"
        ch_column_names = {val["name"] for val in data["columns"]}
        file_columns = list(data["columns"])
        # Like laketables: add extra columns beyond the ClickHouse-declared schema,
        # which ClickHouse ignores by name on read
        if not deterministic and random.randint(1, 11) == 1:
            for i in range(0, random.randint(1, 3)):
                # On a name collision the extra would shadow a declared column with a new
                # type, making the comparison mismatch on ClickHouse's declared type
                if f"cx{i}" in ch_column_names:
                    raise ValueError(f"cx{i} already exists in ClickHouse column names")
                file_columns.append(
                    {
                        "name": f"cx{i}",
                        "type": mapper.generate_random_clickhouse_type(
                            True, True, random.randint(1, 4), 0
                        ),
                    }
                )
        first = True
        for val in file_columns:
            column = _to_spark_column(mapper, val, is_avro)
            if column is None:
                # The engine takes format settings from its CREATE, not from the reading
                # query, so a declared field missing from the Avro file fails every read
                if val["name"] in ch_column_names:
                    raise ValueError(
                        f"Column {val['name']} of {data['database_name']}.{data['table_name']} is not representable in Avro"
                    )
                continue
            # Sometimes skip columns: ClickHouse fills them with defaults on read. Not
            # for Avro, where `input_format_avro_allow_missing_fields` is 0 by default,
            # so a missing field would fail every default ClickHouse read.
            if (
                not first
                and not deterministic
                and not is_avro
                and random.randint(1, 11) == 1
            ):
                continue
            columns[val["name"]] = column
            first = False
        if not columns:
            raise ValueError(
                f"No Avro-compatible columns for {data['database_name']}.{data['table_name']}"
            )
        storage = data.get("storage", "local")
        next_table = FileTable(
            data["database_name"],
            data["table_name"],
            columns,
            ch_column_names,
            deterministic,
            data["format"],
            data_location(cluster, storage, data["path"]),
            resolve_compression(data["path"], data.get("compression", "auto")),
            storage,
        )
        with self.spark.spark_lock:
            next_session = self.spark.get_next_session(
                cluster,
                "file_tables",
                TableStorage.storage_from_str("local"),
                LakeFormat.lakeformat_from_str("iceberg"),
                LakeCatalogs.NoCatalog,
            )
            try:
                write_data_file(
                    cluster, next_table, self._random_file_df(next_session, next_table)
                )
            finally:
                next_session.stop()
        with self.file_lock:
            self.file_tables[(next_table.database_name, next_table.table_name)] = (
                next_table
            )
        return True

    @staticmethod
    def _full_decode_settings(table: FileTable) -> str:
        """Settings for the full-decode query: pin the missing-columns behavior so skipped
        columns survive settings randomization, and rotate between ClickHouse's readers.
        """
        fmt = table.file_format.lower()
        # ClickHouse may have truncated the data file to 0 bytes (e.g. TRUNCATE) between the
        # independent read above and this query; skip empty files to read 0 rows rather than error
        settings = [f"{SKIP_EMPTY_FILES_SETTINGS[table.storage]} = 1"]
        if table.storage != "local":
            # The cached count is valid while `Last-Modified` is the same, which has seconds only
            settings.append("use_cache_for_count_from_files = 0")
        if fmt in ("arrow", "arrowstream"):
            settings.append("input_format_arrow_allow_missing_columns = 1")
        elif fmt == "parquet":
            settings.append("input_format_parquet_allow_missing_columns = 1")
        elif fmt == "orc":
            settings.append("input_format_orc_allow_missing_columns = 1")
        elif fmt == "avro":
            settings.append("input_format_avro_allow_missing_fields = 1")
        return ", ".join(settings)

    def check_table(self, cluster, next_session, table: FileTable) -> bool:
        """Both sides read the same bytes, so this compares ClickHouse's format reader
        against an independent one. The count and value comparison is delegated to
        SparkAndClickHouseCheck, with the file loaded into a temp view standing in for
        the Spark-side table."""
        # Read independently first: if ClickHouse changed the file (INSERT appends to it or
        # overwrites it, TRUNCATE empties or deletes it), this raises and the caller regenerates it
        data_read = read_data_file(cluster, table)
        client = Client(
            host=(
                cluster.instances["node0"].ip_address
                if hasattr(cluster, "instances")
                else "localhost"
            ),
            port=9000,
            command=cluster.client_bin_path,
        )
        # Force a full decode of every column: tablecheck swallows exceptions as a pass,
        # while an error thrown here propagates and fails the external command. Compute the
        # settings once and reuse them for the count/hash comparison below, so a file ClickHouse
        # truncated to 0 bytes is skipped consistently instead of passing here and throwing there.
        decode_settings = self._full_decode_settings(table)
        # An INSERT with `s3_create_new_file_on_insert` (or the Azure and File equivalents)
        # adds a file next to ours that the table reads too, but the temp view does not
        data_file = os.path.basename(table.path).replace("\\", "\\\\").replace("'", "\\'")
        ch_where = f" WHERE _file = '{data_file}'"
        try:
            client.query(
                f"SELECT * FROM {table.get_clickhouse_path()}{ch_where} FORMAT Null"
                f" SETTINGS {decode_settings};"
            )
        except QueryRuntimeException as e:
            # Not for a remote storage that went down after the read above
            if table.storage == "local" or not any(
                f"({code})" in str(e) for code in _STORAGE_UNAVAILABLE_CODES
            ):
                raise
            self.logger.warning(
                f"Skipping the check of {table.get_clickhouse_path()}, its storage is not available: {e}"
            )
            return True
        if isinstance(data_read, list):
            # Avro records: rebuild rows in the declared column order
            # `createDataFrame` rejects char and varchar, as when the rows are inserted
            struct = StructType(
                [
                    StructField(
                        c.column_name,
                        self.spark.data_generator._map_type_to_insert(c.spark_type),
                        c.nullable,
                    )
                    for c in table.columns.values()
                ]
            )
            rows = [
                tuple(
                    _from_avro_value(rec.get(f.name), f.dataType) for f in struct.fields
                )
                for rec in data_read
            ]
            df = next_session.createDataFrame(rows, schema=struct)
            unsupported = []
        else:
            arrow_table, unsupported = _to_spark_compatible_arrow(data_read)
            df = next_session.createDataFrame(arrow_table)
        df.createOrReplaceTempView(table.get_table_full_path())
        # Compare only the columns both sides share, under the same reader settings as the probe
        for_check = table.for_check()
        if unsupported:
            # NULLed out above, so they carry no value to compare
            self.logger.info(
                f"Excluding column(s) {','.join(unsupported)} from the comparison for"
                f" {table.get_clickhouse_path()}: Spark cannot read their type from the data file"
            )
            for_check.columns = {
                k: v for k, v in for_check.columns.items() if k not in unsupported
            }
        return self.spark.table_check.check_table(
            cluster,
            next_session,
            for_check,
            extra_ch_settings=decode_settings,
            ch_where=ch_where,
        )

    def update_or_check_table(self, cluster, next_session, data) -> bool:
        # Hold the lock for the whole operation: concurrent async rewrites of the same
        # file during a check would show up as spurious count/hash mismatches
        with self.file_lock:
            next_table = self.file_tables[(data["catalog_name"], data["table_name"])]
            try:
                return self._update_or_check_table(cluster, next_session, next_table)
            except _STORAGE_UNAVAILABLE_ERRORS as e:
                if next_table.storage == "local":
                    raise
                # Dolor restarts or pauses MinIO, Azurite and nginx on purpose, the next command retries
                self.logger.warning(
                    f"Skipping the update of {next_table.get_clickhouse_path()}, its storage is not available: {e}"
                )
                return True

    def _update_or_check_table(self, cluster, next_session, next_table: FileTable) -> bool:
        try:
            if random.randint(1, 10) < 8:
                # Rewrite the file with fresh random data, replacing it at once
                write_data_file(
                    cluster, next_table, self._random_file_df(next_session, next_table)
                )
                return True
            return self.check_table(cluster, next_session, next_table)
        except _DATA_FILE_ERRORS as e:
            # ClickHouse is allowed to write into the table, and appending to, overwriting,
            # truncating or deleting the data file makes it unreadable: regenerate it instead
            # of reporting a false mismatch
            self.logger.warning(
                f"Data file of {next_table.get_clickhouse_path()} is not readable"
                f" anymore ({e}), regenerating it"
            )
            write_data_file(
                cluster, next_table, self._random_file_df(next_session, next_table)
            )
            return True
