# Iceberg v2 table identity-partitioned by a `uuid` column

Written by `pyiceberg` 0.12.0 with a SQL catalog, with one row `u = '00000000-0000-0000-0000-000000000001', s = 'x'`.
Used by test `06069_uuid2_iceberg_drop_partition_source_type`, which runs `DROP PARTITION` on a copy of it.

```python
import uuid
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, UUIDType, StringType
from pyiceberg.partitioning import PartitionSpec, PartitionField
from pyiceberg.transforms import IdentityTransform

out = "/tmp/ch-iceberg-uuid-partition"
catalog = SqlCatalog("c", uri=f"sqlite:///{out}/cat.db", warehouse=f"file://{out}")
catalog.create_namespace("ns")
schema = Schema(NestedField(1, "u", UUIDType(), required=False), NestedField(2, "s", StringType(), required=False))
spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="u"))
table = catalog.create_table("ns.t", schema=schema, partition_spec=spec, properties={"format-version": "2"})
table.append(pa.table({
    "u": pa.array([uuid.UUID("00000000-0000-0000-0000-000000000001").bytes], type=pa.binary(16)),
    "s": pa.array(["x"]),
}))
```

The files are `ns/t/metadata` and `ns/t/data` of the warehouse.
