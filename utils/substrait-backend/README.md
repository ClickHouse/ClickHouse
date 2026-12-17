# Backends for `substrait_backend_url`

Two programs that run a Substrait plan sent by ClickHouse. Neither is part of the ClickHouse build.

```
POST /   body = serialized substrait.Plan
200      body = Arrow IPC stream, sent with Content-Length or chunked
500      body = error text
```

Both read Parquet files by path, so they run on the same machine as the server.

## `sirius-backend`

Runs the plan in [Sirius](https://github.com/sirius-db/sirius) on a GPU. Needs CUDA, an installed `libsirius` and the `contrib/boost` and `contrib/nanoarrow` submodules.
It serves one query at a time. The call into Sirius itself has not run yet.

```bash
cmake -S utils/substrait-backend -B build-sirius-backend -DCMAKE_PREFIX_PATH=<sirius prefix>
cmake --build build-sirius-backend
build-sirius-backend/sirius-backend 9431 [sirius.yaml]
```

## `datafusion_backend.py`

Runs the plan in DataFusion on CPU, to test the ClickHouse side without a GPU.

```bash
pip install datafusion pyarrow substrait
python3 utils/substrait-backend/datafusion_backend.py 9431
```

## Use

```sql
SET substrait_backend_url = 'http://127.0.0.1:9431';
```
