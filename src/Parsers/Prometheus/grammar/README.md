# PromQL Grammar

An ANTLR4 grammar for Prometheus Query Language (PromQL).

[PromQL](https://prometheus.io/docs/prometheus/latest/querying/basics/)

The grammar started as a copy of the one in the repository antlr/grammars-v4:
https://github.com/antlr/grammars-v4/tree/master/promql

It has been maintained here since then and is not kept in sync with that repository.
That repository is a community collection of grammars, not a part of Prometheus, and it does not follow new
Prometheus releases.

## Adding a PromQL function

The token `FUNCTION` in `PromQLLexer.g4` is generic: any name matching `[a-z_] [a-z0-9_]*` (case-insensitive
lexing, case-sensitive names) followed by `(` is lexed as a function call, and `makeFunction` in
`PrometheusQueryParsingUtil-antlr.cpp` builds a `Function` node for it. Whether the name is really a
function is checked later, in `PrometheusQueryToSQL::checkFunctionNames`, which throws `UNKNOWN_FUNCTION`
for unknown names; known-but-unimplemented names are listed there as `not_implemented_functions`.
To add a function, add its implementation (and its name predicate) in `src/Storages/TimeSeries/PrometheusQueryToSQL/`
and register it in `checkFunctionNames`; no grammar change or regeneration is needed.

## Generating the sources

The C++ sources in `<ClickHouse source directory>/src/Parsers/Prometheus/grammar/generated/` are produced from
the grammar by `generate.sh`, and they are committed: the build does not run ANTLR.
Run the script after changing the grammar, from the ClickHouse source directory:

```bash
src/Parsers/Prometheus/grammar/generate.sh
```

or from any other directory:

```bash
<ClickHouse source directory>/src/Parsers/Prometheus/grammar/generate.sh --source-dir <ClickHouse source directory>
```

The script generates with the version of ANTLR that the runtime has, because the generated code must match
the runtime. It reads the version from
`<ClickHouse source directory>/contrib/antlr4-cpp-runtime/runtime/Cpp/VERSION`, so after an update of that
submodule it is enough to run the script again. To generate with another version, pass it with `--antlr`:

```bash
src/Parsers/Prometheus/grammar/generate.sh --antlr 4.13.1
```

The existing files are replaced only after the generation succeeded. If anything fails, no file is changed
or deleted. The options and the requirements of the script are in `generate.sh --help`.
