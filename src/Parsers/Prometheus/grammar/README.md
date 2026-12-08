# PromQL Grammar

An ANTLR4 grammar for Prometheus Query Language (PromQL).

[PromQL](https://prometheus.io/docs/prometheus/latest/querying/basics/)

The grammar started as a copy of the one in the repository antlr/grammars-v4:
https://github.com/antlr/grammars-v4/tree/master/promql

It has been maintained here since then and is not kept in sync with that repository.
That repository is a community collection of grammars, not a part of Prometheus, and it does not follow new
Prometheus releases.

## Adding a PromQL function

The lexer has no general rule for a function name: the token `FUNCTION` in `PromQLLexer.g4` is a list of names.
A function that is not in the list is read as a metric name, and its call is a syntax error.
To add a function, add its name to that list and generate the sources again.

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
