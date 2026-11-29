#!/usr/bin/env python3
"""Generate the C++20 named module `clickhouse` (see README.md).

Usage: generate_module.py <source dir> <binary dir> <out dir> <compiler> <plugin> <representative source>

Reads `compile_commands.json` of the binary directory: the module is compiled with the flags of the representative
source (without the flags that import modules), because a module can only be imported with the flags it was built with.

Writes into <out dir>:
  flags.rsp                 - the flags, one per line;
  std.cppm, std.compat.cppm - the modules of libc++;
  clickhouse_headers.h      - includes all public libc++ headers, the headers of `headers.txt` and of `libraries.txt`;
  clickhouse.cppm           - the module interface unit: the headers in the global module fragment, then the exports;
  clickhouse.exports.inc    - `export using` for every entity with external linkage of these headers (not of libc++);
  clickhouse.internal.txt   - the entities with internal linkage, which cannot be exported;
  stubs/files/...           - a stub of each header of the module: its macros and includes, without declarations;
  stubs/include/...         - the first include directory of importers: each spelling of a header of the module
                              includes its stub, so that `#include <...>` of it does not parse it again;
  prelude.h                 - `import clickhouse;`, included in importers with `-include`;
  clickhouse.cppm.d         - the dependency file (all headers of the module).
"""
import json, os, re, shlex, subprocess, sys

source_dir, binary_dir, out_dir, compiler, plugin, representative = sys.argv[1:7]
source_dir = os.path.realpath(source_dir)
binary_dir = os.path.realpath(binary_dir)
out_dir = os.path.realpath(out_dir)
plugin = os.path.realpath(plugin)
here = os.path.dirname(os.path.realpath(__file__))
os.makedirs(out_dir, exist_ok=True)


def fail(message):
    sys.exit(f'generate_module.py: {message}')


# The flags of the representative source.
commands = json.load(open(os.path.join(binary_dir, 'compile_commands.json')))
command = next((c for c in commands if os.path.realpath(c['file']) == os.path.realpath(os.path.join(source_dir, representative))), None)
if command is None:
    fail(f'no compile command for {representative} in compile_commands.json')
args = command['arguments'] if 'arguments' in command else shlex.split(command['command'])
flags = []
i = 1
while i < len(args):
    a = args[i]
    if a in ('-o', '-c', '-MF', '-MT', '-MQ'):
        i += 2
        continue
    if a in ('-include', '-I') and out_dir in args[i + 1]:
        i += 2
        continue
    if (a.startswith('-I') or a.startswith('--include=')) and out_dir in a:
        i += 1
        continue
    if a.startswith('-fmodule-file=') or a in ('-MD', '-MMD') or a == command['file'] or a.endswith(representative):
        i += 1
        continue
    if a == '-fdiagnostics-color=always':
        a = '-fno-color-diagnostics'
    flags.append(a)
    i += 1
# The headers of other libraries in the module need the include directories of their libraries, which the
# representative source may not have: add the include directories of all sources of `src` and `programs`.
def include_dirs(arguments):
    out = []
    for j, a in enumerate(arguments):
        if a in ('-I', '-isystem', '-iquote') and j + 1 < len(arguments):
            out.append(arguments[j + 1])
        elif a.startswith('-I') and len(a) > 2:
            out.append(a[2:])
        elif a.startswith('-isystem') and len(a) > len('-isystem'):
            out.append(a[len('-isystem'):])
    return out


have = set(include_dirs(flags))
for c in commands:
    rel = os.path.relpath(os.path.realpath(c['file']), source_dir)
    if not rel.startswith(('src/', 'programs/')):
        continue
    # The paths of include directories have no spaces, so a plain split is enough (`shlex.split` of all commands is slow).
    for d in include_dirs(c['arguments'] if 'arguments' in c else c['command'].split()):
        d = d if os.path.isabs(d) else os.path.join(c['directory'], d)
        if d not in have and not d.startswith(out_dir):
            have.add(d)
            flags += ['-isystem', d]

# The warnings of these headers are checked in the build of their sources; here the headers of other libraries are
# not always under `-isystem`.
flags.append('-w')


def write_if_changed(path, text):
    """Do not touch outputs that do not change: the build of the modules depends on them."""
    if os.path.exists(path) and open(path).read() == text:
        return
    os.makedirs(os.path.dirname(path), exist_ok=True)
    open(path, 'w').write(text)


write_if_changed(os.path.join(out_dir, 'flags.rsp'), '\n'.join(shlex.quote(f) for f in flags) + '\n')


def run(cmd, **kw):
    r = subprocess.run(cmd, cwd=binary_dir, capture_output=True, text=True, **kw)
    if r.returncode != 0:
        sys.stderr.write(r.stderr[-50000:])
        fail(f'command failed: {shlex.join(cmd[:1])} ... {shlex.join(cmd[-3:])}')
    return r


def read_list(name):
    out = []
    for line in open(os.path.join(here, name)):
        line = line.strip()
        if line and not line.startswith('#'):
            out.append(line)
    return out


# The modules of libc++, as `contrib/llvm-project/libcxx/modules/CMakeLists.txt` generates them.
libcxx_modules = os.path.join(source_dir, 'contrib/llvm-project/libcxx/modules')
libcxx_cmake = open(os.path.join(libcxx_modules, 'CMakeLists.txt')).read()
for module, variable, placeholder in (('std', 'LIBCXX_MODULE_STD_SOURCES', 'LIBCXX_MODULE_STD_INCLUDE_SOURCES'),
                                      ('std.compat', 'LIBCXX_MODULE_STD_COMPAT_SOURCES', 'LIBCXX_MODULE_STD_COMPAT_INCLUDE_SOURCES')):
    m = re.search(r'set\(' + variable + r'\n(.*?)\)', libcxx_cmake, re.S)
    if not m:
        fail(f'no {variable} in {libcxx_modules}/CMakeLists.txt')
    includes = ''.join(f'#include "{libcxx_modules}/{f}"\n' for f in m.group(1).split())
    text = open(os.path.join(libcxx_modules, f'{module}.cppm.in')).read().replace(f'@{placeholder}@', includes)
    write_if_changed(os.path.join(out_dir, f'{module}.cppm'), text)

sys.path.insert(0, os.path.join(source_dir, 'contrib/llvm-project/libcxx/utils'))
from libcxx.header_information import module_headers

libcxx_headers = sorted(str(h) for h in module_headers)
headers = read_list('headers.txt')
libraries = read_list('libraries.txt')

libcxx_text = ''.join(f'#include <{h}>\n' for h in libcxx_headers)
write_if_changed(os.path.join(out_dir, 'libcxx_headers.h'), libcxx_text)
write_if_changed(os.path.join(out_dir, 'clickhouse_headers.h'),
                 libcxx_text + ''.join(f'#include "{source_dir}/{h}"\n' for h in headers) + ''.join(f'#include {h}\n' for h in libraries))


def lib_of(path):
    """The library of a file: its macros go to `macros/<library>.h`."""
    if any(p in path for p in ('/contrib/musl', '/contrib/sysroot', 'kernel-headers', '/lib/clang/')):
        return 'libc'
    path = os.path.realpath(path)
    if path.startswith(binary_dir + '/'):
        parts = os.path.relpath(path, binary_dir).split('/')
    else:
        parts = os.path.relpath(path, source_dir).split('/')
    if parts[0] in ('src', 'programs', 'utils', 'includes') or parts[:2] == ['base', 'base']:
        return 'clickhouse'
    if parts[:2] == ['base', 'poco']:
        return 'poco'
    if parts[0] == 'base' and len(parts) > 1:
        return 'base_' + parts[1].replace('-', '_')
    if parts[0] == 'contrib' and len(parts) > 1:
        if parts[1] == 'llvm-project' and len(parts) > 2:
            return {'libcxx': 'std', 'libcxxabi': 'cxxabi'}.get(parts[2], 'llvm_' + parts[2].replace('-', '_'))
        name = parts[1]
        if name.endswith('-cmake'):
            name = name[:-len('-cmake')]
        return name.replace('-', '_')
    return 'other'


def is_libc(path):
    return lib_of(path) == 'libc'


headers_h = os.path.join(out_dir, 'clickhouse_headers.h')


def search_dirs(arguments):
    """The include directories for `#include "..."` (after the directory of the including file) and `#include <...>`."""
    quote, user, system = [], [], []
    for j, a in enumerate(arguments):
        if a == '-iquote' and j + 1 < len(arguments):
            quote.append(arguments[j + 1])
        elif a == '-I' and j + 1 < len(arguments):
            user.append(arguments[j + 1])
        elif a.startswith('-I') and len(a) > 2:
            user.append(a[2:])
        elif a in ('-isystem', '-idirafter') and j + 1 < len(arguments):
            system.append(arguments[j + 1])
    real = lambda ds: [os.path.realpath(os.path.join(binary_dir, d)) for d in ds]
    return real(quote), real(user + system)


quote_dirs, angle_dirs = search_dirs(flags)


def resolve(spelling, kind, including_file):
    dirs = ([os.path.dirname(including_file)] + quote_dirs if kind == '"' else []) + angle_dirs
    for d in dirs:
        path = os.path.join(d, spelling)
        if os.path.isfile(path):
            return os.path.realpath(path)
    return None


def preprocess(header):
    """Preprocess the header. Returns its dependencies and, for every file, the list of its entries: the
    preprocessor events of each time the file was entered, in order: ('include', file, entry) for every `#include`
    (entry is None for a file that was not entered, because it was included already), ('define', body),
    ('undef', name), ('pragma', text) for `push_macro` and `pop_macro`."""
    deps_file = header + '.d'
    text = run([compiler] + flags + ['-x', 'c++-header', '-E', '-dD', '-dI', '-MD', '-MF', deps_file, header]).stdout
    deps = [os.path.realpath(p) for p in open(deps_file).read().replace('\\\n', ' ').split()[1:]]
    entries = {}
    stack = []  # (file, events of this entry)
    pending = None  # an `#include` directive that the preprocessor may enter next
    line_re = re.compile(r'^# (\d+) "([^"]*)"((?: \d)*)')
    include_re = re.compile(r'^#\s*(include|include_next|import)\s*([<"])([^>"]*)[>"]')

    def flush():
        nonlocal pending
        if pending is not None:
            directive, kind, spelling, (includer, includer_events) = pending
            pending = None
            # Not entered: the file was included already (or it is `#include_next`, which is not resolved here).
            if directive != 'include_next':
                path = resolve(spelling, kind, includer)
                if path:
                    includer_events.append(('include', path, None))

    def add(event):
        flush()
        stack[-1][1].append(event)

    for line in text.split('\n'):
        m = line_re.match(line)
        if m:
            file, line_flags = m.group(2), m.group(3).split()
            if not file.startswith('<'):
                file = os.path.realpath(os.path.join(binary_dir, file))
            if '1' in line_flags:
                pending = None
                entry = []
                if stack:
                    stack[-1][1].append(('include', file, entry))
                entries.setdefault(file, []).append(entry)
                stack.append((file, entry))
            elif '2' in line_flags:
                flush()
                stack.pop()
                if not stack or stack[-1][0] != file:
                    entry = []
                    entries.setdefault(file, []).append(entry)
                    stack.append((file, entry))
            elif not stack:
                entry = []
                entries.setdefault(file, []).append(entry)
                stack.append((file, entry))
            elif stack[-1][0] != file:
                entry = []
                entries.setdefault(file, []).append(entry)
                stack[-1] = (file, entry)
            continue
        if not stack or stack[-1][0].startswith('<'):
            continue
        m = include_re.match(line)
        if m:
            flush()
            pending = (m.group(1), m.group(2), m.group(3), stack[-1])
            continue
        if line.startswith('#define '):
            add(('define', line[len('#define '):]))
        elif line.startswith('#undef '):
            add(('undef', line.split()[1]))
        elif line.startswith('#pragma') and ('push_macro' in line or 'pop_macro' in line):
            add(('pragma', line))
        elif line.strip():
            flush()
    flush()
    return deps, entries


libcxx_closure = set(preprocess(os.path.join(out_dir, 'libcxx_headers.h'))[0])
closure, entries = preprocess(headers_h)


# The exports.
prefix = os.path.join(out_dir, 'clickhouse')
plugin_prefix = os.path.join(out_dir, 'plugin', 'clickhouse')
os.makedirs(os.path.dirname(plugin_prefix), exist_ok=True)
run([compiler] + flags + ['-x', 'c++-header', '-fsyntax-only',
     '-Xclang', '-load', '-Xclang', plugin, '-Xclang', '-add-plugin', '-Xclang', 'ch-exports',
     '-Xclang', '-plugin-arg-ch-exports', '-Xclang', f'out={plugin_prefix}',
     '-Xclang', '-plugin-arg-ch-exports', '-Xclang', 'exclude=/contrib/llvm-project/libcxx/include/',
     '-Xclang', '-plugin-arg-ch-exports', '-Xclang', 'exclude=/lib/clang/',
     headers_h])
for suffix in ('.exports.inc', '.internal.txt', '.directives.txt', '.own.txt'):
    write_if_changed(prefix + suffix, open(plugin_prefix + suffix).read())

# Headers that importers include textually, and whose stubs include them:
# - C library headers and headers of the compiler: their declarations depend on feature test macros of the including
#   file (like `sigsetjmp` with `_GNU_SOURCE`), they have macros that importers must not get unless they include them
#   (like `CR1` of `termios.h`), and intrinsics are `static inline`;
# - headers of other libraries with variables or functions of internal linkage in the global namespace (like the
#   `static inline` functions of OpenSSL that its macros use): they cannot be exported.
# C++ headers cannot be textual: Clang does not merge some of their declarations with those of the module (alias
# templates, exception specifications), so a C++ header with entities of internal linkage that importers use must not
# be in the module.
# Their declarations merge with those of the module.
textual = set()
for line in open(prefix + '.internal.txt'):
    name, file = line.rstrip('\n').rsplit('  // ', 1)
    file = os.path.realpath(os.path.join(binary_dir, file))
    kind, qualified = name.split(' ', 1)
    if kind in ('variable', 'function') and qualified.count('::') == 1 and lib_of(file) != 'clickhouse':
        textual.add(file)
for p in closure:
    if is_libc(p):
        textual.add(p)
# Headers included more than once are often included inside declarations (like `boost/bind/detail/bind_cc.hpp` inside
# `namespace boost`): stubs do not include them but repeat their macros of that inclusion, and importers that include
# them directly get them textually.
repeated = {p for p in closure if len(entries.get(p, [])) > 1 and lib_of(p) != 'std'} - textual
write_if_changed(os.path.join(out_dir, 'textual.txt'), '\n'.join(sorted(textual)) + '\n')
write_if_changed(os.path.join(out_dir, 'repeated.txt'), '\n'.join(sorted(repeated)) + '\n')

# Stubs of the headers of the module, for importers. A stub repeats the macros that its header defines and the
# includes of the header (of stubs, or of the textual headers): an importer gets the same macros as with the header.
stub_dir = os.path.join(out_dir, 'stubs')
by_path_dir = os.path.join(stub_dir, 'files')
include_dir = os.path.join(stub_dir, 'include')
expected = set()


def stub_of(p):
    return os.path.join(by_path_dir, p.lstrip('/'))


def stub_text(events, depth=0):
    text = ''
    for event in events:
        kind = event[0]
        if kind == 'include':
            path, entry = event[1], event[2]
            if path.startswith('<'):
                continue
            if path in textual:
                text += f'#include "{path}"\n'
            elif path in repeated:
                if entry is not None and depth < 100:
                    text += stub_text(entry, depth + 1)
            else:
                text += f'#include "{stub_of(path)}"\n'
        elif kind == 'define':
            text += f'#define {event[1]}\n'
        elif kind == 'undef':
            text += f'#undef {event[1]}\n'
        else:
            text += event[1] + '\n'
    return text


for p in closure:
    if p in textual or p in repeated or p == headers_h:
        continue
    text = '#pragma once\n#pragma clang system_header\n' + stub_text(entries.get(p, [[]])[0])
    expected.add(stub_of(p))
    write_if_changed(stub_of(p), text)


# The directory of stubs by spelling is the first include directory of importers: an `#include <...>` that resolves
# to a header of the module finds its stub. Includes with quotes relative to the including file do not see it.
dirs = angle_dirs
stubs = {}
for p in closure:
    if p in textual or p in repeated or p == headers_h:
        continue
    for d in dirs:
        if p.startswith(d + '/'):
            rel = os.path.relpath(p, d)
            if rel in stubs:
                continue
            # The stub is used only if the spelling resolves to this file.
            first = next((os.path.realpath(os.path.join(e, rel)) for e in dirs if os.path.isfile(os.path.join(e, rel))), None)
            if first == p:
                stubs[rel] = p
for rel, p in stubs.items():
    path = os.path.join(include_dir, rel)
    expected.add(path)
    # Sources that do not import the module (they are compiled with other options) get the header itself.
    write_if_changed(path, f'#ifdef CLICKHOUSE_CXX_MODULES_IMPORTED\n#include "{stub_of(p)}"\n#else\n#include_next <{rel}>\n#endif\n')
# Clang loses the default arguments that a class of the module declares for a member function once the importer
# defines the function out of line (see README.md). The header of the source (`X.h` for `X.cpp`) included textually
# after the import declares them again: `own.h` includes `own/<path of X.h>` if it exists.
# Only headers that declare member functions with default arguments are included, and not those with declarations
# that Clang does not merge (concepts, alias templates, constrained functions): the plugin lists them.
own_dir = os.path.join(stub_dir, 'own')
own_headers = {os.path.realpath(os.path.join(binary_dir, l.strip())) for l in open(prefix + '.own.txt') if l.strip()}
for p in closure:
    if p in own_headers and lib_of(p) == 'clickhouse' and p not in textual and p not in repeated:
        path = os.path.join(own_dir, p.lstrip('/'))
        expected.add(path)
        write_if_changed(path, f'#include "{p}"\n')
for d, _, files in os.walk(stub_dir):
    for f in files:
        if os.path.join(d, f) not in expected:
            os.unlink(os.path.join(d, f))
write_if_changed(os.path.join(out_dir, 'own.h'),
                 '// Generated by cmake/cxx_modules/generate_module.py.\n'
                 '#if defined(CLICKHOUSE_CXX_MODULES_OWN_HEADER) && __has_include(CLICKHOUSE_CXX_MODULES_OWN_HEADER)\n'
                 '#include CLICKHOUSE_CXX_MODULES_OWN_HEADER\n'
                 '#endif\n')
write_if_changed(os.path.join(out_dir, 'prelude.h'),
                 '// Generated by cmake/cxx_modules/generate_module.py.\nimport clickhouse;\n#define CLICKHOUSE_CXX_MODULES_IMPORTED 1\n')

text = 'module;\n'
text += f'#include "{headers_h}"\n'
text += 'export module clickhouse;\n'
text += 'export import std;\n'
text += 'export import std.compat;\n'
text += f'#include "{prefix}.exports.inc"\n'
write_if_changed(prefix + '.cppm', text)

with open(prefix + '.cppm.d', 'w') as f:
    f.write(f'{prefix}.cppm: ' + ' '.join(p.replace(' ', '\\ ') for p in closure) + '\n')

exports = sum(1 for l in open(prefix + '.exports.inc') if l.strip().startswith(('using', 'namespace')))
ours = [l.strip() for l in open(prefix + '.internal.txt') if lib_of(os.path.join(binary_dir, l.rsplit('  // ', 1)[1].strip())) == 'clickhouse']
print(f'Module `clickhouse`: {len(headers)} ClickHouse headers, {len(libraries)} headers of other libraries, '
      f'{len(closure)} files, {exports} exports, {len(stubs)} stubs')
if ours:
    print(f'{len(ours)} entities of ClickHouse headers have internal linkage and are not exported:\n  ' + '\n  '.join(ours[:50]))
