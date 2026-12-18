---
description: '快速在文本中查找搜索词。'
keywords: ['全文搜索', '文本索引', '索引', '索引']
sidebarTitle: '使用文本索引进行全文搜索'
slug: /engines/table-engines/mergetree-family/textindexes
title: '使用文本索引进行全文搜索'
doc_type: 'reference'
---

import { BetaBadge } from "/snippets/zh/components/BetaBadge/BetaBadge.jsx";
import { CloudNotSupportedBadge } from "/snippets/zh/components/CloudNotSupportedBadge/CloudNotSupportedBadge.jsx";

文本索引 (也称为[倒排索引](https://en.wikipedia.org/wiki/Inverted_index)) 可在文本数据上实现快速全文搜索。
文本索引存储了从标记到包含该标记的行号的映射。
标记通过称为标记化的过程生成。
例如，ClickHouse 的默认分词器会将英文句子 &quot;The cat likes mice.&quot; 转换为标记 [&quot;The&quot;, &quot;cat&quot;, &quot;likes&quot;, &quot;mice&quot;]。

例如，假设有一张只有一列和三行的表

```result
1: The cat likes mice.
2: Mice are afraid of dogs.
3: I have two dogs and a cat.
```

对应的标记如下：

```result
1: The, cat, likes, mice
2: Mice, are, afraid, of, dogs
3: I, have, two, dogs, and, a, cat
```

我们通常会按不区分大小写的方式进行搜索，因此会先将标记转换为小写：

```result
1: the, cat, likes, mice
2: mice, are, afraid, of, dogs
3: i, have, two, dogs, and, a, cat
```

我们还会移除诸如 &quot;I&quot;、&quot;the&quot; 和 &quot;and&quot; 之类的常见虚词，因为它们几乎出现在每一行中：

```result
1: cat, likes, mice
2: mice, afraid, dogs
3: have, two, dogs, cat
```

从概念上讲，文本索引包含以下信息：

```result
afraid : [2]
cat    : [1, 3]
dogs   : [2, 3]
have   : [3]
likes  : [1]
mice   : [1]
two    : [3]
```

给定一个搜索标记，该索引结构可快速找到所有匹配的行。

## 创建文本索引 {#creating-a-text-index}

文本索引在 ClickHouse 26.2 及更高版本中已正式发布 (GA) 。
在这些版本中，使用文本索引无需配置任何特殊设置。
我们强烈建议在生产环境中使用 ClickHouse &gt;= 26.2 版本。

<Note>
  无论 [compatibility](/zh/reference/settings/session-settings/compatibility#compatibility) 设置如何，任何 ClickHouse &gt;= 26.2 版本都可以使用文本索引。
</Note>

要创建文本索引，请使用以下语法：

```sql title="Query"
CREATE TABLE table
(
    key UInt64,
    str String,
    INDEX text_idx str TYPE text(
                                -- Mandatory parameters:
                                tokenizer = splitByNonAlpha
                                            | splitByString[(S)]
                                            | splitByRegexp(regexp[, match_tokens])
                                            | asciiCJK
                                            | chinese[(granularity)]
                                            | icu(locale)
                                            | japanese
                                            | ngrams[(N)]
                                            | sparseGrams[(min_length[, max_length[, min_cutoff_length]])]
                                            | array
                                            | keyValuePairs
                                -- Optional parameters:
                                [, preprocessor = expression(str)]
                                [, postprocessor = expression(str)]
                                [, support_phrase_search = 0 | 1 ] -- beta
                                -- Optional advanced parameters:
                                [, dictionary_block_size = D]
                                [, dictionary_block_frontcoding_compression = B]
                                [, posting_list_block_size = C]
                                [, posting_list_codec = 'none' | 'bitpacking' | 'pfor' ]
                                [, position_increment_gap = G ] -- beta
                            )
)
ENGINE = MergeTree
ORDER BY key
```

可在以下类型的列上定义文本索引：

* [String](/zh/reference/data-types/string) 和 [FixedString](/zh/reference/data-types/fixedstring)，
* [Array(String)](/zh/reference/data-types/array) 和 [Array(FixedString)](/zh/reference/data-types/array)，
* [Map](/zh/reference/data-types/map)，既可以使用 [`keyValuePairs`](#tokenizer-key-value-pairs) 分词器直接在 `Map` 列上定义，也可以使用 [mapKeys](/zh/reference/functions/regular-functions/tuple-map-functions#mapKeys) 或 [mapValues](/zh/reference/functions/regular-functions/tuple-map-functions#mapValues) 函数仅在 map 的键或值上定义，以及
* [JSON](/zh/reference/data-types/newjson) (通过 [JSONAllPaths](/zh/reference/functions/regular-functions/json-functions#JSONAllPaths) 和 [`JSONAllValues`](/zh/reference/functions/regular-functions/json-functions#JSONAllValues) 函数) 。

同样支持 [Nullable(T)](/zh/reference/data-types/nullable) 和 [LowCardinality()](/zh/reference/data-types/lowcardinality) 类型的列，包括 `Array(Nullable(String or FixedString))`。

或者，要为现有表添加文本索引：

```sql title="Query"
ALTER TABLE table
    ADD INDEX text_idx str TYPE text(
                                -- Mandatory parameters:
                                tokenizer = splitByNonAlpha
                                            | splitByString[(S)]
                                            | splitByRegexp(regexp[, match_tokens])
                                            | asciiCJK
                                            | chinese[(granularity)]
                                            | icu(locale)
                                            | japanese
                                            | ngrams[(N)]
                                            | sparseGrams[(min_length[, max_length[, min_cutoff_length]])]
                                            | array
                                            | keyValuePairs
                                -- Optional parameters:
                                [, preprocessor = expression(str)]
                                [, postprocessor = expression(str)]
                                [, support_phrase_search = 0 | 1 ] -- beta
                                -- Optional advanced parameters:
                                [, dictionary_block_size = D]
                                [, dictionary_block_frontcoding_compression = B]
                                [, posting_list_block_size = C]
                                [, posting_list_codec = 'none' | 'bitpacking' | 'pfor' ]
                                [, position_increment_gap = G ] -- beta
                            )

```

如果你为现有表添加了索引，我们建议为现有表分片物化该索引 (否则，对没有索引的分片进行搜索时，将回退为较慢的穷举扫描) 。

```sql title="Query"
ALTER TABLE table MATERIALIZE INDEX text_idx SETTINGS mutations_sync = 2;
```

如需删除文本索引，请执行

```sql title="Query"
ALTER TABLE table DROP INDEX text_idx;
```

**分词器参数 (必选)&#x20;**。`tokenizer` 参数用于指定所使用的分词器：

* `splitByNonAlpha` 按非 ASCII 字母数字字符拆分字符串 (参见函数 [splitByNonAlpha](/zh/reference/functions/regular-functions/splitting-merging-functions#splitByNonAlpha)) 。
* `splitByString(S)` 按用户定义的分隔符字符串 `S` 拆分字符串 (参见函数 [splitByString](/zh/reference/functions/regular-functions/splitting-merging-functions#splitByString)) 。
  可以通过可选参数指定分隔符，例如 `tokenizer = splitByString([', ', '; ', '\n', '\\'])`。
  请注意，每个分隔符字符串都可以包含多个字符 (如示例中的 `', '`) 。
  如果未显式指定，默认分隔符列表 (例如 `tokenizer = splitByString`) 为单个空格字符 `[' ']`。
* `splitByRegexp(regexp[, match_tokens])` 按用户定义的正则表达式 `regexp` 拆分字符串。
  `regexp` 参数为必需参数，例如 `tokenizer = splitByRegexp('[a-zA-Z]+[0-9]')`。
  可选的 `match_tokens` 参数 (默认为 `false`；也接受 `0`/`1`) 控制 `regexp` 所表示的含义：
  * 当 `match_tokens = false` (默认值) 时，`regexp` 表示分隔符：标记是相邻两次匹配之间的 (非空) 文本片段 (语义与函数 [splitByRegexp](/zh/reference/functions/regular-functions/splitting-merging-functions#splitByRegexp) 相同) 。
  * 当 `match_tokens = true` 时，则直接对 `regexp` 进行匹配：每次匹配最多贡献一个标记 — 即其第一个捕获组，若 `regexp` 没有捕获组则为整个匹配 — 匹配之外的内容都会被丢弃。例如，`tokenizer = splitByRegexp('tag:(\w+)', true)` 会从 `tag:hello tag:world` 中索引 `hello` 和 `world`，并丢弃 `tag:` 前缀。匹配使用 [RE2](https://github.com/google/re2)，即 ClickHouse 中所有基于正则表达式的函数所使用的同一引擎；始终只使用第一个捕获组，因此后续的捕获组仅用于约束匹配内容。未参与匹配或匹配到空字符串的捕获组不会贡献标记，并且扫描始终从整个匹配之后继续，而不是从捕获的 span 之后继续 (因此匹配之间不会重叠) 。
    在 `match_tokens = true` 时，请注意文本搜索函数中的搜索 needle 会使用索引自身的分词器进行分词，因此本身不匹配 `regexp` 的普通字符串 needle 不会产生任何标记，也就不会有任何结果。以数组形式传递给文本搜索函数的 needle 不会被分词，因此推荐与 regexp 分词器搭配使用。
* `asciiCJK` 使用 Unicode 单词边界规则将字符串拆分为标记 (类似于 [Unicode Text Segmentation (UAX #29)](https://unicode.org/reports/tr29/)) 。ASCII 字母数字字符和下划线会与连接符一起组成标记 (字母使用 ASCII `:`，同类字符使用 `.` 和 `'`) 。非 ASCII Unicode 字符 (包括 [CJK](https://en.wikipedia.org/wiki/CJK_characters) 字符) 会成为单字符标记。
* `chinese[(granularity)]` 使用字典和隐马尔可夫模型将中文文本分词 (该算法遵循 [jieba](https://github.com/fxsjy/jieba)；内置字典和模型数据源自 [cppjieba](https://github.com/yanyiwu/cppjieba))。与将每个非 ASCII 字符视为单字符标记的 `asciiCJK` 不同，`chinese` 会将连续的中文字符组合成词语 (例如 `北京大学` 会成为一个标记 `北京大学`，而不是四个单字符标记)。这可为中文文本生成更有意义的标记，并提高搜索质量。对于通用/混合文本，请使用 `asciiCJK`；对于纯中文文本，请使用 `chinese`。可选的 `granularity` 参数可以是 `'coarse_grained'` (未指定时的默认值) 或 `'fine_grained'`。后者还会枚举重叠的子词，例如 `北京邮电大学` 还会生成 `北京`、`邮电`、`大学`。细粒度分词可提高召回率，但会导致索引更大。
  使用 [hasAnyTokens](/zh/reference/functions/regular-functions/string-search-functions#hasAnyTokens) / [hasAllTokens](/zh/reference/functions/regular-functions/string-search-functions#hasAllTokens) 搜索 `chinese` 文本索引 (它们会使用 `chinese` 分词器对 needle 进行分词)，而不要使用 `hasToken` (它只按 ASCII 分隔符拆分)。
* `icu(locale)` 使用 [ICU](https://icu.unicode.org/) 库的 Unicode 词语分割 (UAX #29) 将字符串拆分为单词标记。对于词语之间不使用空格的文字系统 (例如中文、日文、泰文)，ICU 会应用基于字典的分词，因此与 `asciiCJK` 不同，此类文本会被拆分为有意义的多字符词语，而非单个字符。此处的“字典”是指 ICU 为这些文字系统内置的词表 (参见 [`brkitr/dictionaries`](https://github.com/unicode-org/icu/tree/main/icu4c/source/data/brkitr/dictionaries))；ICU 会从这些词语中选择最可能的拆分方式。
  `locale` 是传递给分词器的 ICU 区域设置；分词主要由文字系统和字典驱动，区域设置则选择 ICU 针对该区域的特定调整。这是必需参数，例如 `tokenizer = icu('ja')` 或 `tokenizer = icu('zh')`。
  可用的区域设置可通过 `SELECT * FROM system.collations` 列出。
* `japanese` 使用 [MeCab](https://github.com/taku910/mecab) 形态分析器将日文文本拆分为词语。与会为 CJK 输入生成单字符标记的 `asciiCJK` 不同，此分词器会执行正确的词语分割。它需要一个在运行时从服务器配置加载的字典 (参见 [日语分词器字典](#japanese-tokenizer-dictionary))。
* `ngrams(N)` 将字符串拆分为等长的 `N`-grams (参见函数 [ngrams](/zh/reference/functions/regular-functions/splitting-merging-functions#ngrams)) 。
  可以使用 1 到 8 之间的可选整数参数指定 ngram 长度，例如 `tokenizer = ngrams(3)`。
  如果未显式指定，默认 ngram 大小 (例如 `tokenizer = ngrams`) 为 3。
* `sparseGrams(min_length, max_length, min_cutoff_length)` 将字符串拆分为长度可变的 n-grams，长度至少为 `min_length` 个字符、至多为 `max_length` 个字符 (含边界)  (参见函数 [sparseGrams](/zh/reference/functions/regular-functions/string-functions#sparseGrams)) 。
  除非显式指定，否则 `min_length` 和 `max_length` 默认分别为 3 和 100。
  如果提供了参数 `min_cutoff_length`，则只返回长度大于或等于 `min_cutoff_length` 的 n-grams。
  与 `ngrams(N)` 相比，`sparseGrams` 分词器会生成长度可变的 N-grams，因此能更灵活地表示原始文本。
  例如，`tokenizer = sparseGrams(3, 5, 4)` 会在内部从输入字符串生成 3-、4-、5-grams，但只返回 4- 和 5-grams。
* `array` 不执行分词，也就是说，每行的值都是一个标记 (参见函数 [array](/zh/reference/functions/regular-functions/array-functions#array)) 。为兼容其他系统，`keyword` 可作为 `array` 的别名使用。
* `keyValuePairs` 将 `Map` 列的键值对合并为单个标记。这有助于执行组合的键值查找，例如 `WHERE map['key'] = 'value'`、`WHERE map['key'] IN ('value1', 'value2')` 或 `WHERE mapContainsKeyValue(map, 'key', 'value')` (参见 [`keyValuePairs` 分词器](#tokenizer-key-value-pairs)) 。

所有可用的分词器都列在 [system.tokenizers](/zh/reference/system-tables/tokenizers) 中。

### 日语分词器字典 {#japanese-tokenizer-dictionary}

<CloudNotSupportedBadge />

`japanese` 分词器需要 MeCab 字典，该字典未随 ClickHouse 一同提供。请在服务器配置中指定该字典：

```xml
<tokenizer>
    <japanese>
        <dictionary_location>https://example.com/dictionary.tar.zst</dictionary_location>
        <dictionary_sha>0123...cdef</dictionary_sha>
    </japanese>
</tokenizer>
```

* `dictionary_location` 是已编译 MeCab 字典归档文件的位置。任何官方字典都可用，例如 [IPADIC](https://github.com/taku910/mecab) 或 [UniDic](https://clrd.ninjal.ac.jp/unidic/)。该位置必须以受支持的归档扩展名结尾 (例如 `.tar.gz`、`.tar.zst` 或 `.zip`) — 系统会据此识别归档类型 — 因此不带此类扩展名的 URL (例如 `https://example.com/download`) 会被拒绝。支持的位置：
  * 本地 `file://` 路径；
  * `http(s)://` URL，以普通下载方式拉取 (用于公网或预签名对象) ；
  * 兼容 S3 的对象存储 — AWS S3、GCS、MinIO、本地部署等 (不限于 AWS) — 使用 `s3://`/`gs://`/`oss://` 寻址，或使用完整的 `http(s)://endpoint/bucket/key` URL。对于私有 bucket，请将 S3 凭据作为 `<japanese>` 的子元素提供 (参见下方示例) 。
* `dictionary_sha` 是该归档文件的 SHA-256。加载字典前会进行验证；如果不匹配，则不会加载字典，并会引发错误。

归档文件只会下载并解压一次，然后在本地缓存。由于字典决定文档的分词方式，因此必须在所有副本上配置相同的 `dictionary_sha`。

要从私有的兼容 S3 bucket 中读取，请将 S3 设置作为 `<japanese>` 的子元素添加，与 `dictionary_location` 和 `dictionary_sha` 并列：

```xml
<tokenizer>
    <japanese>
        <dictionary_location>s3://my-bucket/dictionary.tar.zst</dictionary_location>
        <dictionary_sha>0123...cdef</dictionary_sha>
        <access_key_id>...</access_key_id>
        <secret_access_key>...</secret_access_key>
        <region>us-east-1</region>
    </japanese>
</tokenizer>
```

可识别的设置 (`access_key_id`, `secret_access_key`, `region`, `no_sign_request`, `use_environment_credentials`, ...) 与 ClickHouse 中其他位置使用的 S3 身份验证设置相同。这些设置也会使 `http(s)://` URL 通过支持请求签名的 S3 客户端拉取，而非作为普通下载处理。

配置好字典后，即可按如下方式使用 `japanese` 分词器：

```sql title="Query"
CREATE TABLE docs
(
    id UInt64,
    body String,
    INDEX body_idx body TYPE text(tokenizer = 'japanese')
)
ENGINE = MergeTree
ORDER BY id;

INSERT INTO docs VALUES (1, '日本語の形態素解析エンジン'), (2, 'これはテストの文章です');

SELECT id FROM docs WHERE hasAllTokens(body, '形態 解析', 'japanese') ORDER BY id;
```

```text title="Response"
┌─id─┐
│  1 │
└────┘
```

<Note>
  `splitByString` 分词器会按从左到右的顺序应用这些拆分分隔符。
  这可能会导致歧义。
  例如，分隔符字符串 `['%21', '%']` 会将 `%21abc` 分词为 `['abc']`；而如果把两个分隔符字符串的顺序改为 `['%', '%21']`，则会输出 `['21abc']`。
  大多数情况下，你会希望优先匹配更长的分隔符。
  通常可以通过按长度降序传入分隔符字符串来实现。
  如果这些分隔符字符串恰好构成 [prefix code](https://en.wikipedia.org/wiki/Prefix_code)，则可以按任意顺序传入。
</Note>

要了解分词器如何拆分输入字符串，可以使用 [tokens](/zh/reference/functions/regular-functions/splitting-merging-functions#tokens) 和 [tokensForLikePattern](/zh/reference/functions/regular-functions/splitting-merging-functions#tokensForLikePattern) 函数：

示例：

```sql title="Query"
SELECT tokens('abc def', 'ngrams', 3);
```

```result title="Response"
['abc','bc ','c d',' de','def']
```

*处理非 ASCII 输入。*
文本索引可以基于任何语言和字符集的文本数据构建。
对于非 ASCII 文本，建议使用 `asciiCJK` 分词器，因为它能正确处理包括 CJK 字符在内的 Unicode 词边界。
对于不以空白字符分隔词语的语言 (例如中文、日语或泰语) ，`icu(locale)` 分词器会通过 ICU 基于字典的词语分割生成有意义的多字符词标记。
对于日语，`japanese` 分词器 (MeCab) 会将文本分割为词语而非单个字符，通常能提供更好的搜索结果。
对于中文，`chinese` 分词器 (jieba) 会将文本分割为词语而非单个字符，通常能提供更好的搜索结果。

<a id="preprocessor-argument-optional" />**预处理器参数 (可选)&#x20;**。预处理器是指在分词前应用于输入字符串的表达式。

预处理器参数的典型用例包括

1. 转换为小写/大写，或进行大小写折叠以启用不区分大小写的匹配，例如 [lower](/zh/reference/functions/regular-functions/string-functions#lower)、[lowerUTF8](/zh/reference/functions/regular-functions/string-functions#lowerUTF8)、[caseFoldUTF8](/zh/reference/functions/regular-functions/string-functions#caseFoldUTF8)。
2. UTF-8 规范化，例如 [normalizeUTF8NFC](/zh/reference/functions/regular-functions/string-functions#normalizeUTF8NFC)、[normalizeUTF8NFD](/zh/reference/functions/regular-functions/string-functions#normalizeUTF8NFD)、[normalizeUTF8NFKC](/zh/reference/functions/regular-functions/string-functions#normalizeUTF8NFKC)、[normalizeUTF8NFKD](/zh/reference/functions/regular-functions/string-functions#normalizeUTF8NFKD)、[normalizeUTF8NFKCCasefold](/zh/reference/functions/regular-functions/string-functions#normalizeUTF8NFKCCasefold)、[toValidUTF8](/zh/reference/functions/regular-functions/string-functions#toValidUTF8)。
3. 删除或转换不需要的字符或子字符串 (例如重音符号) ，可使用 [extractTextFromHTML](/zh/reference/functions/regular-functions/string-functions#extractTextFromHTML)、[substring](/zh/reference/functions/regular-functions/string-functions#substring)、[idnaEncode](/zh/reference/functions/regular-functions/string-functions#idnaEncode)、[translate](/zh/reference/functions/regular-functions/string-replace-functions#translate)、[removeDiacriticsUTF8](/zh/reference/functions/regular-functions/string-functions#removeDiacriticsUTF8)。

预处理器表达式必须将 [String](/zh/reference/data-types/string) 或 [FixedString](/zh/reference/data-types/fixedstring) 类型的输入值转换为相同类型的值。
如果文本索引是基于 `Nullable(T)` 或 `LowCardinality(T)` 类型的列构建的，那么预处理器表达式应能接受 nullable 或 low-cardinality 值 (即不会抛出异常) 。

示例：

* `INDEX idx col TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(col))`
* `INDEX idx col TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = substringIndex(col, '\n', 1))`
* `INDEX idx col TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(extractTextFromHTML(col)))`
* `INDEX idx col TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = removeDiacriticsUTF8(caseFoldUTF8(col)))`

此外，预处理器表达式只能引用定义文本索引时所基于的列或表达式。

示例：

* `INDEX idx lower(col) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = upper(lower(col)))`
* `INDEX idx lower(col) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = concat(lower(col), lower(col)))`
* 不允许：`INDEX idx lower(col) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = concat(col, col))`

禁止使用非确定性函数。

<Note>
  预处理器原则上等价于用预处理器表达式包装索引列或表达式。
  例如，`INDEX idx col TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(col))` 中的 `lower` 预处理器可以用 `INDEX idx lower(col) TYPE text(tokenizer = 'splitByNonAlpha')` 来模拟。
  后一种形式的缺点是，只有当模拟的预处理器与 WHERE 子句中的过滤条件匹配时，才会应用它。
  例如，`WHERE hasAllTokens(lower(col), [...])` 会匹配，而 `WHERE hasAllTokens(col, [...])` 则不会。
  因此，为了获得最佳用户体验，我们建议使用预处理器表达式。
</Note>

函数 [hasToken](/zh/reference/functions/regular-functions/string-search-functions#hasToken)、[hasAllTokens](/zh/reference/functions/regular-functions/string-search-functions#hasAllTokens)、[hasAnyTokens](/zh/reference/functions/regular-functions/string-search-functions#hasAnyTokens) 和 [hasPhrase](/zh/reference/functions/regular-functions/string-search-functions#hasPhrase) 会先使用预处理器转换搜索词，再对其进行分词。
预处理器是索引定义的一部分，因此无论这些函数在何处求值，它都会生效：无论是在 `WHERE`/`PREWHERE` 过滤器中，还是在 `SELECT` 列表中；并且与是否读取索引无关 (例如 `SETTINGS use_skip_indexes = 0`) 。

例如，

```sql title="Query"
CREATE TABLE table
(
    str String,
    INDEX idx str TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(str))
)
ENGINE = MergeTree
ORDER BY tuple();

SELECT count() FROM table WHERE hasToken(str, 'Foo');
```

等同于：

```sql title="Query"
CREATE TABLE table
(
    str String,
    INDEX idx lower(str) TYPE text(tokenizer = 'splitByNonAlpha')
)
ENGINE = MergeTree
ORDER BY tuple();

SELECT count() FROM table WHERE hasToken(str, lower('Foo'));
```

在这种情况下，预处理器 表达式会逐个转换数组中的元素。

示例：

```sql title="Query"
CREATE TABLE table
(
    arr Array(String),
    INDEX idx arr TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(arr))

    -- This is not legal:
    INDEX idx_illegal arr TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = arraySort(arr))
)
ENGINE = MergeTree
ORDER BY tuple();

SELECT count() FROM tab WHERE hasAllTokens(arr, 'foo');
```

要在针对 [Map](/zh/reference/data-types/map) 类型列构建的文本索引中定义预处理器，用户需要决定索引是基于 map 的键构建，还是基于其值构建。

示例：

```sql title="Query"
CREATE TABLE table
(
    map Map(String, String),
    INDEX idx mapKeys(map)  TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(mapKeys(map)))
)
ENGINE = MergeTree
ORDER BY tuple();

SELECT count() FROM tab WHERE hasAllTokens(mapKeys(map), 'foo');
```

<a id="postprocessor-argument-optional" />**后处理器参数 (可选)**。后处理器是指在分词后应用于每个输出标记的表达式。

与预处理器不同，预处理器会在分词器将整个输入字符串拆分为标记之前对其进行转换，而后处理器则是直接对标记本身逐个进行处理。
因此，那些天然属于标记级别的转换，最适合放在这里完成。

后处理器参数的典型用例包括：

1. **过滤停用词 (极其频繁的标记)**。像 &quot;the&quot;、&quot;a&quot; 和 &quot;is&quot; 这样的常见标记几乎没有搜索相关性，还会使索引膨胀。
   你可以使用后处理器通过将它们转换为空标记来丢弃它们——空标记会被忽略，也就是说，不会被添加到索引中。
   示例：`if(str IN ('the', 'a', 'an', 'of', 'in', 'is', 'it'), '', str)`
2. **移除时间戳**。日志行通常以结构化时间戳开头，或包含结构化时间戳，例如 `2024-01-15T10:23:45`。
   为时间戳标记建立索引会让索引充斥着不具备搜索相关性的字符串。
   有两种互补的方法可用于忽略时间戳：
   * **后处理器方法**：使用 `splitByString` 分词器 (按空白字符拆分) ，这样整个时间戳会成为一个单独的标记，然后使用 `parseDateTimeOrNull` 检测并丢弃它。
     示例：`if(isNull(parseDateTimeOrNull(str, '%Y-%m-%dT%H:%i:%S')), str, '')`
     对于带有时区偏移或秒以下小数部分的时间戳，使用 `parseDateTimeBestEffortOrNull(str)`，无需显式格式字符串。
   * **预处理器方法**：在分词之前，使用正则表达式从完整日志行中去除时间戳。
     示例：`replaceRegexpAll(str, '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2} ', '')`
     这种方式适用于任何分词器，而且效率更高，因为时间戳字符根本不会被分词。
     这两种方法可以结合使用：预处理器去除时间戳，而后处理器对剩余标记进行规范化或过滤 (例如，转为小写 + 去掉像 `ERROR` 或 `INFO` 这样的严重级别词) 。
3. **词干提取**。将每个标记映射为其词干，可以通过匹配共享相同词根的形态变体来提升搜索召回率。
   例如，在英文词干提取中，&quot;running&quot;、&quot;runs&quot; 和 &quot;run&quot; 都会被提取为词干 &quot;run&quot;，因此对这些变体中的任意一个发起查询都能匹配到全部。
   ClickHouse 为多种语言提供了内置的 [stem](/zh/reference/functions/regular-functions/nlp-functions#stem) 函数。
   示例：`stem(str, 'en')`
4. **大小写规范化**。将标记转换为小写或大写，以实现不区分大小写的匹配，例如 [lower](/zh/reference/functions/regular-functions/string-functions#lower)、[lowerUTF8](/zh/reference/functions/regular-functions/string-functions#lowerUTF8)。
   对于大小写转换，我们建议使用预处理器而不是后处理器。
5. **排除过长的标记**。自由文本字段中有时包含没有搜索价值但体积很大的标记，例如 SHA-256 或其他较长的十六进制哈希值。为它们建立索引只会浪费空间，因为它们永远不会成为有用的搜索词。
   无论使用哪种分词器，后处理器都会逐个应用于每个标记，因此文本的其余部分仍可沿用常规的 `splitByNonAlpha` 标记化：只有长度超过阈值的标记才会被转换为空标记。
   示例：`if(length(str) > 32, '', str)` (`length` 按字节计数；如需按字符计数，请使用 `lengthUTF8`)
   请注意，这里过滤的是*标记*，而不是整个值。`splitByNonAlpha` 会按标点符号拆分，因此如果某个值只有连同标点一起计算时才显得很长，那么它并不会产生可供丢弃的长标记：UUID `550e8400-e29b-41d4-a716-446655440000` 会被拆分为标记 `550e8400`、`e29b`、`41d4`、`a716`、`446655440000`，而 base64 数据块会在每个 `+`、`/` 和 `=` 处被拆分成若干片段，每个片段都可能低于阈值。
   要排除此类值，请在标记化之前使用预处理器将其去除，这样文本的其余部分仍会照常进行标记化 (参见下方示例) 。

后处理器表达式将 [String](/zh/reference/data-types/string) 类型的标记转换为相同类型的标记。
此外，后处理器表达式只能引用定义文本索引所基于的列或表达式。
当列的类型为 `Array(String)` 时，后处理器仍会将各个标记作为普通 `String` 值逐一处理。

不允许使用非确定性函数。

后处理器会在构建索引期间应用于每个生成的标记 (对于 `array` 分词器，每个数组元素都是一个标记)。查询时，其行为取决于所使用的函数：

* 对于 `hasToken`、`hasAllTokens`、`hasAnyTokens` 和 `hasPhrase` (使用任意受支持的分词器) ：后处理器会同时作用于被搜索文本的词元和搜索目标，从而实现完全归一化的匹配 (例如不区分大小写的搜索) 。对于 `hasPhrase`，经后处理的标记按紧凑方式排列位置，因此被后处理器删除的标记不会留下位置缺口，phrase 仍可跨过该标记完成匹配——例如，使用会删除 `the` 的停用词后处理器时，`hasPhrase(col, 'see cat')` 可匹配文档 `see the cat`。唯一的例外是在 `splitByRegexp` 索引上使用 `hasPhrase`：该索引不支持后处理器 (此组合会被拒绝并抛出异常) 。
* 对于所有其他函数 (`=`、`IN`、`has`、`hasAny`、`hasAll`、`mapContains*`) ：仅对搜索目标进行后处理，以用于索引提示查找；行级谓词仍与原始列值进行比较。

示例：

* 使用后处理器表达式移除停用词：

```sql
CREATE TABLE table
(
    str String,
    INDEX idx(str) TYPE text(
        tokenizer = 'splitByNonAlpha',
        postprocessor = if(str IN ('the', 'a', 'an', 'of', 'in', 'is', 'it'), '', str)
    )
)
ENGINE = MergeTree
ORDER BY tuple();
```

* 使用后处理表达式移除时间戳：

```sql
-- Log lines: '2024-01-15T10:23:45 ERROR connection failed'
-- The splitByString tokenizer (default: whitespace) keeps the full timestamp as one token.
-- parseDateTimeOrNull detects and drops it; non-timestamp words are kept.
CREATE TABLE logs
(
    id   UInt64,
    line String,
    INDEX idx(line) TYPE text(
        tokenizer    = 'splitByString',
        postprocessor = if(isNull(parseDateTimeOrNull(line, '%Y-%m-%dT%H:%i:%S')), line, '')
    )
)
ENGINE = MergeTree ORDER BY id;

-- Only message-level words are indexed; timestamp tokens are not stored.
SELECT count() FROM logs WHERE hasAllTokens(line, ['ERROR']);       -- fast index lookup
SELECT count() FROM logs WHERE hasAllTokens(line, ['2024-01-15T10:23:45']);  -- returns 0: token was never indexed
```

* 使用预处理表达式移除时间戳：

```sql
-- The preprocessor strips the ISO timestamp prefix before tokenization.
-- Any tokenizer can be used; timestamp characters are never seen by the tokenizer.
CREATE TABLE logs
(
    id   UInt64,
    line String,
    INDEX idx(line) TYPE text(
        tokenizer   = 'splitByNonAlpha',
        preprocessor = replaceRegexpAll(line, '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2} ', '')
    )
)
ENGINE = MergeTree ORDER BY id;
```

* 使用预处理器和后处理器的组合表达式移除时间戳：

```sql
-- Preprocessor strips the timestamp, then lowercases the remainder.
-- Postprocessor drops the severity word (error, info, warn, debug) after tokenization.
-- Result: only substantive message words are stored in the index.
CREATE TABLE logs
(
    id   UInt64,
    line String,
    INDEX idx(line) TYPE text(
        tokenizer    = 'splitByNonAlpha',
        preprocessor = lower(replaceRegexpAll(line, '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2} ', '')),
        postprocessor = if(line IN ('error', 'info', 'warn', 'warning', 'debug', 'critical'), '', line)
    )
)
ENGINE = MergeTree ORDER BY id;

-- Example log line: '2024-01-15T10:23:45 ERROR connection failed'
-- After preprocessor:  'error connection failed'
-- After tokenization:  ['error', 'connection', 'failed']
-- After postprocessor: ['connection', 'failed']   ← 'error' dropped as severity word
SELECT count() FROM logs WHERE hasAllTokens(line, ['connection']);
```

* 使用后处理器表达式对标记进行词干化：

```sql
CREATE TABLE table
(
    str String,
    INDEX idx(str) TYPE text(
        tokenizer = 'splitByNonAlpha',
        postprocessor = stem(str, 'en')
    )
)
ENGINE = MergeTree
ORDER BY tuple();

-- The query token 'running' is stemmed to 'run' before the lookup,
-- matching rows that contain 'run', 'runs', 'ran', 'running', etc.
SELECT count() FROM table WHERE hasAllTokens(str, ['running']);
```

* 使用后处理表达式排除过长的标记：

```sql
-- Long tokens such as SHA-256 or other hex hashes carry no search value but
-- still consume index space. The postprocessor runs per token for any tokenizer,
-- so splitByNonAlpha tokenization is preserved for the rest of the text:
-- 'error:failed' is still indexed as the tokens 'error' and 'failed'.
CREATE TABLE table
(
    str String,
    INDEX idx(str) TYPE text(
        tokenizer = 'splitByNonAlpha',
        postprocessor = if(length(str) > 32, '', str)
    )
)
ENGINE = MergeTree
ORDER BY tuple();
```

* 排除那些仅在计入标点符号后才会成为长标记的值：

```sql
-- splitByNonAlpha splits a hyphenated UUID into five short tokens (and a base64
-- blob at every '+', '/' and '='), so a length filter alone never sees the whole
-- value. The preprocessor removes the whole UUID before tokenization; everything
-- else is still tokenized by splitByNonAlpha.
CREATE TABLE table
(
    str String,
    INDEX idx(str) TYPE text(
        tokenizer = 'splitByNonAlpha',
        preprocessor = replaceRegexpAll(str, '[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}', ' '),
        postprocessor = if(length(str) > 32, '', str)
    )
)
ENGINE = MergeTree
ORDER BY tuple();
```

**函数支持**。

对于会查询文本索引的谓词，在进行粒度级检查之前，会先对搜索值应用预处理器和后处理器，以便索引查找使用与构建索引时存储的相同标记。
对于大多数函数 (`=`, `IN`, `startsWith`, `endsWith`, `LIKE`, `mapContains*`) ，文本索引仅用于跳过无关的数据块；ClickHouse 仍会针对原始列数据，使用原始谓词验证每一条保留下来的行。
对于标记搜索函数 (`hasToken`, `hasAllTokens`, `hasAnyTokens`) ，文本索引是主要的求值路径：ClickHouse 会通过与索引构建时相同的预处理器、分词器和后处理器对 needle 进行归一化，并将这一规范化结果同时用于带索引和不带索引的表分片。使用后处理器时，haystack 标记也会在查询时被归一化 (适用于任何分词器，而不仅仅是 `array`) ，因此比较两侧都会以一致的方式进行转换，结果也不依赖于索引是通过直接读取 (设置 `query_plan_direct_read_from_text_index`) 访问，还是某个分片是否具有 materialized 索引——例如，配合 `lower` 后处理器，可为 `hasAllTokens(col, ['FOO'])` 启用不区分大小写的匹配。
在未使用 `support_phrase_search` 时，`hasPhrase` 仅将索引用作提示，并使用原始谓词验证每一条保留下来的行；后处理器还会以相同方式对短语和 haystack 标记进行归一化，因此结果与读取路径无关，而且被后处理器丢弃的标记也不会破坏短语的相邻关系。在 `support_phrase_search = 1` 时，`hasPhrase` 会使用精确的直接读取 (如果有后处理器，仍会应用) 。此后处理器支持不适用于 `splitByRegexp` 分词器：在结合后处理器的 `splitByRegexp` 索引上使用 `hasPhrase` 会被拒绝 (请参阅下方脚注 ³) 。
被后处理器映射为空字符串的搜索标记会被忽略，也就是视为在搜索短语中不存在。

| 函数                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | 支持预处理器                  | 兼容的分词器⁵                                                                           | 支持后处理器 |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ----------------------- | --------------------------------------------------------------------------------- | ------ |
| `=`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | 是                       | 全部                                                                                | 是      |
| `IN`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | 是                       | 全部                                                                                | 是      |
| [hasToken](/zh/reference/functions/regular-functions/string-search-functions#hasToken)                                                                                                                                                                                                                                                                                                                                                                                                                                            | 是                       | 全部 (专为 `splitByNonAlpha` 设计)                                                      | 是      |
| [hasAnyTokens(col, str)](/zh/reference/functions/regular-functions/string-search-functions#hasAnyTokens)                                                                                                                                                                                                                                                                                                                                                                                                                          | 是                       | 全部                                                                                | 是      |
| [hasAllTokens(col, str)](/zh/reference/functions/regular-functions/string-search-functions#hasAllTokens)                                                                                                                                                                                                                                                                                                                                                                                                                          | 是                       | 全部                                                                                | 是      |
| [hasAnyTokens(col, arr)](/zh/reference/functions/regular-functions/string-search-functions#hasAnyTokens)                                                                                                                                                                                                                                                                                                                                                                                                                          | 否 (数组元素会按原样作为标记)        | 全部                                                                                | 是      |
| [hasAllTokens(col, arr)](/zh/reference/functions/regular-functions/string-search-functions#hasAllTokens)                                                                                                                                                                                                                                                                                                                                                                                                                          | 否 (数组元素会按原样作为标记)        | 全部                                                                                | 是      |
| [hasPhrase](/zh/reference/functions/regular-functions/string-search-functions#hasPhrase)                                                                                                                                                                                                                                                                                                                                                                                                                                          | 是                       | `splitByNonAlpha`, `splitByString`, `splitByRegexp`³, `ngrams`, `asciiCJK`, `icu` | 是³     |
| [startsWith](/zh/reference/functions/regular-functions/string-functions#startsWith)                                                                                                                                                                                                                                                                                                                                                                                                                                               | 是⁴                      | `splitByNonAlpha`, `ngrams`, `sparseGrams`, `asciiCJK`, `array`⁴                  | 是⁴     |
| [endsWith](/zh/reference/functions/regular-functions/string-functions#endsWith)                                                                                                                                                                                                                                                                                                                                                                                                                                                   | 是⁴                      | `splitByNonAlpha`, `ngrams`, `sparseGrams`, `asciiCJK`, `array`⁴                  | 是⁴     |
| [like](/zh/reference/functions/regular-functions/string-search-functions#like)                                                                                                                                                                                                                                                                                                                                                                                                                                                    | 是¹                      | `splitByNonAlpha`, `ngrams`, `sparseGrams`, `asciiCJK`¹                           | 是¹     |
| [match](/zh/reference/functions/regular-functions/string-search-functions#match)                                                                                                                                                                                                                                                                                                                                                                                                                                                  | 是¹                      | `splitByNonAlpha`, `ngrams`, `sparseGrams`, `asciiCJK`¹                           | 是¹     |
| [ilike](/zh/reference/functions/regular-functions/string-search-functions#like)                                                                                                                                                                                                                                                                                                                                                                                                                                                   | 是² (仅限 `lower`/`upper`) | `splitByNonAlpha`, `array`²                                                       | 否²     |
| [position](/zh/reference/functions/regular-functions/string-search-functions#position), [positionUTF8](/zh/reference/functions/regular-functions/string-search-functions#positionUTF8), [countSubstrings](/zh/reference/functions/regular-functions/string-search-functions#countSubstrings) (`> 0`，参见[下文](#functions-example-position))                                                                                                                                                                                                | 仅限 `lower`/`upper`      | `splitByNonAlpha`, `array`                                                        | 是¹     |
| [positionCaseInsensitive](/zh/reference/functions/regular-functions/string-search-functions#positionCaseInsensitive), [positionCaseInsensitiveUTF8](/zh/reference/functions/regular-functions/string-search-functions#positionCaseInsensitiveUTF8), [countSubstringsCaseInsensitive](/zh/reference/functions/regular-functions/string-search-functions#countSubstringsCaseInsensitive), [countSubstringsCaseInsensitiveUTF8](/zh/reference/functions/regular-functions/string-search-functions#countSubstringsCaseInsensitiveUTF8) (`> 0`) | 仅限 `lower`/`upper`²     | `splitByNonAlpha`, `array`²                                                       | 否²     |
| [mapContainsKey](/zh/reference/functions/regular-functions/tuple-map-functions#mapContainsKey)                                                                                                                                                                                                                                                                                                                                                                                                                                    | 是                       | 全部                                                                                | 是      |
| [mapContainsValue](/zh/reference/functions/regular-functions/tuple-map-functions#mapContainsValue)                                                                                                                                                                                                                                                                                                                                                                                                                                | 是                       | 全部                                                                                | 是      |
| [mapContainsKeyLike](/zh/reference/functions/regular-functions/tuple-map-functions#mapContainsKeyLike)                                                                                                                                                                                                                                                                                                                                                                                                                            | 是                       | `splitByNonAlpha`, `ngrams`, `sparseGrams`, `asciiCJK`                            | 是      |
| [mapContainsValueLike](/zh/reference/functions/regular-functions/tuple-map-functions#mapContainsValueLike)                                                                                                                                                                                                                                                                                                                                                                                                                        | 是                       | `splitByNonAlpha`, `ngrams`, `sparseGrams`, `asciiCJK`                            | 是      |
| [has](/zh/reference/functions/regular-functions/array-functions#has)                                                                                                                                                                                                                                                                                                                                                                                                                                                              | 是                       | `array`                                                                           | 是      |
| [hasAny](/zh/reference/functions/regular-functions/array-functions#hasAny)                                                                                                                                                                                                                                                                                                                                                                                                                                                        | 是                       | `array`                                                                           | 是      |
| [hasAll](/zh/reference/functions/regular-functions/array-functions#hasAll)                                                                                                                                                                                                                                                                                                                                                                                                                                                        | 是                       | `array`                                                                           | 是      |

¹ `LIKE` 和 `match` 对所列分词器使用直接读取作为提示，否则会回退到暴力扫描。
对于不带预处理器或后处理器的 `splitByNonAlpha` 和 `array` 分词器，`LIKE` 还支持通过字典扫描进行求值 (通过 `use_text_index_like_evaluation_by_dictionary_scan` 启用) ，参见下文 [LIKE/ILIKE 查询](#like-ilike-queries-perf) 一节。
[`position` 比较](#functions-example-position) 会按 `LIKE '%needle%'` 进行求值，因此同样可以使用该字典扫描，包括使用 `array` 分词器的情况。

² `ILIKE` 仅支持通过字典扫描进行求值 (`use_text_index_like_evaluation_by_dictionary_scan = 1`、`splitByNonAlpha` 或 `array` 分词器) 。
对于字典扫描不支持的模式，不会回退为将索引用作提示：如果该设置被禁用，或分词器不在支持范围内，则 `ILIKE` 不会使用索引。
如果存在预处理器，则必须为 `lower` 或 `upper`；不支持后处理器。
此外，部分 needle 也不符合条件，参见 [LIKE/ILIKE 查询](#like-ilike-queries-perf)。

³ 在 `splitByRegexp` 文本索引上使用 `hasPhrase` **不**支持后处理器：这种组合会被拒绝并抛出异常，因为后处理器的行级重写假定标记是按空白拆分的 `splitByNonAlpha` 风格标记。若不使用后处理器，`hasPhrase` 完全支持 `splitByRegexp`。

⁴ `startsWith` 和 `endsWith` 搜索 needle 中完整的标记，而 needle 开放端的标记是不完整的，因为该处的值仍在延续：`startsWith(col, 'ClickHouse is')` 会搜索标记 `ClickHouse`，而 `startsWith(col, 'ClickHouse')` 则没有可供搜索的完整标记。
后者转而通过字典扫描进行求值 (`use_text_index_like_evaluation_by_dictionary_scan = 1`、`splitByNonAlpha` 或 `array` 分词器、无预处理器或后处理器) ，`col LIKE 'ClickHouse%'` 也会走这条路径，因为 analyzer 阶段的 [optimize&#95;rewrite&#95;like&#95;perfect&#95;affix](/zh/reference/settings/session-settings/optimize-rewrite#optimize_rewrite_like_perfect_affix) 会将其重写为 `startsWith`。
参见 [LIKE/ILIKE 查询](#like-ilike-queries-perf)。

⁵ *兼容的分词器*列不包含 [`keyValuePairs`](#tokenizer-key-value-pairs) 分词器，它是专用于 `Map` 列的分词器。

**短语搜索支持 (可选) **。

<BetaBadge />

参数 `support_phrase_search` (默认值：`0`) 用于控制索引是否存储标记位置。
设置为 `1` 时，索引会额外存储位置数据 (保存在 `.pos` 文件中) ，从而使 [`hasPhrase`](#functions-example-hasphrase) 函数能够通过直接读取实现精确短语匹配。
存储位置会增加索引的磁盘占用和写入成本，因此该功能默认不启用。
使用 `support_phrase_search = 1` 创建索引时，需要启用 MergeTree 设置 `enable_text_index_phrase_search` (默认已启用) 。
将 `support_phrase_search = 0` (默认值) 可保持仅倒排列表存储；未使用此参数创建的文本索引将不包含位置信息。
可以通过表函数 [mergeTreeTextIndex](/zh/reference/functions/table-functions/mergeTreeTextIndex) 的 `positions` 列查看已存储的位置信息。

<details markdown="1">
  <summary>可选高级参数</summary>

  以下高级参数的默认值几乎适用于所有场景。
  我们不建议修改它们。

  可选参数 `dictionary_block_size` (默认值：8192) 指定字典块的大小 (以行为单位) 。

  可选参数 `dictionary_block_frontcoding_compression` (默认值：1) 指定字典块是否使用前缀编码进行压缩。

  可选参数 `posting_list_block_size` (默认值：1048576) 指定倒排列表块的大小 (以行为单位) 。

  可选参数 `posting_list_codec` (默认值：`pfor`) 指定倒排列表使用的编解码器：

  * `none` - 倒排列表存储时不使用额外压缩。
  * `bitpacking` - 先应用[差分 (delta) 编码](https://en.wikipedia.org/wiki/Delta_encoding)，再进行[位打包](https://dev.to/madhav_baby_giraffe/bit-packing-the-secret-to-optimizing-data-storage-and-transmission-m70) (二者都在固定大小的块内进行) 。会降低 SELECT 查询速度，目前不建议使用。
  * `pfor` (不区分大小写，因此也可写作 `PFOR` 或 `PFor`) - 先应用差分 (delta) 编码，再进行 PFor 位打包 (二者都在固定大小的块内进行) 。与 `bitpacking` 类似，但每个块的位宽会按照总体大小最小化的原则选取，无法容纳的值则作为补丁异常单独存储，因此单个较大的间隔不会再撑大整个块。差分值全部相等的块会被折叠为一个常量。

  上述高级参数也可以通过对应的 MergeTree 设置在表级别进行设置：[`text_index_dictionary_block_size`](/zh/reference/settings/merge-tree-settings/text-index#text_index_dictionary_block_size)、[`text_index_dictionary_block_frontcoding_compression`](/zh/reference/settings/merge-tree-settings/text-index#text_index_dictionary_block_frontcoding_compression)、[`text_index_posting_list_block_size`](/zh/reference/settings/merge-tree-settings/text-index#text_index_posting_list_block_size) 和 [`text_index_posting_list_codec`](/zh/reference/settings/merge-tree-settings/text-index#text_index_posting_list_codec)。
  它们适用于该表中所有未显式指定该参数的文本索引。

  这些表级设置的主要用例，是在不删除并重新创建所有表分片上的文本索引的情况下，更改现有表的索引参数。
  更改表级设置后，新参数只会应用于为新分片构建的文本索引；现有分片会保留其当前布局。

  在索引定义中给出的参数优先于表设置，例如：

  ```sql
  CREATE TABLE table(
      s String,
      -- 此索引使用 'bitpacking'，覆盖下面的表级默认值：
      INDEX idx_a s TYPE text(tokenizer = 'splitByNonAlpha', posting_list_codec = 'bitpacking'),
      -- 此索引从表设置继承 'none'：
      INDEX idx_b lower(s) TYPE text(tokenizer = 'splitByNonAlpha'))
  ENGINE = MergeTree()
  ORDER BY tuple()
  SETTINGS text_index_posting_list_codec = 'none';
  ```

  可选参数 `position_increment_gap` (默认值：`63`，取值范围为 `1` 到 `127`) 适用于建立在 `Array` 列上且设置了 `support_phrase_search = 1` 的索引。
  一行中所有元素的标记共用同一个位置序列，该参数用于设置相邻两个元素之间的空闲位置数。
  该间隔可确保 phrase 限定在单个元素内 (这正是 [`hasPhrase`](#functions-example-hasphrase) 的要求) ，从而使该函数可以直接通过读取索引得出结果。
  间隔越大，位置数据占用的空间也越大。
  不含标记的元素 (空字符串、`NULL`) 不会增加间隔。
  phrase 永远不会跨越两个元素，即使使用 `array` 分词器 (每个元素即一个标记) 也是如此。
</details>

*索引粒度。*
文本索引在 ClickHouse 中实现为一种[跳过索引](/zh/reference/engines/table-engines/mergetree-family/mergetree#skip-index-types)。
不过，与其他跳过索引不同，文本索引使用近乎无限的粒度 (1 亿) 。
这一点可以在文本索引的表定义中看到。

示例：

```sql title="Query"
CREATE TABLE table(
    k UInt64,
    s String,
    INDEX idx s TYPE text(tokenizer = ngrams(2)))
ENGINE = MergeTree()
ORDER BY k;

SHOW CREATE TABLE table;
```

```result title="Response"
┌─statement──────────────────────────────────────────────────────────────┐
│ CREATE TABLE default.table                                            ↴│
│↳(                                                                     ↴│
│↳    `k` UInt64,                                                       ↴│
│↳    `s` String,                                                       ↴│
│↳    INDEX idx s TYPE text(tokenizer = ngrams(2)) GRANULARITY 100000000↴│ <-- here
│↳)                                                                     ↴│
│↳ENGINE = MergeTree                                                    ↴│
│↳ORDER BY k                                                            ↴│
│↳SETTINGS index_granularity = 8192                                      │
└────────────────────────────────────────────────────────────────────────┘
```

如此巨大的索引粒度可确保为整个分片创建文本索引。
显式指定的索引粒度会被忽略。

## 使用文本索引 {#using-a-text-index}

在 SELECT 查询中使用文本索引非常直接，因为常见的字符串搜索函数会自动利用该索引。
如果某一列或表分片上没有索引，字符串搜索函数就会回退为低效的穷举扫描。

<Note>
  我们建议使用函数 `hasAnyTokens` 和 `hasAllTokens` 来搜索文本索引，请参见[下文](#functions-example-hasanytokens-hasalltokens)。
  这些函数适用于所有可用的分词器以及所有可能的预处理和后处理表达式。
  由于其他受支持的函数在历史上早于文本索引，因此在很多情况下必须保留其原有行为 (例如不支持预处理或后处理) 。
</Note>

### 支持的函数 {#functions-support}

如果在 `WHERE` 子句或 `PREWHERE` 子句中使用了文本函数，则可以使用文本索引：

```sql
SELECT [...]
FROM [...]
WHERE string_search_function(column_with_text_index)
```

#### `=` {#functions-example-equals}

`=` ([等于](/zh/reference/functions/regular-functions/comparison-functions#equals)) 会完整匹配给定的搜索词。

示例：

```sql
SELECT * from table WHERE str = 'Hello';
```

#### `IN` {#functions-example-in}

`IN` ([in](/zh/reference/functions/regular-functions/in-functions)) 与 `equals` 类似，但会匹配全部搜索词。

示例：

```sql
SELECT * from table WHERE str IN ('Hello', 'World');
```

<Note>
  文本索引不支持 `NOT IN` (`notIn`)。
</Note>

#### `LIKE` 和 `match` {#functions-example-like-match}

<Note>
  目前，只有当索引分词器为 `splitByNonAlpha`、`ngrams` 或 `sparseGrams` 时，这些函数才会使用文本索引进行过滤。
</Note>

<Note>
  文本索引不支持 `NOT LIKE` (`notLike`)。
</Note>

要将 `LIKE` ([like](/zh/reference/functions/regular-functions/string-search-functions#like)) 和 [match](/zh/reference/functions/regular-functions/string-search-functions#match) 函数与文本索引配合使用，ClickHouse 必须能够从搜索词中提取出完整的标记。
对于使用 `ngrams` 分词器的索引，如果通配符之间待搜索字符串的长度等于或大于 ngram 长度，则满足这一条件。

使用 `splitByNonAlpha` 分词器的文本索引示例：

```sql
SELECT count() FROM table WHERE comment LIKE 'support%';
```

示例中的 `support` 可以匹配 `support`、`supports`、`supporting` 等。
这种查询属于子串查询，无法通过 文本索引 来加速。

要让 LIKE 查询利用 文本索引，必须将 LIKE pattern 按如下方式改写：

```sql
SELECT count() FROM table WHERE comment LIKE ' support %'; -- 或 `% support %`
```

`support` 左右两侧的空格可确保该术语能被提取为一个标记。

幸运的是，在一种特殊情况下，ClickHouse 可以利用倒排索引显著加速 LIKE 查询。

详见 [LIKE/ILIKE 性能调优章节](#like-ilike-queries-perf)。

#### `multiSearchAny` and `multiMatchAny` {#functions-example-multisearchany-multimatchany}

[multiSearchAny](/zh/reference/functions/regular-functions/string-search-functions#multiSearchAny) 及其 UTF-8 变体 [multiSearchAnyUTF8](/zh/reference/functions/regular-functions/string-search-functions#multiSearchAnyUTF8) 用于检测多个字面子串中是否有任意一个出现在 haystack 中，而 [multiMatchAny](/zh/reference/functions/regular-functions/string-search-functions#multiMatchAny) 用于检测多个正则表达式中是否有任意一个匹配。
这些函数在与 `LIKE` 和 `match` 相同的条件下使用文本索引 (见上文) ：ClickHouse 必须能够从每个 needle 中提取出完整的标记，并且 needles 列表必须为常量。
如果某个粒度中可能包含任意一个 needle，就会读取该粒度。

对于 `multiMatchAny`，如果某个 pattern 无法归约为对标记的要求 (例如 `.*`，它可以匹配任何文档) ，则无法使用文本索引，查询会退回为全扫描。

与 `LIKE` 和 `match` 一样，子串和正则表达式搜索最适合配合 `ngrams` 和 `sparseGrams` 分词器使用。
这些分词器会为相互重叠的字符 n-gram 建立索引，因此 needle 会被拆分为 n-gram；只要 needle 作为子串出现，这些 n-gram 就会出现在索引中，而不受其是否始于或终于单词中间的影响。
因此，只要 needle 的长度不小于 n-gram 的大小，就可以直接按原样使用。

使用 `ngrams` 分词器的文本索引示例：

```sql
SELECT count() FROM table WHERE multiSearchAny(comment, ['clickhouse', 'support']);
```

相比之下，`splitByNonAlpha` 分词器只为完整的标记 (整个单词) 建立索引。
由于 needle 可能从单词中间开始或结束，ClickHouse 会丢弃每个 needle 的首尾标记，因此索引只能利用完整标记来裁剪粒度。
要让子串和正则表达式搜索在使用 `splitByNonAlpha` 时也能利用索引，请用分隔符字符 (例如空格) 将每个 needle 包裹起来，使其构成一个或多个完整标记。

`splitByNonAlpha` 分词器的 文本索引 示例：

```sql
SELECT count() FROM table WHERE multiSearchAny(comment, [' clickhouse ', ' support ']);
```

在使用 `splitByNonAlpha` 或 `array` 分词器并启用 [use&#95;text&#95;index&#95;like&#95;evaluation&#95;by&#95;dictionary&#95;scan](/zh/reference/settings/session-settings/use-text#use_text_index_like_evaluation_by_dictionary_scan) 时，只包含单个 needle 的 `multiSearchAny` 或 `multiSearchAnyUTF8` 调用 (例如 `multiSearchAny(comment, ['upport'])`) 会通过 [dictionary scan](#like-ilike-queries-perf) 按 `comment LIKE '%upport%'` 求值，因此即使 needle 位于单词内部，也能利用索引。
不区分大小写的变体 `multiSearchAnyCaseInsensitive` 和 `multiSearchAnyCaseInsensitiveUTF8` 只能通过这种方式 (即按 `comment ILIKE '%needle%'`) 使用索引。
包含多个 needle 的调用仍按上文所述方式求值；对于这类调用，不区分大小写的变体和 `array` 分词器都不会使用索引。

#### `startsWith` and `endsWith` {#functions-example-startswith-endswith}

与 `LIKE` 类似，[startsWith](/zh/reference/functions/regular-functions/string-functions#startsWith) 和 [endsWith](/zh/reference/functions/regular-functions/string-functions#endsWith) 函数只有在能够从搜索词中提取出完整标记时，才能使用文本索引。
对于使用 `ngrams` 分词器的索引，如果通配符之间搜索字符串的长度等于或大于 ngram 长度，则满足这一条件。
当文本索引使用后处理器时，如果提取出的提示标记在归一化后仍非空，这些函数仍可在 Hint 模式下使用该索引。如果归一化后所有提示标记都被移除，则该索引不会用于该谓词。

使用 `splitByNonAlpha` 分词器的文本索引示例：

```sql
SELECT count() FROM table WHERE startsWith(comment, 'clickhouse support');
```

在该示例中，只有 `clickhouse` 会被视为一个标记。
`support` 不是标记，因为它可以匹配 `support`、`supports`、`supporting` 等形式。

要查找所有以 `clickhouse supports` 开头的行，请在搜索模式末尾添加一个尾随空格：

```sql
startsWith(comment, 'clickhouse supports ')`
```

同样，`endsWith` 也应在前面加上空格：

```sql
SELECT count() FROM table WHERE endsWith(comment, ' olap engine');
```

#### `position` 和 `countSubstrings` {#functions-example-position}

`position(col, 'value') > 0` ([position](/zh/reference/functions/regular-functions/string-search-functions#position)) 当且仅当 `col LIKE '%value%'` 为 true 时为 true，因此启用设置 `use_text_index_for_substring_search` 后，它会以与该 `LIKE` 查询相同的方式使用文本索引，参见 [LIKE/ILIKE 查询](#like-ilike-queries-perf)。
该设置默认处于禁用状态：当大多数行都有各自独有的标记 (例如唯一 id) 时，扫描字典比直接搜索该列更慢。
这同样适用于 `!= 0`、`>= 1` 以及左右对调的比较形式 (例如 `0 < position(col, 'value')`) ，也适用于 [positionUTF8](/zh/reference/functions/regular-functions/string-search-functions#positionUTF8) 和 [countSubstrings](/zh/reference/functions/regular-functions/string-search-functions#countSubstrings)。
[positionCaseInsensitive](/zh/reference/functions/regular-functions/string-search-functions#positionCaseInsensitive) (别名 `instr`) 、[positionCaseInsensitiveUTF8](/zh/reference/functions/regular-functions/string-search-functions#positionCaseInsensitiveUTF8)、[countSubstringsCaseInsensitive](/zh/reference/functions/regular-functions/string-search-functions#countSubstringsCaseInsensitive) 和 [countSubstringsCaseInsensitiveUTF8](/zh/reference/functions/regular-functions/string-search-functions#countSubstringsCaseInsensitiveUTF8) 会像 `col ILIKE '%value%'` 一样使用索引。
`positionCaseInsensitive` 和 `countSubstringsCaseInsensitive` 仅对 ASCII 字母进行大小写折叠，因此与 `ILIKE` 不同，即使 needle 包含非 ASCII 字符，它们在使用 `array` 分词器时也能使用索引。

以下情况不会使用索引：使用带起始位置参数的调用形式、needle 不是有效的 UTF-8、列为 `Nullable` 列、索引的预处理器不是 `lower` 或 `upper`，或者其分词器不是 `splitByNonAlpha` 或 `array`。
这些函数按字节搜索，而其他分词器会解码 UTF-8，因此在不是有效 UTF-8 的值中可能会遗漏匹配项。

示例：

```sql
SELECT count() FROM table WHERE position(comment, 'clickhouse') > 0 SETTINGS use_text_index_for_substring_search = 1;
```

#### `hasToken` {#functions-example-hastoken}

<Note>
  当在文本索引中使用非 `splitByNonAlpha` 分词器和/或预处理器/后处理器表达式进行查找时，`hasToken` 存在一些陷阱。
  我们建议改用 `hasAnyTokens` 和 `hasAllTokens` 函数。

  不区分大小写的变体 `hasTokenCaseInsensitive` 和 `hasTokenCaseInsensitiveOrNull` 无法识别文本索引——即使在建立了文本索引的列上，它们也始终会执行全行扫描。对于不区分大小写的匹配，请使用 `lower(...)` 预处理器或后处理器，并将其与 `hasToken` / `hasAllTokens` / `hasAnyTokens` 结合使用。
</Note>

函数 [hasToken](/zh/reference/functions/regular-functions/string-search-functions#hasToken) 用于匹配单个给定标记。

与 `hasAnyTokens` 和 `hasAllTokens` 不同，它不会对搜索词进行分词 (即假定输入为单个标记) 。

示例：

```sql
SELECT count() FROM table WHERE hasToken(comment, 'clickhouse');
```

#### `hasAnyTokens` and `hasAllTokens` {#functions-example-hasanytokens-hasalltokens}

函数 [hasAnyTokens](/zh/reference/functions/regular-functions/string-search-functions#hasAnyTokens) 和 [hasAllTokens](/zh/reference/functions/regular-functions/string-search-functions#hasAllTokens) 可匹配给定标记中的任意一个或全部标记。

这两个函数接受的搜索标记既可以是字符串 (将使用与索引列相同的分词器进行分词) ，也可以是由已处理标记组成的数组 (搜索前不会再进行分词) 。
更多信息请参见函数文档。

示例：

```sql
-- 以字符串参数传入搜索标记
SELECT count() FROM table WHERE hasAnyTokens(comment, 'clickhouse olap');
SELECT count() FROM table WHERE hasAllTokens(comment, 'clickhouse olap');

-- 以 Array(String) 传入搜索标记
SELECT count() FROM table WHERE hasAnyTokens(comment, ['clickhouse', 'olap']);
SELECT count() FROM table WHERE hasAllTokens(comment, ['clickhouse', 'olap']);
```

#### `hasPhrase` {#functions-example-hasphrase}

函数 [hasPhrase](/zh/reference/functions/regular-functions/string-search-functions#hasPhrase) 用于按短语匹配：所有标记都必须连续出现，且顺序与搜索字符串中的顺序一致。

不同于 `hasAllTokens` 只要求所有标记出现在任意位置，`hasPhrase` 要求它们按连续序列出现。
搜索短语会使用为索引列配置的同一个分词器进行分词。
当文本索引使用后处理器时，搜索短语在索引查找之前也会先进行归一化。
请注意，该函数要求使用 `splitByNonAlpha`、`splitByString`、`splitByRegexp`、`ngrams`、`asciiCJK` 或 `icu` 分词器之一。

示例：

```sql
-- Matches: 'clickhouse' and 'olap' must appear consecutively in that order
SELECT count() FROM table WHERE hasPhrase(comment, 'clickhouse olap');

-- Does NOT match a row containing 'olap clickhouse' (wrong order)
-- Does NOT match a row containing 'clickhouse fast olap' (non-consecutive)
```

#### `has` {#functions-example-has}

`has` 数组函数 [has](/zh/reference/functions/regular-functions/array-functions#has) 用于匹配字符串数组中的单个标记。

示例：

```sql
SELECT count() FROM table WHERE has(array, 'clickhouse');
```

当第一个参数为常量数组、第二个参数为已建立索引的列时，`has` 会检查该列的值是否等于数组中的某个元素，此时索引的使用方式与 [`IN`](#functions-example-in) 相同。
如果数组中包含 `NULL`，则不会使用索引。

示例：

```sql
SELECT count() FROM table WHERE has(['clickhouse', 'olap'], str);
```

#### `hasAny` 和 `hasAll` {#functions-example-hasany-hasall}

数组函数 [hasAny](/zh/reference/functions/regular-functions/array-functions#hasAny) 和 [hasAll](/zh/reference/functions/regular-functions/array-functions#hasAll) 用于测试已建立索引的数组列是否包含常量 needle 字符串集合中的任意字符串或全部字符串。

示例：

```sql
SELECT count() FROM table WHERE hasAny(tags, ['clickhouse', 'olap']);
SELECT count() FROM table WHERE hasAll(tags, ['clickhouse', 'olap']);
```

#### `arrayJoin` {#functions-example-arrayjoin}

针对被索引数组中单个元素的条件，其使用索引的方式与 `has` 和 `hasAny` 相同：`arrayJoin(tags) = 'clickhouse'` 会像 `has(tags, 'clickhouse')` 一样使用索引，`arrayJoin(tags) IN (set)` 则会像 `hasAny(tags, set)` 一样使用索引。这同样适用于 `GLOBAL IN`、设置了 `transform_null_in = 1` 且集合中不含 `NULL` 的 `IN`，以及 `ARRAY JOIN` 子句。索引仅用于跳过粒度，ClickHouse 仍会逐个元素检查该条件。`LEFT ARRAY JOIN` 同样会使用索引，除非该条件会匹配它为空数组补充的元素 (即空字符串) 。

示例：

```sql
SELECT arrayJoin(tags) AS tag FROM table WHERE tag IN ('clickhouse', 'olap');
```

#### `mapContains` {#functions-example-mapcontains}

函数 [mapContains](/zh/reference/functions/regular-functions/tuple-map-functions#mapContainsKey) (`mapContainsKey` 的别名) 会在 map 的键中，将从搜索字符串中提取出的标记进行匹配。
其行为类似于作用于 `String` 列的 `equals` 函数。
仅当文本索引创建在 `mapKeys(map)` 表达式上时，才会使用该索引。

示例：

```sql
SELECT count() FROM table WHERE mapContainsKey(map, 'clickhouse');
-- 或
SELECT count() FROM table WHERE mapContains(map, 'clickhouse');
```

#### `mapContainsValue` {#functions-example-mapcontainsvalue}

函数 [mapContainsValue](/zh/reference/functions/regular-functions/tuple-map-functions#mapContainsValue) 会在 map 的值中，针对从待搜索字符串中提取出的标记进行匹配。
其行为类似于对 `String` 列使用 `equals` 函数。
只有在 `mapValues(map)` 表达式上创建了文本索引时，才会使用该文本索引。

示例：

```sql
SELECT count() FROM table WHERE mapContainsValue(map, 'clickhouse');
```

#### `mapContainsKeyLike` 和 `mapContainsValueLike` {#functions-example-mapcontainslike}

函数 [mapContainsKeyLike](/zh/reference/functions/regular-functions/tuple-map-functions#mapContainsKeyLike) 和 [mapContainsValueLike](/zh/reference/functions/regular-functions/tuple-map-functions#mapContainsValueLike) 分别对 map 的所有键或值执行模式匹配。

示例：

```sql
SELECT count() FROM table WHERE mapContainsKeyLike(map, '% clickhouse %');
SELECT count() FROM table WHERE mapContainsValueLike(map, '% clickhouse %');
```

#### `operator[]` {#functions-example-access-operator}

访问 [operator[]](/zh/reference/operators/index#access-operators) 可与文本索引配合使用，以过滤键和值。
如果文本索引在 `Map` 列之上使用 [`keyValuePairs`](#tokenizer-key-value-pairs) 分词器，或者构建在 `mapKeys(map)` 或 `mapValues(map)` 索引表达式上，则会使用该文本索引。
在前一种情况下 (`keyValuePairs` 分词器) 可以使用直接读取，否则使用带提示的直接读取。
`keyValuePairs` 索引还可用于处理针对 map 元素的 `IN` 条件，列表中的每个值各执行一次索引查找。

示例：

```sql
SELECT count() FROM table WHERE map['engine'] = 'clickhouse';
SELECT count() FROM table WHERE map['engine'] IN ('clickhouse', 'mergetree');
```

请参见以下示例，了解如何对 `Array(T)` 和 `Map(K, V)` 类型的列使用文本索引。

### 为 Array(String) 列创建索引 {#text-index-example-array}

设想有一个博客平台，作者使用关键词对博客文章进行分类。
我们希望用户能通过搜索或点击 topic 来发现相关内容。

请看下面的表定义：

```sql
CREATE TABLE posts
(
    post_id UInt64,
    title String,
    content String,
    keywords Array(String)
)
ENGINE = MergeTree
ORDER BY (post_id);
```

如果没有文本索引，要查找包含特定关键字 (例如 `clickhouse`) 的帖子，就需要扫描所有条目：

```sql
SELECT count() FROM posts WHERE has(keywords, 'clickhouse'); -- 全表扫描，速度较慢——需检查每篇文章中的每个关键词
```

随着平台规模不断扩大，这种方式会越来越慢，因为查询必须检查每一行中的每个 `keywords` 数组。
为了解决这个性能问题，我们为列 `keywords` 定义一个文本索引：

```sql
ALTER TABLE posts ADD INDEX keywords_idx(keywords) TYPE text(tokenizer = splitByNonAlpha);
ALTER TABLE posts MATERIALIZE INDEX keywords_idx; -- 别忘了为现有数据重建索引
```

### 为 Map 列创建索引 {#text-index-example-map}

在许多可观测性场景中，日志消息会被拆分为 &quot;components&quot;，并按合适的数据类型存储，例如将 timestamp 存储为日期时间，将日志级别存储为枚举等。
指标字段最适合以键值对形式存储。
运维团队需要高效搜索日志，以便进行调试、处理安全事件和监控。

考虑下面这张日志表：

```sql
CREATE TABLE logs
(
    id UInt64,
    timestamp DateTime,
    message String,
    attributes Map(String, String)
)
ENGINE = MergeTree
ORDER BY (timestamp);
```

如果没有文本索引，搜索 [Map](/zh/reference/data-types/map) 数据时需要进行全表扫描：

```sql
-- Finds all logs with rate limiting data:
SELECT * FROM logs WHERE has(mapKeys(attributes), 'rate_limit'); -- slow full-table scan

-- Finds all logs from a specific IP:
SELECT * FROM logs WHERE has(mapValues(attributes), '192.168.1.1'); -- slow full-table scan
```

随着日志量的增长，这些查询会变慢。

解决方案是在 [Map](/zh/reference/data-types/map) 列上创建文本索引。
具体创建哪种索引，取决于你的搜索方式：是将键与其值一起搜索，还是独立搜索键和值。

#### 使用 `keyValuePairs` 分词器进行组合键值查找 {#tokenizer-key-value-pairs}

当需要查找某个特定键是否持有某个特定值时，可直接在 `Map` 列上使用 `keyValuePairs` 分词器：

```sql
ALTER TABLE logs ADD INDEX attributes_kv_idx attributes TYPE text(tokenizer = keyValuePairs);
ALTER TABLE logs MATERIALIZE INDEX attributes_kv_idx;

-- Finds all error logs:
SELECT * FROM logs WHERE attributes['level'] = 'error'; -- fast, answered from the index alone

-- Finds all logs of both severities:
SELECT * FROM logs WHERE attributes['level'] IN ('error', 'warning'); -- one index lookup per value

-- The same as the first query, but considering every entry of a repeated key:
SELECT * FROM logs WHERE mapContainsKeyValue(attributes, 'level', 'error');
```

该分词器会将一行中的每个 `(key, value)` 对合并为一个标记，因此索引能够知道哪个值属于哪个键。
下文介绍的 `mapKeys` 和 `mapValues` 索引无法回答这类查询，因为它们分别独立地对键和值建立索引：它们只能判断某一行的某个属性取值为 `error`，却无法判断该属性就是 `level`。

键值对以标记 `key ‖ value ‖ length(key)` 的形式存储。
末尾的长度使键与值之间的边界不存在歧义，因此两者都可以包含任意字节：与使用 `key=value` 这类分隔符拼接不同，即使键或值本身包含该分隔符，也不会产生误匹配。
表函数 [mergeTreeTextIndex](/zh/reference/functions/table-functions/mergeTreeTextIndex) 会在 `token_key` 和 `token_value` 列中返回每个标记解码后的各个组成部分。

适用以下限制：

* 索引必须创建在键和值类型为 `String` 或 `LowCardinality(String)` 的 `Map` 上。
  `FixedString` 会被拒绝，因为列中存储了填充字节而待搜索的常量没有，这会导致静默漏掉部分行。
  `Nullable` 会被拒绝，因为其编码无法区分空值与 `NULL`。
* 建表时会拒绝 `preprocessor`、`postprocessor` 和 `support_phrase_search` 这几个参数。
* 目前仅有针对 map 元素的 `=` 和 `IN` 以及 `mapContainsKeyValue` 能借助索引来回答。
  其他 map 搜索，如 `mapContainsKey`、`mapContainsValue` 以及它们的 `*Like` 变体，都会回退为穷举扫描。
  类型为 `FixedString` 的 needle 同样如此，因为索引不存储其填充字节。
* `map['key'] IN (...)` 仅在单独比较 map 元素时才会使用索引：`(map['key'], id) IN (('error', 1))` 会回退为穷举扫描，因为标记并集无法判断某一行是否也匹配了同一集合元素中的其他元组分量。
  来自子查询的集合可用于跳过粒度，但不能用于直接读取。
  来自 `ENGINE = Set` 表的集合则完全不会被使用，因为在查询运行期间，对该表的并发 `INSERT` 会改变该集合。
* 当键不存在时，`map['key']` 返回值类型的默认值，因此对于不包含该键、从而没有对应标记的行，`map['key'] = ''` 同样成立。
  此类谓词会回退为穷举扫描，包含空字符串的 `IN` 列表也是如此。
  而 `mapContainsKeyValue(map, 'key', '')` 可以借助索引来回答，因为它仅对包含空值条目的行成立。
* 如果某一行中同一个键出现多次，`map['key']` 取其首次出现处的值，索引也会匹配该次出现。
  而 `mapContainsKeyValue` 会考察每一个条目，因此 `mapContainsKeyValue(map('k', 'v1', 'k', 'v2'), 'k', 'v2')` 成立，而 `map('k', 'v1', 'k', 'v2')['k'] = 'v2'` 不成立。

#### 使用 `mapKeys` 和 `mapValues` 进行键和值搜索 {#text-index-map-keys-and-values}

当你需要按字段名或属性类型查找日志时，可使用 [mapKeys](/zh/reference/functions/regular-functions/tuple-map-functions#mapKeys) 创建文本索引：

```sql
ALTER TABLE logs ADD INDEX attributes_keys_idx mapKeys(attributes) TYPE text(tokenizer = array);
ALTER TABLE logs MATERIALIZE INDEX attributes_keys_idx;
```

当你需要在属性的实际值中搜索时，可使用 [mapValues](/zh/reference/functions/regular-functions/tuple-map-functions#mapValues) 创建文本索引：

```sql
ALTER TABLE logs ADD INDEX attributes_vals_idx mapValues(attributes) TYPE text(tokenizer = array);
ALTER TABLE logs MATERIALIZE INDEX attributes_vals_idx;
```

查询示例：

```sql
-- Find all rate-limited requests:
SELECT * FROM logs WHERE mapContainsKey(attributes, 'rate_limit'); -- fast

-- Finds all logs from a specific IP:
SELECT * FROM logs WHERE has(mapValues(attributes), '192.168.1.1'); -- fast

-- Finds all logs where any attribute includes an error:
SELECT * FROM logs WHERE mapContainsValueLike(attributes, '% error %'); -- fast
```

### 为 JSON 列建立索引 {#text-index-example-json}

文本索引可通过以下三种方式用于 `JSON` 列：

1. **特定子列上的索引** — 在已知的 JSON 路径上创建文本索引，就像对普通列那样。这会对该路径上的*值*建立索引。
2. **基于路径的索引，使用 [JSONAllPaths](/zh/reference/functions/regular-functions/json-functions#JSONAllPaths)** — 对每个粒度中存在的*所有路径*建立索引，以跳过不可能包含所查询路径的粒度。类似于 `Map` 列。
3. **基于值的索引，使用 [JSONAllValues](/zh/reference/functions/regular-functions/json-functions#JSONAllValues)** — 对所有 JSON 路径中的*所有值*建立索引，从而通过单个索引加速对任何 JSON 子列的全文搜索。

#### 特定子列上的索引 {#json-indexes-on-subcolumns}

你可以像对普通列一样，使用相同的语法在任何 JSON 子列上创建跳过索引。

在索引表达式中引用 JSON 子列有两种方式：

* 在 JSON type hint 中声明的 **类型化路径** —— 可直接通过名称访问：`json.a`。
* 带显式 cast 的 **动态路径** —— 使用 `::` cast 语法：`json.b::String`。

示例索引定义：

```sql title="Query"
CREATE TABLE sensor_data
(
    data JSON(sensor_id String),
    INDEX idx_sensor data.sensor_id TYPE text(tokenizer = splitByNonAlpha),
    INDEX idx_location data.location::String TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS index_granularity = 1;

INSERT INTO sensor_data SELECT toJSONString(map('sensor_id', 'id_' || number , 'location', 'room_' || toString(number))) FROM numbers(4);
INSERT INTO sensor_data SELECT toJSONString(map('sensor_id', 'id_' || number, 'location', 'room_' || toString(number))) FROM numbers(4, 4);
```

示例查询：

```sql title="Query"
EXPLAIN indexes = 1 SELECT * FROM sensor_data WHERE data.sensor_id = 'id_5';
```

```text title="Response"
...
    Indexes:
      Skip
        Name: idx_sensor
        Description: text
        Condition: (mode: All; tokens: ["5", "id"])
        Parts: 1/2
        Granules: 1/8
```

示例查询：

```sql title="Query"
EXPLAIN indexes = 1 SELECT * FROM sensor_data WHERE data.location::String = 'room_5';
```

```text title="Response"
...
    Indexes:
      Skip
        Name: idx_location
        Description: text
        Condition: (mode: All; tokens: ["5", "room"])
        Parts: 1/2
        Granules: 1/8
```

#### 使用 JSONAllPaths 的基于路径的索引 {#json-indexes-jsonallpaths}

与 `Map` 列类似，可借助 [`JSONAllPaths`](/zh/reference/functions/regular-functions/json-functions#JSONAllPaths) 在 [JSON](/zh/reference/data-types/newjson) 列上创建文本索引。
该索引会存储每个粒度中包含的 JSON 路径集合，并据此跳过不包含查询路径的粒度。

示例索引定义：

```sql title="Query"
CREATE TABLE events
(
    data JSON,
    INDEX idx JSONAllPaths(data) TYPE text(tokenizer = array)
)
ENGINE = MergeTree
ORDER BY tuple();

INSERT INTO events VALUES ('{"user": {"name": "Alice"}, "action": "login"}');
INSERT INTO events VALUES ('{"metric": {"cpu": 0.95}, "host": "srv1"}');
```

你可以使用 `EXPLAIN indexes = 1` 来验证跳过索引是否已生效。
当某个路径只存在于一个分片中时，索引会跳过另一个分片。

示例：

```sql title="Query"
EXPLAIN indexes = 1 SELECT * FROM events WHERE data.user.name = 'Alice';
```

```text title="Response"
...
    Indexes:
      Skip
        Name: idx
        Description: text
        Condition: (mode: All; tokens: ["user.name"])
        Parts: 1/2
        Granules: 1/2
```

当某个路径在任何分片中都不存在时，将跳过所有分片和粒度。

示例：

```sql title="Query"
EXPLAIN indexes = 1 SELECT * FROM events WHERE data.nonexistent = 1;
```

```text title="Response"
...
    Indexes:
      Skip
        Name: idx
        Description: text
        Condition: (mode: All; tokens: ["nonexistent"])
        Parts: 0/2
        Granules: 0/2
```

`IS NOT NULL` 也会使用索引——它会跳过不存在该 path 的粒度 (因为其值将为 `NULL`) ：

示例：

```sql title="Query"
EXPLAIN indexes = 1 SELECT * FROM events WHERE data.user.name IS NOT NULL;
```

```text title="Response"
...
    Indexes:
      Skip
        Name: idx
        Description: text
        Condition: (mode: All; tokens: ["user.name"])
        Parts: 1/2
        Granules: 1/2
```

#### 使用 JSONAllValues 的基于值的索引 {#json-indexes-jsonallvalues}

可以通过函数 [`JSONAllValues`](/zh/reference/functions/regular-functions/json-functions#JSONAllValues) 在 [JSON](/zh/reference/data-types/newjson) 列上使用文本索引，以加速搜索。

`JSONAllValues` 会以 `Array(String)` 的形式返回 JSON 列中的所有值。
非字符串数据类型的值 (例如整数和数组) 会被转换为对应的文本表示。
使用 `JSONAllValues` 构建的文本索引会为每一行中所有 JSON 路径上的这些文本表示建立索引。
这样，该索引就可以加速对单个 JSON 子列进行过滤的查询。
当查询针对某个特定子列进行过滤时 (例如 `data.user_name = 'alice'`) ，文本索引可以快速跳过那些在任意 JSON 值中都不包含搜索标记的行 (以及粒度) 。

<Note>
  当不同的 JSON 路径包含相同的标记时，该索引可能会产生误报。
  例如，如果第 1 行为 `{"a": "hello", "b": "world"}`，而查询搜索 `data.a = 'world'`，文本索引无法区分 `world` 属于路径 `b`，而不是 `a`。
  在这种情况下，索引不会跳过该行，最终仍会由实际列数据上的过滤条件进行判断。
  这种行为与其他文本索引的用法相同，即索引充当快速预过滤器。
</Note>

##### 创建索引 {#json-all-values-creating-the-index}

索引定义示例：

```sql
CREATE TABLE events
(
    id UInt64,
    data JSON,
    INDEX json_idx JSONAllValues(data) TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree
ORDER BY id;
```

##### 支持的查询模式 {#json-all-values-supported-query-patterns}

索引创建后，它可以像加速 `String` 列查询一样，使用相同的函数来加速 JSON 子列查询；对于所有列，则可使用 `equals` 函数。

子列访问：

```sql
SELECT * FROM events WHERE data.user_name = 'alice';
SELECT * FROM events WHERE data.message LIKE '% error %';
SELECT * FROM events WHERE startsWith(data.status, 'fail');
SELECT * FROM events WHERE hasToken(data.title, 'clickhouse');
```

通过显式 `CAST` 访问子列：

```sql
SELECT * FROM events WHERE hasAllTokens(data.message::String, 'connection timeout');
SELECT * FROM events WHERE data.status_code::UInt64 = 404;
SELECT * FROM events WHERE has(data.tags::Array(String), 'bug')
```

`IN` 运算符：

```sql
SELECT * FROM events WHERE data.level IN ('error', 'critical');
```

### 短语搜索 {#text-index-phrase-search}

例如，普通的文本索引搜索

```sql
SELECT *
FROM tab
WHERE hasAllTokens(col, 'weather in Tokyo')
```

匹配所有以任意顺序包含给定标记的行。
在此示例中，行 `While she stayed in Tokyo, the weather was great.` 符合该过滤器。

相比之下，短语搜索是指按给定顺序匹配这些标记。
例如，

```sql
SELECT *
FROM tab
WHERE hasPhrase(col, 'weather in Tokyo')
```

匹配任何包含标记序列 `weather in Tokyo` 的行，例如 `How is the weather in Tokyo?`？

文本索引通过对短语中所有标记的倒排列表求交来确定候选粒度，从而加速短语搜索。
在这些粒度内，ClickHouse 随后会验证这些标记是否确实彼此相邻。
这一过程开销相对较高，也比常规文本搜索查询更慢。
要加快短语搜索查询，请在文本索引中启用位置存储 (参见上文的 `Optional parameters`) 。

`hasPhrase` 可与分词器 `splitByNonAlpha`、`splitByString`、`splitByRegexp`、`ngrams`、`asciiCJK` 和 `icu` 搭配使用。
给定的短语字符串会使用该索引的分词器进行分词。
短语中的分隔符字符会被忽略：`hasPhrase(text, 'quick+brown')` 等同于 `hasPhrase(text, 'quick brown')`，前提是使用 `splitByNonAlpha` 作为分词器。

#### 示例 {#text-index-phrase-search-example}

```sql
CREATE TABLE tab (
    id UInt32,
    text String,
    INDEX idx text TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree
ORDER BY id;

INSERT INTO tab VALUES
    (1, 'weather in New York'),
    (2, 'New weather in York'),
    (3, 'weather in New Orleans');
```

```sql title="Query"
SELECT id, text FROM tab WHERE hasPhrase(text, 'weather in New York');
```

```result title="Response"
   ┌─id─┬─text────────────────┐
1. │  1 │ weather in New York │
   └────┴─────────────────────┘
```

第 2 行 (`'New weather in York'`) 不匹配，因为标记顺序不正确。
第 3 行 (`'weather in New Orleans'`) 不匹配，因为其中不包含标记 `'York'`。

## 性能调优 {#performance-tuning}

### 直接读取 {#direct-read}

某些类型的文本查询可通过一种称为 &quot;直接读取&quot; 的优化显著提速。

示例：

```sql
SELECT column_a, column_b, ...
FROM [...]
WHERE string_search_function(column_with_text_index)
```

直接读取优化仅通过文本索引 (即文本索引查找) 来响应查询，而无需访问底层文本列。
文本索引查找读取的数据量相对较少，因此比 ClickHouse 中常规的跳过索引快得多 (后者会先执行跳过索引查找，然后加载并过滤剩余粒度) 。

直接读取由两个设置控制：

* 设置 [query&#95;plan&#95;direct&#95;read&#95;from&#95;text&#95;index](/zh/reference/settings/session-settings/query-plan#query_plan_direct_read_from_text_index) (默认值为 true) ，用于指定是否通常启用直接读取。
* 在 ClickHouse 版本 &lt; 26.4 中，设置 [use&#95;skip&#95;indexes&#95;on&#95;data&#95;read](/zh/reference/settings/session-settings/use-skip-indexes#use_skip_indexes_on_data_read) 是直接读取的前置条件。

**支持的函数**

直接读取优化支持 `hasToken`、`hasAllTokens` 和 `hasAnyTokens` 函数。
如果文本索引是使用 `array` 分词器定义的，则直接读取还支持 `equals`、`IN`、`has`、`hasAny`、`hasAll`、`mapContainsKey` 和 `mapContainsValue` 函数；对于 `IN`，左侧必须是被索引的列本身 (不能是元组，也不能是 `Nullable`) ，且集合必须是常量值列表；对于 `has(['value1', 'value2'], column)`，第二个参数必须是被索引的列本身 (不能是 `FixedString`) 。
如果文本索引是使用 `keyValuePairs` 分词器定义的，则直接读取支持针对 map 元素的 `equals`、`IN` 以及带常量数组的 `has` (`map['key'] = 'value'`、`map['key'] IN ('value1', 'value2')`、`has(['value1', 'value2'], map['key'])`) ，以及 `mapContainsKeyValue`；对于 `IN`，集合必须是常量值列表。
这些函数也可以通过 `AND`、`OR` 和 `NOT` 运算符进行组合。
`WHERE` 或 `PREWHERE` 子句中也可以包含额外的非文本搜索函数过滤器 (针对文本列或其他列) ——在这种情况下，仍会使用直接读取优化，但效果会打一些折扣 (它仅适用于受支持的文本搜索函数) 。

要确认某个查询是否使用了直接读取，请使用 `EXPLAIN PLAN actions = 1` 运行该查询。
例如，一个禁用了直接读取的查询

```sql
EXPLAIN PLAN actions = 1
SELECT count()
FROM table
WHERE hasToken(col, 'some_token')
SETTINGS query_plan_direct_read_from_text_index = 0, -- disable direct read
```

返回

```text
[...]
Filter ((WHERE + Change column names to column identifiers))
Filter column: hasToken(__table1.col, 'some_token'_String) (removed)
Actions: INPUT : 0 -> col String : 0
         COLUMN Const(String) -> 'some_token'_String String : 1
         FUNCTION hasToken(col :: 0, 'some_token'_String :: 1) -> hasToken(__table1.col, 'some_token'_String) UInt8 : 2
[...]
```

而同一查询在设置 `query_plan_direct_read_from_text_index = 1` 的情况下运行时

```sql
EXPLAIN PLAN actions = 1
SELECT count()
FROM table
WHERE hasToken(col, 'some_token')
SETTINGS query_plan_direct_read_from_text_index = 1, -- enable direct read
```

返回

```text
[...]
Expression (Before GROUP BY)
Positions:
  Filter
  Filter column: __text_index_idx_hasToken_94cc2a813036b453d84b6fb344a63ad3 (removed)
  Actions: INPUT :: 0 -> __text_index_idx_hasToken_94cc2a813036b453d84b6fb344a63ad3 UInt8 : 0
[...]
```

第二个 EXPLAIN PLAN 的输出包含一个虚拟列 `__text_index_<index_name>_<function_name>_<id>`。
如果存在该列，则表示使用了直接读取。

如果 WHERE 过滤条件仅包含文本搜索函数，则查询可以完全避免读取列数据，并通过直接读取获得最大的性能收益。
不过，即使查询中的其他位置访问了文本列，直接读取仍然可以带来性能提升。

**作为提示的直接读取**

作为提示的直接读取与普通直接读取基于相同的原理，但它会额外基于文本索引数据构建一个过滤器，而不会去除底层文本列。
它适用于那些如果仅从文本索引读取会产生误报的函数。

支持的函数包括：`like`、`startsWith`、`endsWith`、`equals`、`has`、`hasPhrase`、`mapContainsKey` 和 `mapContainsValue`。

该附加过滤器可提供额外的选择性，与其他过滤器结合以进一步缩小结果集，从而有助于减少从其他列读取的数据量。

作为提示的直接读取由设置 [query&#95;plan&#95;text&#95;index&#95;add&#95;hint](/zh/reference/settings/session-settings/query-plan#query_plan_text_index_add_hint) 控制 (默认启用) 。

不使用提示的查询示例：

```sql
EXPLAIN actions = 1
SELECT count()
FROM table
WHERE (col LIKE '%some-token%') AND (d >= today())
SETTINGS query_plan_text_index_add_hint = 0
FORMAT TSV
```

返回

```text
[...]
Prewhere filter column: and(like(__table1.col, \'%some-token%\'_String), greaterOrEquals(__table1.d, _CAST(20440_Date, \'Date\'_String))) (removed)
[...]
```

而在 `query_plan_text_index_add_hint = 1` 时运行的同一查询

```sql
EXPLAIN actions = 1
SELECT count()
FROM table
WHERE col LIKE '%some-token%'
SETTINGS query_plan_text_index_add_hint = 1
```

返回

```text
[...]
Prewhere filter column: and(__text_index_idx_col_like_d306f7c9c95238594618ac23eb7a3f74, like(__table1.col, \'%some-token%\'_String), greaterOrEquals(__table1.d, _CAST(20440_Date, \'Date\'_String))) (removed)
[...]
```

在第二个 EXPLAIN PLAN 输出中，你可以看到过滤条件中新增了一个合取项 (`__text_index_...`) 。
借助 [PREWHERE](/zh/reference/statements/select/prewhere) 优化，过滤条件被拆分为三个独立的合取项，并按照计算复杂度递增的顺序依次应用。
对于这个查询，应用顺序是先 `__text_index_...`，然后是 `greaterOrEquals(...)`，最后是 `like(...)`。
这种排序方式使得在读取查询中 `WHERE` 子句之后使用的高开销列之前，能够跳过比文本索引和原始过滤器更多的数据粒度，从而进一步减少需要读取的数据量。

### LIKE/ILIKE 查询 {#like-ilike-queries-perf}

当 LIKE/ILIKE 的查询模式为 `%<alpha-numeric-characters-without-spaces>%`、`<alpha-numeric-characters-without-spaces>%` 或 `%<alpha-numeric-characters-without-spaces>`，且文本索引的分词器为 `splitByNonAlpha` 或 `array` 时，ClickHouse 会利用 inverted index 显著加速 LIKE/ILIKE 查询。为此，ClickHouse 会扫描 inverted index 的字典来查找匹配的模式，而不是执行全表扫描。

dictionary scan 结果的使用方式取决于 needle 的锚定位置：

* 当且仅当 `%value%` 与某一行的某个标记匹配时，该行才算匹配，因此索引本身即可判定查询结果：这是一次[直接读取 (不作为提示) ](#direct-read)，并会移除原始谓词。
* `value%` 和 `%value` 将 needle 锚定在整个值上，而 dictionary scan 只能将其锚定在单个标记上，因此扫描返回的是匹配行的 superset，只能[作为提示的直接读取](#direct-read)使用。

当 needle 中没有可供搜索的完整标记时，`startsWith(col, 'value')` 和 `endsWith(col, 'value')` 也会走同一个 dictionary scan。
大多数 `value%` 和 `%value` 模式实际上都会走这条路径，因为 analyzer 的 [optimize&#95;rewrite&#95;like&#95;perfect&#95;affix](/zh/reference/settings/session-settings/optimize-rewrite#optimize_rewrite_like_perfect_affix) 阶段 (默认启用) 会把 `col LIKE 'value%'` 重写为 `startsWith(col, 'value')`，把 `col LIKE '%value'` 重写为 `endsWith(col, 'value')`。
跨多个标记的 needle 仍会使用 needle 中的完整标记，无需 dictionary scan。

作为一种特殊情况，如果索引分词器为 `array`，则 *任何* 模式都符合该优化的条件：包括锚定、标点符号、`_` 通配符、多个由 `%` 分隔的 needle 以及转义的元字符。

启用该优化后，LIKE/ILIKE 查询应显著快于全表扫描。但当模式匹配了字典中的大部分标记时，性能可能反而不如全表扫描。好在系统提供了 fallback 机制来避免这种情况。

`value%` 或 `%value` 模式的加速来自跳过粒度，因此效果取决于匹配行的分布方式。如果 needle 在每个粒度中都有匹配行，就无法 prune 掉任何数据，查询在原本就要执行的 full scan 之外还要额外承担 dictionary scan 的开销。对于此类 workload，应禁用 [use&#95;text&#95;index&#95;like&#95;evaluation&#95;by&#95;dictionary&#95;scan](/zh/reference/settings/session-settings/use-text#use_text_index_like_evaluation_by_dictionary_scan)。

该优化由以下设置控制：

* [use&#95;text&#95;index&#95;like&#95;evaluation&#95;by&#95;dictionary&#95;scan](/zh/reference/settings/session-settings/use-text#use_text_index_like_evaluation_by_dictionary_scan)

fallback 机制由以下两个设置控制：

* [text&#95;index&#95;like&#95;min&#95;pattern&#95;length](/zh/reference/settings/session-settings/text-index#text_index_like_min_pattern_length)
* [text&#95;index&#95;like&#95;max&#95;postings&#95;to&#95;read](/zh/reference/settings/session-settings/text-index#text_index_like_max_postings_to_read)

该优化仅支持 `like`、`ilike`、`startsWith` 和 `endsWith` 函数，按 `like` 或 `ilike` 求值的 [`position` 比较](#functions-example-position)，以及仅带一个 needle 的 `multiSearchAny`、`multiSearchAnyUTF8`、`multiSearchAnyCaseInsensitive` 和 `multiSearchAnyCaseInsensitiveUTF8` 函数。
它通常要求索引不带预处理器或后处理器 (`ilike` 也接受 `lower` 或 `upper` 作为预处理器函数) 。

对于 `ilike`，在一种特殊情况下搜索会回退为全表扫描，这对 `splitByNonAlpha` 和 `array` 两种分词器都适用：

* 索引的预处理器表达式中包含 `lowerUTF8` 或 `upperUTF8`。它们会把非 ASCII 字符改写为 ASCII 字母 (`ß` 改写为 `SS`，`ſ` 改写为 `S`) ，这会导致索引报告出 `ilike` 实际并不匹配的行。

### 简单计数查询 {#count-queries-perf}

仅统计匹配文本搜索谓词的行数的查询

```sql
SELECT count()
FROM [...]
WHERE hasToken(column_with_text_index, 'token')
-- or: hasAllTokens(column_with_text_index, ['token', ...])
-- or: hasAnyTokens(column_with_text_index, ['token', ...])
-- or: hasPhrase(column_with_text_index, 'phrase'), if the index has `support_phrase_search = 1`
```

可由文本索引直接得出，无需读取匹配的行。
ClickHouse 从索引中倒排列表的基数获取计数，跳过标记匹配行的虚拟列及其聚合。对于单个标记，只需读取其在字典中的基数，无需读取倒排列表；对于多标记谓词，则仅读取倒排列表以进行并集 (`hasAnyTokens`) 或交集 (`hasAllTokens`) 操作；而 phrase 则根据其各标记的位置进行匹配。由于文本索引覆盖整个 parts，即使 parts 非常大，计数也完全精确且速度很快。

该优化适用于仅按单个 `hasToken`、`hasAnyTokens`、`hasAllTokens` 或 `hasPhrase` 谓词 (或等效的 `Array`/`Map`) 过滤的 `count()`。使用 `AND`/`OR`/`NOT` 组合谓词、添加额外过滤条件 (例如 `... AND id > 10`) 、使用 `m['key'] = 'value'` 之类的提示模式谓词、选择计数以外的内容、在未设置 `support_phrase_search = 1` 的索引上进行短语搜索，或进行 `LIKE`/模式搜索，都会导致查询改为读取行。对于没有 materialized 索引的 parts，仍会通过读取其中的行来正确计数。

要确认是否启用了此优化，请在查询计划中检查 `ReadFromTextIndexCount`：

```sql
EXPLAIN
SELECT count() FROM table WHERE hasToken(col, 'sometoken')
```

```text
[...]
Aggregating
└──ReadFromTextIndexCount (Trivial count from text index (idx, token = 'sometoken'))
```

此优化由 [query&#95;plan&#95;optimize&#95;count&#95;from&#95;text&#95;index](/zh/reference/settings/session-settings/query-plan#query_plan_optimize_count_from_text_index) 控制 (默认启用) 。它依赖于[直接读取](#direct-read)，因此还必须启用 [query&#95;plan&#95;direct&#95;read&#95;from&#95;text&#95;index](/zh/reference/settings/session-settings/query-plan#query_plan_direct_read_from_text_index)、[use&#95;skip&#95;indexes](/zh/reference/settings/session-settings/use-skip-indexes#use_skip_indexes) 和 [optimize&#95;trivial&#95;count&#95;query](/zh/reference/settings/session-settings/optimize-trivial#optimize_trivial_count_query) (均默认启用) 。

### 缓存 {#caching}

存在不同的全服务器范围缓存，可将文本索引的部分内容缓存在内存中 (请参见[实现细节](#implementation)一节) ：
目前提供了针对文本索引中头部、标记和倒排列表的缓存，以减少 I/O。
使用设置 [use&#95;text&#95;index&#95;header&#95;cache](/zh/reference/settings/session-settings/use-text#use_text_index_header_cache)、[use&#95;text&#95;index&#95;tokens&#95;cache](/zh/reference/settings/session-settings/use-text#use_text_index_tokens_cache) 和 [use&#95;text&#95;index&#95;postings&#95;cache](/zh/reference/settings/session-settings/use-text#use_text_index_postings_cache)，可按查询禁用各个缓存的读写。
默认启用对数据分区片段中不存在的标记进行缓存，并且可以通过 [`use_text_index_negative_tokens_cache`](/zh/reference/settings/session-settings/use-text#use_text_index_negative_tokens_cache) 独立控制。
默认启用对超出倒排列表阈值的模式 dictionary scan 结果进行缓存，并且可以通过 [`use_text_index_pattern_bypass_cache`](/zh/reference/settings/session-settings/use-text#use_text_index_pattern_bypass_cache) 独立控制。

如需清除缓存，请使用语句 [SYSTEM CLEAR TEXT INDEX CACHES](/zh/reference/statements/system#drop-text-index-caches)

请参考以下服务器设置来配置这些缓存。

#### 标记缓存设置 {#caching-tokens}

| 设置                                                                                                                                                     | 说明                         |
| ------------------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------- |
| [text&#95;index&#95;tokens&#95;cache&#95;policy](/zh/reference/settings/server-settings/settings/text-index#text_index_tokens_cache_policy)               | 文本索引标记缓存策略的名称。             |
| [text&#95;index&#95;tokens&#95;cache&#95;size](/zh/reference/settings/server-settings/settings/text-index#text_index_tokens_cache_size)                   | 缓存的最大大小 (以字节为单位) 。         |
| [text&#95;index&#95;tokens&#95;cache&#95;max&#95;entries](/zh/reference/settings/server-settings/settings/text-index#text_index_tokens_cache_max_entries) | 缓存中反序列化后的标记最大数量。           |
| [text&#95;index&#95;tokens&#95;cache&#95;size&#95;ratio](/zh/reference/settings/server-settings/settings/text-index#text_index_tokens_cache_size_ratio)   | 文本索引标记缓存中受保护队列大小占缓存总大小的比例。 |

#### 头部缓存设置 {#caching-header}

| Setting                                                                                                                                                | Description              |
| ------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------ |
| [text&#95;index&#95;header&#95;cache&#95;policy](/zh/reference/settings/server-settings/settings/text-index#text_index_header_cache_policy)               | 文本索引头部缓存策略的名称。           |
| [text&#95;index&#95;header&#95;cache&#95;size](/zh/reference/settings/server-settings/settings/text-index#text_index_header_cache_size)                   | 缓存的最大大小 (以字节为单位) 。       |
| [text&#95;index&#95;header&#95;cache&#95;max&#95;entries](/zh/reference/settings/server-settings/settings/text-index#text_index_header_cache_max_entries) | 缓存中已反序列化头部的最大数量。         |
| [text&#95;index&#95;header&#95;cache&#95;size&#95;ratio](/zh/reference/settings/server-settings/settings/text-index#text_index_header_cache_size_ratio)   | 文本索引头部缓存中受保护队列占缓存总大小的比例。 |

#### 倒排列表缓存设置 {#caching-posting-lists}

| Setting                                                                                                                                                    | Description                   |
| ---------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------- |
| [text&#95;index&#95;postings&#95;cache&#95;policy](/zh/reference/settings/server-settings/settings/text-index#text_index_postings_cache_policy)               | 文本索引倒排列表缓存策略的名称。              |
| [text&#95;index&#95;postings&#95;cache&#95;size](/zh/reference/settings/server-settings/settings/text-index#text_index_postings_cache_size)                   | 缓存的最大大小 (以字节为单位) 。            |
| [text&#95;index&#95;postings&#95;cache&#95;max&#95;entries](/zh/reference/settings/server-settings/settings/text-index#text_index_postings_cache_max_entries) | 缓存中已反序列化倒排列表的最大数量。            |
| [text&#95;index&#95;postings&#95;cache&#95;size&#95;ratio](/zh/reference/settings/server-settings/settings/text-index#text_index_postings_cache_size_ratio)   | 文本索引倒排列表缓存中受保护队列的大小占缓存总大小的比例。 |

## 局限性 {#limitations}

文本索引当前存在以下局限性：

* 对包含大量标记的文本索引进行物化 (例如 100 亿个标记) 可能会消耗大量内存。文本索引的物化
  既可能直接发生 (`ALTER TABLE <table> MATERIALIZE INDEX <index>`) ，也可能在 分片 merge 过程中间接发生。
* 无法对包含超过 4,294,967,296 (= 2^32 = 约 42 亿) 行的 分片 进行文本索引物化。如果没有 materialized 文本索引，查询会回退为在该 分片 内进行缓慢的暴力搜索。作为最坏情况估算，假设一个 分片 只包含一个 String 类型的列，并且未修改 MergeTree 设置 `max_bytes_to_merge_at_max_space_in_pool` (默认值：150 GB) 。在这种情况下，如果该列平均每行包含的字符数少于 29.5，就会出现这种情况。在实际场景中，表通常还包含其他列，因此该阈值会比这小很多倍 (具体取决于其他列的数量、类型和大小) 。

## 升级说明 {#upgrade-notes}

文本索引的磁盘格式版本由表级设置 [`text_index_serialization_version`](/zh/reference/settings/merge-tree-settings/text-index) (默认值：`v2_with_positions`) 控制。
该设置表示一种偏好，而非硬性约束：如果配置的版本无法表示某个索引，系统会自动选择能够表示该索引的较新版本，因此写入文本索引不会因该设置而失败。
进行滚动升级时，请在已升级的服务器上通过 [`compatibility`](/zh/reference/settings/session-settings/compatibility#compatibility) 设置固定格式：如果该设置指定的版本早于引入相应格式的版本，`text_index_serialization_version` 会自动回退到较旧的值，较新服务器会继续写入较旧服务器仍可读取的格式。

倒排列表编解码器不受 `text_index_serialization_version` 控制。使用 `pfor` 编解码器写入的 parts 无法被早于 26.10 的服务器读取。

自 26.11 起，`pfor` 成为 [`text_index_posting_list_codec`](/zh/reference/settings/merge-tree-settings/text-index#text_index_posting_list_codec) 设置的默认值。进行滚动升级时，请在已升级的服务器上将 [`compatibility`](/zh/reference/settings/session-settings/compatibility#compatibility) 设置为早于 26.11 的版本。这样默认值会回退为 `none`，这些服务器会继续写入较旧服务器可以读取的 parts。

## 文本索引与基于布隆过滤器的索引对比 {#text-index-vs-bloom-filter-indexes}

字符串谓词可以通过文本索引和基于布隆过滤器的索引 (索引类型 `bloom_filter`、`ngrambf_v1`、`tokenbf_v1`、`sparse_grams`) 来加速，但两者在设计和预期使用场景上有本质区别：

**布隆过滤器索引**

* 基于概率型数据结构，可能会产生误报。
* 只能回答集合成员关系问题，也就是说，某列可能包含标记 X，或者可以确定不包含 X。
* 存储粒度级别的信息，以便在查询执行期间跳过较粗粒度的数据范围。
* 很难正确调优 (示例请参见[这里](/zh/reference/engines/table-engines/mergetree-family/mergetree#n-gram-bloom-filter)) 。
* 相对紧凑 (每个分片仅几 KB 到几 MB) 。

**文本索引**

* 基于标记构建确定性的倒排索引。索引本身不会产生误报。
* 专门针对文本搜索场景进行了优化。
* 存储行级别的信息，从而能够高效进行词项查找。
* 体积相对较大 (每个分片几十到几百 MB) 。

基于布隆过滤器的索引对全文搜索的支持仅仅是一种“副作用”：

* 它们不支持高级分词和预处理。
* 它们不支持多标记搜索。
* 它们无法提供倒排索引应有的性能特征。

相比之下，文本索引则是专为全文搜索而设计的：

* 它们提供分词和预处理
* 它们为 `hasAllTokens`、`LIKE`、`match` 以及类似的文本搜索函数提供高效支持。
* 对于大型文本语料，它们具有显著更好的可扩展性。

## 实现细节 {#implementation}

每个文本索引由两种 (抽象) 数据结构组成：

* 一个字典，将每个标记映射到一个倒排列表；以及
* 一组倒排列表，每个倒排列表表示一组行号。

文本索引是针对整个 分片 构建的。
与其他跳过索引不同，文本索引在数据分区片段合并时可以直接合并，而不必在合并时重新构建 (见下文) 。

在创建索引期间，会创建三个文件 (每个 分片 一组) ：

**字典块文件 (.dct)**

文本索引中的标记会先排序，再存储到字典块中，每个字典块包含 8192 个标记 (块大小可通过参数 `dictionary_block_size` 配置) 。
字典块文件 (.dct) 包含一个 分片 中所有索引粒度的全部字典块。

**索引头文件 (.idx)**

索引头文件包含每个字典块的首个标记，以及该块在字典块文件中的相对偏移量。

这种稀疏索引结构类似于 ClickHouse 的[稀疏主键索引](/zh/guides/clickhouse/data-modelling/sparse-primary-indexes))。

**倒排列表文件 (.pst)**

所有标记的倒排列表都按顺序存放在倒排列表文件中。
为了节省空间，同时仍支持快速的交集和并集操作，倒排列表以 [roaring bitmaps](https://roaringbitmap.org/) 的形式存储。
如果倒排列表大于 `posting_list_block_size`，则会将其拆分为多个块，并按顺序写入倒排列表文件。

**位置文件 (.pos)**

可选，仅当索引参数 `support_phrase_search = 1` 时才会创建。
用于存储标记在匹配行中的位置。

**文本索引的合并**

当数据分区片段合并时，文本索引无需从头重新构建；相反，它可以在合并过程中的独立步骤里高效完成合并。
在这一步中，会读取每个输入 分片 的文本索引中已排序的字典，并将它们合并为一个新的统一字典。
倒排列表中的行号也会重新计算，以反映它们在合并后数据分区片段中的新位置；这会用到初始合并阶段生成的旧行号到新行号映射。
这种文本索引的合并方式，类似于带有 `_part_offset` 列的 [projections](/zh/reference/statements/alter/projection#projection-indexes) 的合并方式。
如果索引在源 分片 中尚未 materialized，则会先构建该索引，将其写入临时文件，然后再与其他 分片 中的索引以及其他临时索引文件中的索引一并合并。

**调试**

表函数 [mergeTreeTextIndex](/zh/reference/functions/table-functions/mergeTreeTextIndex) 可用于内省文本索引，查看其字典、倒排列表和位置信息。

## 示例：Hackernews 数据集 {#hacker-news-dataset}

让我们来看一下，在包含大量文本的大型数据集上，文本索引能带来怎样的性能提升。
我们将使用热门网站 Hacker News 上的 2870 万行评论数据。
下面是没有文本索引的表：

```sql
CREATE TABLE hackernews (
    id UInt64,
    deleted UInt8,
    type String,
    author String,
    timestamp DateTime,
    comment String,
    dead UInt8,
    parent UInt64,
    poll UInt64,
    children Array(UInt32),
    url String,
    score UInt32,
    title String,
    parts Array(UInt32),
    descendants UInt32
)
ENGINE = MergeTree
ORDER BY (type, author);
```

这 2870 万行数据位于 S3 中的一个 Parquet 文件里——我们将把它们插入到 `hackernews` 表中：

```sql
INSERT INTO hackernews
    SELECT * FROM s3Cluster(
        'default',
        'https://datasets-documentation.s3.eu-west-3.amazonaws.com/hackernews/hacknernews.parquet',
        'Parquet',
        '
    id UInt64,
    deleted UInt8,
    type String,
    by String,
    time DateTime,
    text String,
    dead UInt8,
    parent UInt64,
    poll UInt64,
    kids Array(UInt32),
    url String,
    score UInt32,
    title String,
    parts Array(UInt32),
    descendants UInt32');
```

我们将使用 `ALTER TABLE`，在 comment 列上添加文本索引，然后将其物化：

```sql
-- Add the index
ALTER TABLE hackernews ADD INDEX comment_idx comment TYPE text(tokenizer = splitByNonAlpha);

-- Materialize the index for existing data
ALTER TABLE hackernews MATERIALIZE INDEX comment_idx SETTINGS mutations_sync = 2;
```

现在，让我们使用 `hasToken`、`hasAnyTokens` 和 `hasAllTokens` 函数来执行查询。
以下示例将展示标准索引扫描与直接读取优化之间巨大的性能差异。

### 1. 使用 `hasToken` {#using-hasToken}

`hasToken` 用于检查文本是否包含某个特定的单个标记。
我们将搜索区分大小写的标记 &#39;ClickHouse&#39;。

**禁用直接读取 (标准扫描)&#x20;**&#xA;默认情况下，ClickHouse 会使用跳过索引过滤粒度，然后再读取这些粒度的列数据。
我们可以通过禁用直接读取来模拟这种行为。

```sql
SELECT count()
FROM hackernews
WHERE hasToken(comment, 'ClickHouse')
SETTINGS query_plan_direct_read_from_text_index = 0;

┌─count()─┐
│     516 │
└─────────┘

1 row in set. Elapsed: 0.362 sec. Processed 24.90 million rows, 9.51 GB
```

**启用直接读取 (快速索引读取)&#x20;**&#xA;现在我们在启用直接读取 (默认情况下) 的情况下运行相同的查询。

```sql
SELECT count()
FROM hackernews
WHERE hasToken(comment, 'ClickHouse')
SETTINGS query_plan_direct_read_from_text_index = 1;

┌─count()─┐
│     516 │
└─────────┘

1 row in set. Elapsed: 0.008 sec. Processed 3.15 million rows, 3.15 MB
```

直接读取查询快了 45 倍以上 (0.362 秒 vs 0.008 秒) ，而且仅通过读取索引就能处理显著更少的数据 (9.51 GB vs 3.15 MB) 。

### 2. 使用 `hasAnyTokens` {#using-hasAnyTokens}

`hasAnyTokens` 用于检查文本是否包含给定标记中的至少一个。
我们将搜索包含 &#39;love&#39; 或 &#39;ClickHouse&#39; 的评论。

**禁用直接读取 (标准扫描)&#x20;**

```sql
SELECT count()
FROM hackernews
WHERE hasAnyTokens(comment, 'love ClickHouse')
SETTINGS query_plan_direct_read_from_text_index = 0;

┌─count()─┐
│  408426 │
└─────────┘

1 row in set. Elapsed: 1.329 sec. Processed 28.74 million rows, 9.72 GB
```

**已启用直接读取 (快速索引读取)&#x20;**

```sql
SELECT count()
FROM hackernews
WHERE hasAnyTokens(comment, 'love ClickHouse')
SETTINGS query_plan_direct_read_from_text_index = 1;

┌─count()─┐
│  408426 │
└─────────┘

1 row in set. Elapsed: 0.015 sec. Processed 27.99 million rows, 27.99 MB
```

对于这种常见的 &quot;或&quot; 搜索，提速效果更加明显。
由于避免了对普通列的全列扫描，查询速度几乎提升了 89 倍 (1.329 秒 vs 0.015 秒) 。

### 3. 使用 `hasAllTokens` {#using-hasAllTokens}

`hasAllTokens` 用于检查文本是否包含给定的所有标记。
我们将搜索同时包含 &#39;love&#39; 和 &#39;ClickHouse&#39; 的评论。

**禁用直接读取 (标准扫描)&#x20;**&#xA;即使禁用了直接读取，标准跳过索引仍然依然有效。
它会将 2870 万行缩小到仅 14.746 万行，但仍必须从该列读取 57.03 MB 数据。

```sql
SELECT count()
FROM hackernews
WHERE hasAllTokens(comment, 'love ClickHouse')
SETTINGS query_plan_direct_read_from_text_index = 0;

┌─count()─┐
│      11 │
└─────────┘

1 row in set. Elapsed: 0.184 sec. Processed 147.46 thousand rows, 57.03 MB
```

**已启用直接读取 (快速索引读取)&#x20;**&#xA;直接读取通过直接处理索引数据来完成该查询，仅需读取 147.46 KB。

```sql
SELECT count()
FROM hackernews
WHERE hasAllTokens(comment, 'love ClickHouse')
SETTINGS query_plan_direct_read_from_text_index = 1;

┌─count()─┐
│      11 │
└─────────┘

1 row in set. Elapsed: 0.007 sec. Processed 147.46 thousand rows, 147.46 KB
```

对于这个 &quot;AND&quot; 搜索，相比标准的跳过索引扫描，直接读取优化快了 26 倍以上 (0.184s vs 0.007s) 。

### 4. 复合搜索：或、AND、NOT、... {#compound-search}

直接读取优化同样适用于复合布尔表达式。
这里，我们将执行一次不区分大小写的搜索，查找 &#39;ClickHouse&#39; 或 &#39;clickhouse&#39;。

**禁用直接读取 (标准扫描)&#x20;**

```sql
SELECT count()
FROM hackernews
WHERE hasToken(comment, 'ClickHouse') OR hasToken(comment, 'clickhouse')
SETTINGS query_plan_direct_read_from_text_index = 0;

┌─count()─┐
│     769 │
└─────────┘

1 row in set. Elapsed: 0.450 sec. Processed 25.87 million rows, 9.58 GB
```

**直接读取已启用 (快速索引读取)&#x20;**

```sql
SELECT count()
FROM hackernews
WHERE hasToken(comment, 'ClickHouse') OR hasToken(comment, 'clickhouse')
SETTINGS query_plan_direct_read_from_text_index = 1;

┌─count()─┐
│     769 │
└─────────┘

1 row in set. Elapsed: 0.013 sec. Processed 25.87 million rows, 51.73 MB
```

通过组合索引返回的结果，直接读取查询快了 34 倍 (0.450s 对比 0.013s) ，并且无需读取 9.58 GB 的列数据。
对于这种特定情况，`hasAnyTokens(comment, ['ClickHouse', 'clickhouse'])` 是更推荐、也更高效的写法。

## 相关内容 {#related-content}

* 博客: [宣布 ClickHouse 全文搜索正式发布](https://clickhouse.com/blog/full-text-search-ga-release)
* 博客: [为对象存储打造高性能全文搜索](https://clickhouse.com/blog/clickhouse-full-text-search-object-storage)
* 视频: [ClickHouse 全文搜索简介](https://www.youtube.com/watch?v=9zPmf1a_heU)
* 视频: [深入剖析：ClickHouse 规模与速度背后的全文搜索](https://www.youtube.com/watch?v=8JbqE_ubfkU)
* 演示文稿: [深入了解 ClickHouse 全文搜索：快速、原生和列式](https://github.com/ClickHouse/clickhouse-presentations/blob/master/2025-tumuchdata-munich/ClickHouse_%20full-text%20search%20-%2011.11.2025%20Munich%20Database%20Meetup.pdf)
* 演示文稿: [倒排数据库索引：为什么、是什么以及如何实现，FOSDEM 2026](https://presentations.clickhouse.com/2026-fosdem-inverted-index/Inverted_indexes_the_what_the_why_the_how.pdf)

**过期内容**

* 博客: [ClickHouse 倒排索引简介](https://clickhouse.com/blog/clickhouse-search-with-inverted-indices)
* 博客: [深入了解 ClickHouse 全文搜索：快速、原生、列式](https://clickhouse.com/blog/clickhouse-full-text-search)
* 视频: [全文索引：设计与实验](https://www.youtube.com/watch?v=O_MnyUkrIq8)