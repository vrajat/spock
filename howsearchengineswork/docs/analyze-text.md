# Analyze text

The catalog stores `Red Running-shoes`, and a shopper types `running shoes`. To find the product, the search engine needs to turn the hyphenated text and the two search words into terms that agree. An analyzer does that by splitting text into tokens and applying a series of filters. At indexing time, the terms go into the index. At search time, they become input to the query builder.

## From text to terms

1. **Tokenize.** Choose where tokens start and end. Splitting on spaces alone would leave `Running-shoes` as one token. A tokenizer that also splits at hyphens produces `Running` and `shoes`.
2. **Filter.** Transform or remove tokens in order. Lowercasing makes `Running` and `running` agree. Stemming reduces words to forms that can match related inflections, such as `running` and `runs` becoming `run`.
3. **Keep track of positions and offsets.** A position locates a token relative to other tokens. An offset locates it in the original text.

In the catalog, Spock's `en_stem` preset uses Tantivy's simple tokenizer, a length filter, lowercasing, and English stemming. The simple tokenizer groups consecutive alphanumeric characters, so both the space and the hyphen separate tokens. [Tantivy tokenizers and filters](https://docs.rs/tantivy/latest/tantivy/tokenizer/)

| Stage | Output for `Red Running-shoes` |
| --- | --- |
| Simple tokenizer | `Red`, `Running`, `shoes` |
| Length filter | All three tokens are shorter than 40 bytes |
| Lowercase | `red`, `running`, `shoes` |
| English stemmer | `red`, `run`, `shoe` |

## What positions and offsets tell the engine

| Term | Position | UTF-8 byte range in the original text |
| --- | --- | --- |
| `red` | 0 | `0..3` |
| `run` | 1 | `4..11` |
| `shoe` | 2 | `12..17` |

A phrase query can match `run` and `shoe` one position apart. A highlighter can use the offsets to select the original word `Running`, even though the indexed term is `run`.

Filters can leave gaps. If an analyzer removes `and` as a stop word in `Red and running shoes`, the remaining terms are `red@0`, `run@2`, and `shoe@3`. The gap tells the query builder that `red` and `run` were separated by one token.

To inspect this output on an existing Spock catalog index named `footwear`, run the field analyzer directly.

```bash
spock analyze --index footwear --field body "Red Running-shoes"
```

## How the workload changes the analyzer

| Search goal | Analysis choice |
| --- | --- |
| Match accents flexibly | Combine lowercasing with ASCII folding so `Café` can match `cafe`. |
| Keep a product code intact | Use a raw tokenizer to keep a value such as `AB-123` as one token. |
| Match the beginning of a word | Index edge n-grams such as `ru` and `run`, then look up the typed text directly. OpenSearch can use an edge n-gram analyzer at indexing time and a standard analyzer at query time. The extra terms use more index space. [OpenSearch search analyzers](https://docs.opensearch.org/latest/analyzers/search-analyzers/) |
| Match inside a word | Use character trigrams. SQLite FTS5 can match a substring such as `unn` inside `running`. Its Porter tokenizer is another option for matching word inflections. [SQLite FTS5 tokenizers](https://sqlite.org/fts5.html#tokenizers) |

Changing how a field is indexed means rebuilding its indexed terms. The search analyzer can differ from the index analyzer as long as it produces terms that the index can find. [Build a query](build-query.md) takes those terms and turns them into match rules.
