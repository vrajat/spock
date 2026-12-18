# Samples: sources and licences

These samples are small test inputs written by hand for this repository. Each copies the **file format** of a public source. The text is new: no sentence, record or page was copied from the source. Where a sample uses a real name (Wikipedia article titles, journal-style names, Kubernetes terms), only the name is reused.

| Sample | Format copied from | Source licence | What the sample contains |
|---|---|---|---|
| `wiki-lines.txt` | luceneutil `enwiki-20120502-lines-1k-fixed-utf8-with-random-label`: header line, then `title \t date \t body \t label` | Wikipedia text: [CC BY-SA 3.0](https://creativecommons.org/licenses/by-sa/3.0/) | 11 lines with real article titles (e.g. "Anarchism") and bodies written for this test. Also one malformed line. No Wikipedia text. |
| `pmc.json` | Elastic Rally `pmc` track `documents.json` (one JSON object per line: `name`, `journal`, `date`, `accession`, `body`, ...) | PMC open-access articles: each article's own licence, mostly [CC BY](https://creativecommons.org/licenses/by/4.0/) (the PRD lists the corpus as CC BY 2.0) | 7 made-up records (`PMC100001`–`PMC100006`, which are not real accessions, plus one with no accession) and made-up bodies. No article text, so no article licence applies. |
| `k8s/**` | `kubernetes/website` `content/en/docs`: Hugo Markdown with front matter and shortcodes, plus HTML and text | Kubernetes docs: [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/), © The Kubernetes Authors | 6 short files written for this test. The one Kubernetes-like sentence in `concepts/overview.md` is a paraphrase, not a copy. |
| `lucene.tasks` | luceneutil `tasks/wikimedium.*.tasks` | luceneutil: [Apache 2.0](https://www.apache.org/licenses/LICENSE-2.0) | 18 lines across 17 categories. Some query strings are copied from `wikimedium.1M.nostopwords.tasks` (e.g. `ref`, `+state +south`, `"ref name"`); others were written for the test (e.g. `siege`, `lincoln~1`). |
| `sbg-queries.txt` | quickwit-oss search-benchmark-game `queries.txt` | search-benchmark-game: [MIT](https://github.com/quickwit-oss/search-benchmark-game/blob/master/LICENSE) | 8 lines. 6 query strings are copied from `queries.txt`. 2 were written for the test: `+the -who` and an unbalanced phrase. |

The full corpora are downloaded outside the repository (`tools/datasets/README.md`). Their licences and attribution are in the PRD ("Licenses").
