# Inverted indexes and phrase queries

In the [three-document collection](index.md), `iceberg AND storage` matches A and B. Swap the words and `storage AND iceberg` matches the same two. The exact phrase `"iceberg storage"` also matches both, but `"storage iceberg"` matches neither.

An AND query needs to know which documents contain each term. A phrase also needs to know where in the document each term occurs. An inverted index can record both.

## From documents to postings

The index turns the collection around. Instead of listing the words in each document, it lists the documents for each word.

1. **Analyze each body.** Split it into terms and number their positions from 0. `Iceberg storage` becomes `iceberg@0` and `storage@1`. These examples lowercase the words and do not stem them. [Analyze text](analyze-text.md) covers the choices.
2. **Collect the terms in a dictionary.** Each distinct term gets one entry.
3. **Write a postings list for each term.** Each posting names a document. In a positional index it also holds the positions of the term in that document.

| Term | Postings: document and positions |
| --- | --- |
| `disks` | C [3] |
| `iceberg` | A [0], B [0, 1] |
| `local` | C [2] |
| `object` | B [4] |
| `on` | B [3], C [1] |
| `storage` | A [1], B [2], C [0] |
| `stores` | B [5] |

A query for `iceberg` reads one dictionary entry and one short list. The work depends on the length of that list, and the text of C is never touched.

## Intersect two lists

Postings lists are sorted by document ID, so an AND query can walk them together. Keep a cursor on each list and advance the one with the smaller ID. When both cursors point to the same document, emit it and advance both. Stop when either list runs out.

Engines often split a collection into [segments](segments.md), each with a small index of its own. Here A and C are in one segment and B is in another. The figure shows the walk over the first.

<figure>
  <picture>
    <source media="(prefers-reduced-motion: reduce)" srcset="assets/postings-intersection.png">
    <img src="assets/postings-intersection.gif" width="720" height="440" alt="In Spock’s first segment, the iceberg list contains A and the storage list contains A and C. Both cursors start at A, so the AND query emits A. The iceberg list then runs out, so the intersection ends.">
  </picture>
  <figcaption><strong>Figure 1.</strong> Both cursors start at A, so A is a match. The <code>iceberg</code> list then ends, and C is never compared.</figcaption>
</figure>

The shorter list limits the work. If `iceberg` occurs in ten documents and `storage` in a million, the engine can take each `iceberg` document and seek ahead to it in the `storage` list.

## Check a phrase with positions

For `"iceberg storage"`, the phrase asks for `iceberg` at some position and `storage` one position later. Subtract each term's place in the phrase from its positions. If the same number appears for every term, the phrase starts there.

| Phrase | Document | First term | Second term, minus 1 | Phrase starts at |
| --- | --- | --- | --- | --- |
| `"iceberg storage"` | A | 0 | 0 | 0 |
| `"iceberg storage"` | B | 0, 1 | 1 | 1 |
| `"storage iceberg"` | A | 1 | -1 | No match |
| `"storage iceberg"` | B | 2 | -1, 0 | No match |

The same check works for longer phrases. `"iceberg storage on"` adds `on`, minus 2. In B that is 3 - 2 = 1, which agrees with the other two terms. It also handles a repeated word: `"iceberg iceberg"` matches B, where the word occurs at 0 and 1, and rejects A.

<figure>
  <picture>
    <source media="(prefers-reduced-motion: reduce)" srcset="assets/phrase-positions.png">
    <img src="assets/phrase-positions.gif" width="720" height="330" alt="Spock reads the postings for iceberg and storage in each segment. Both terms occur in A and B. The phrase matches A at positions 0 and 1, and B at positions 1 and 2.">
  </picture>
  <figcaption><strong>Figure 2.</strong> The engine intersects the document lists first, then compares positions only for A and B.</figcaption>
</figure>

## What each query reads

| Query | Reads | Changes the cost |
| --- | --- | --- |
| `iceberg` | One postings list | How many documents contain the term |
| `iceberg AND storage` | Two postings lists | The length of the shorter list, mostly |
| `"iceberg storage"` | Two postings lists, plus positions for the shared documents | How many documents contain both terms, and how often |

Positions take space, so engines let you leave them out. Spock records them for `title` and `body`, and skips them for exact-match fields such as `_id`, where a phrase has no meaning. Positions belong to one field: a phrase cannot start in the title and finish in the body. [Spock's query clauses](https://spock.vrajat.com/opensearch/#query-clauses)

Positions also depend on the analyzer. If it drops a stop word but keeps the gap, a phrase must allow for that gap too. Stanford's [Introduction to Information Retrieval](https://www-nlp.stanford.edu/IR-book/html/htmledition/positional-indexes-1.html) covers positional postings in more depth.

The dictionary, postings, and positions are three of the structures an engine writes to disk. [What's inside a segment?](segments.md) shows the rest and how they are packed together.
