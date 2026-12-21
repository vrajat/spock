# Reads

All from one W1M run on S3, from one m6gd.xlarge box in the bucket's region. The charts show p50, p90 and p99 per row. Each dot is labelled with its value. The axis is logarithmic when the values span more than 10x.

## A cold query

100 fresh processes, one query each, W1M merged to one segment. Opening the index takes 193 ms at p50 and the query 135 ms, for 326 ms in total (goal G1, under 500 ms).

--8<-- "snippets/charts/cold-query.html"

The query phase makes 13 GETs at p50 (goal G2: at most 20) and reads 480 KiB (at most 2 MiB).

--8<-- "snippets/charts/cold-gets.html"
--8<-- "snippets/charts/cold-bytes.html"

## Cold and warm

The warm reader is one long-lived process with a disk cache, run over 2,000 queries for 5 iterations, 10,000 measured queries in all (goal G3: p50 under 10 ms, p99 under 50 ms). Its first run, with the memory cache only, missed that goal with a p50 of 51.0 ms and a p99 of 92.6 ms.

--8<-- "snippets/charts/cold-vs-warm.html"

## Warm latency by query type

Phrase queries are the slowest because they read term positions. HighPhrase has a p50 of 9.07 ms and a p99 of 29.2 ms, from only 60 queries. MedTerm has a p50 of 0.88 ms and a p99 of 1.3 ms.

--8<-- "snippets/charts/warm-categories.html"

## Segment count

Cold latency stays at 370 to 381 ms from 1 to 10 segments. Warm p50 goes from 1.99 to 4.49 ms. The GET counts are on [What it costs to serve](../cost.md#more-segments-more-gets).

--8<-- "snippets/charts/segments-latency.html"
