# The Spark Book

A growing personal study site for **Apache Spark and PySpark**, built from several books, the official docs, and the Spark source itself.

Everything here is pinned to **Spark 4.2.1** (Oct 27 2026) and verified against a local checkout at tag `v4.2.1`. Where a book predates it, the chapter says so. **Spark 4.3.0** shipped three days after 4.2.1 and has not been read against any page here — the [learning path](learning-path-v2.md) states that as an open item rather than leaving you to infer it.

## Start here

- **[Learning path v2](learning-path-v2.md)** — the path to study from: 188 topics across four levels, grouped into strands, each with what it is, why it matters, which resources to read in what order, and a milestone to test yourself against. Start at the level you are actually at, not at B1.
- [Learning path v1](learning-path.md) — **deprecated and frozen**. Kept only for its per-topic source findings; v2 supersedes it and carries a code crosswalk.

## The Spark Book

The main, fully-explained book — one chapter per learning-path topic, written as synthesis rather than as notes on any single source.

- [Contents and chapter status](spark-book/index.md) — 16 chapters written so far

## Spark source map

What the Spark source itself says, mined directly from the checkout. It backs the book with `file:line` anchors, and it discovers subjects to study that no book covers — roughly a third of the learning path's topics came from here.

- [Overview and coverage matrix](reference/spark-source-map/index.md)
- [Config catalog](reference/spark-source-map/configs/index.md) — every `spark.*` config parsed from the source, with defaults and the version each landed in

## Spark feature history

Which release each feature actually shipped in — the reference for "can I use this on our cluster".

- [Overview](reference/spark-feature-history/index.md)

## Topics

Cross-book synthesis — each page distills how multiple books treat the same subject.

- [Topic index](topics/index.md)

## Books

Reading notes, per book, kept separate from the synthesis above.

- [Jonathan Rioux — *Data Analysis with Python and PySpark* (Manning, 2022)](books/rioux/index.md)

## Reference

- [Glossary](reference/glossary.md)
- [Resources](reference/resources.md)
