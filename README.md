# The Spark Book

A [Zensical](https://zensical.org/) static site built from personal study notes on Apache Spark and PySpark.

Four layers, in dependency order:

- `docs/learning-path-v2.md` — the topic taxonomy (B/I/A/E codes), what to read for each, and where I am. 188 topics in strands across four levels, with every capability area of the feature history audited against Spark 4.2.0
- `docs/learning-path.md` — **v1, deprecated and frozen.** Kept only for its per-topic source-finding callouts; v2 supersedes it and carries a v1 → v2 code crosswalk
- `docs/reference/spark-source-map/` — what the source itself says, mined from the checkout: a config catalog, per-topic traces, and per-subsystem sweeps. Feeds the path and backs the book with `file:line` anchors
- `docs/books/<slug>/` — source-faithful reading notes, one directory per external book
- `docs/spark-book/` — the synthesis: one chapter per learning-path topic, blending every source read on it

Also `docs/reference/spark-feature-history/` — which release each feature actually shipped in.

Targets **Spark 4.2.1** (Oct 27 2026) — the config catalog, every `groups.yaml` scope and all 6,161 source anchors are verified at tag `v4.2.1`. Chapters 01–16 were written against 4.1.x, 01 and 02 since re-verified at 4.2.1; those with real drift are marked 🔄 in `docs/spark-book/index.md`. **Spark 4.3.0 (Oct 30 2026) has not been read against any layer of this site** — see the open items in `docs/learning-path-v2.md`.

## Run with Docker (recommended)

```bash
docker compose up
# open http://localhost:8000
```

`zensical.toml` and `docs/` are bind-mounted, so edits live-reload.

## Run locally with Python

```bash
python -m venv .venv
. .venv/Scripts/Activate.ps1   # macOS/Linux: source .venv/bin/activate
pip install zensical
zensical serve
```

## Spark source map

Tools in `tools/spark_source_map/` mine the Apache Spark source using a hybrid two-direction pipeline under `docs/reference/spark-source-map/`.

**Two tracing directions:**
- **Topic-first** (`trace <code>`) — start from a learning-path topic, find the backing source classes and configs. Output: `topics/<code>.md`.
- **Source-first sweep** (`sweep <subsystem>`) — scan a subsystem and report what is in it, whether or not anything covers it yet. Output: `sweeps/<slug>.md` + new topics appended to `learning-path-v2.md`.

**The sweeper discovers topics to learn independently of the book and of the learning path.** That is the point of the source-first direction: it asks *what is in this code*, not *what does the curriculum still need*. So the learning path is an **output** of sweeping, not a filter on it — concepts no topic covers are the deliverable, sweeps grow the path as a matter of course, and sweep order follows discovery yield rather than whichever chapter is next. A run that surfaces nothing new has swept too shallowly.

Writing the book from all this is a separate job, owned by the `spark-book` and `book-gap-filler` skills. The source map discovers, documents, and extends the path; it does not write chapters.

### Driving it from Claude Code

The `spark-source-map` skill (in `~/.claude/skills/`) owns this pipeline. Say one line in a Claude Code session in this repo; it loads on those phrasings and runs the job to completion.

| Say | It does |
|---|---|
| `trace B7` | Traces the topic, writes `topics/b7.md`, adds the trace to that topic's **Learn** line in `learning-path-v2.md`, flips any stale chapter to 🔄, wires nav, commits |
| `sweep core execution-engine` | Sweeps that one group, writes the sweep page, writes up every topic it discovered, reconciles every existing topic it touched, commits |
| `regroup core` | Surveys with `--coverage` and `--sweeps`, proposes a carving, edits `groups.yaml`, loops `check_drift.py` to green, regenerates, syncs the table below, commits |
| `refresh the spark configs` | Regenerates the catalog, runs the parser tests and the drift checks, commits |
| `refresh the anchors` | Re-resolves every page's `file:line` anchors against the current checkout |
| `Spark 4.3 is out` | The whole release runbook below |
| `update the coverage matrix` | Regenerates `index.md` |

The skill's own docs are split by verb: `SKILL.md` holds the design intent, the autonomy contract and the two deterministic verbs; `references/trace.md`, `references/sweep.md` and `references/maintenance.md` hold the rest, loaded when that verb runs.

**A verb is a whole job, not a step.** It runs every command, fixes every checker to green, updates whatever the change invalidated, and commits — rather than handing back a list of commands for you to run.

**When it stops and asks.** Four conditions, all observable rather than a judgement about confidence:

1. The change would **rearrange** the learning path — retitling, renumbering, reordering, merging or deleting topics you already have. That structure is your curriculum. *Adding* a topic the source turned up is not this condition: discovery is the point of a sweep, so new topics go in without asking, written to the same standard as the rest.
2. **Two options are defensible and the source cannot decide** — which group owns a package, whether something is plumbing or deserves a group. It brings the options with file counts and a recommendation.
3. **A fix would require inventing a fact** — a class that exists nowhere in the checkout, a config with no discoverable default. It says what it could not verify instead of writing a plausible guess.
4. The action **reaches outside the repo or is hard to undo** — pushing, deleting a page with content, rewriting history.

Everything else proceeds, including the commit. Anything surprising — a wrong scope, a regression it caused — gets fixed and reported in the summary rather than raised as a question.

The commands below are the same pipeline by hand, and are what the skill should be doing.

```bash
# Refresh the whole-repo config catalog (deterministic, ~8 s)
python tools/spark_source_map/gen_configs.py
# Output: docs/reference/spark-source-map/configs/catalog.yaml + configs/index.md

# Check hand-authored metadata against the checkout (read-only, ~2 s, exit 1 on drift)
python tools/spark_source_map/check_drift.py

# Regenerate the landing page / coverage matrix
# Also appends topics discovered by sweeps to learning-path-v2.md automatically.
# Pass --no-write-proposals to skip the learning-path update.
python tools/spark_source_map/gen_coverage.py
# Output: docs/reference/spark-source-map/index.md (+ learning-path-v2.md if there are new topics)

# Re-resolve file:line anchors against a newer Spark (dry run; --apply to write)
python tools/spark_source_map/refresh_anchors.py --to v4.3.0

# Run tests
python -m pytest tools/spark_source_map/
```

All scripts work from any directory. Never hand-edit generated files — re-run the generator instead.

### Sweeping a subsystem, group by group

A sweep covers **one group of one subsystem per run**. Big subsystems (`sql/catalyst` at ~750 configs, `sql/core`) are far too large for a single pass, so `groups.yaml` carves each into study-sized groups with a `scope` (which packages and classes), the topic codes it backs, and a description.

**See what's there before picking one:**

```bash
python tools/spark_source_map/gen_coverage.py --list-groups core   # one subsystem
python tools/spark_source_map/gen_coverage.py --list-groups        # all of them
```

Prints each group with its topics, its scope, and whether it has already been swept (and at which Spark version). Read-only — it writes nothing.

```
core
  rdd-layer                [swept: complete, Spark 4.2.1, core-rdd-layer.md]
      topics: I4, I5, I6
      scope:  rdd/, Dependency, Partition, Partitioner, broadcast/, partial/ (CountEvaluator, ...
  execution-engine         [swept: complete, Spark 4.2.1, core-execution-engine.md]
      topics: B1, E1
      scope:  scheduler/ (DAGScheduler, TaskScheduler, Stage), executor/, TaskContext, BarrierTaskContext
  shuffle-memory           [swept: complete, Spark 4.2.1, core-shuffle-memory.md]
      ...
```

**Then ask the `spark-source-map` skill for that group by name:**

```
sweep core execution-engine
```

Naming the group is what keeps a run finishable. `sweep core` on its own is a request to sweep every group in `core` at once; the skill will stop and ask you to pick one rather than attempt it. Either form is fine — naming the group up front just skips the question.

Each group gets **its own page** — `sweeps/<subsystem-with-slashes-as-dashes>-<group>.md`, e.g. `core-rdd-layer.md`, `sql-catalyst-optimizer.md`. Never merge two groups into one file: `gen_coverage.py` keys the sweep-status table on `(subsystem, group)` and the `group:` field is a scalar, so the second group would be dropped and left showing `⬜ pending`. Filenames are otherwise inert — the generator globs `sweeps/*.md` and reads front matter — but they must be unique.

The sweep-status rows come from `groups.yaml`, which is authoritative for which groups exist. A page's optional `all_groups:` is only a fallback for a subsystem `groups.yaml` does not list. It used to be the primary source, which meant adding a group to an already-swept subsystem silently dropped it from the table — no row at all, not even pending. Keep `all_groups` accurate if you write it, but nothing breaks when it trails.

```yaml
---
subsystem: core
group: rdd-layer
all_groups: [rdd-layer, execution-engine, shuffle-memory, storage-serializer, submit-standalone]
status: complete            # or: partial, when the group's scope isn't fully covered
spark_version: "4.2.1"
concepts:
  - name: broadcast
    topics: [I4, E1]        # learning-path-v2 codes this concept backs
  - name: pair-rdd-functions
    topics: []              # no topic covers this yet — the sweep's product.
    propose:                # gen_coverage.py appends it to learning-path-v2.md
      code: I13
      level: Intermediate
      title: "Pair RDD Aggregations"
      what: "One sentence."
      why: "One sentence."
---
```

### groups.yaml is hand-authored

Nothing generates it — `gen_configs.py` and `gen_coverage.py` only read it. Editing it directly is the only way to change it, and no generator run notices when its scopes drift from the source. Its `_meta` block records the Spark version the scopes were last walked against.

That's what `check_drift.py` is for. It verifies the `_meta` stamp against the catalog, that every subsystem is a real module directory, and that every class and package named in a `scope` still exists **inside that group's modules**. Subsystem names are module paths, so the search is exact rather than guessed.

Those checks are all one direction: does what a scope *names* still exist. The inverse — what exists that no scope names — is `--coverage`:

```bash
python tools/spark_source_map/check_drift.py --coverage
```

This matters because a sweep only walks a group's scope, so **a package no group claims can never be swept**, and its concepts can never surface as `propose:` blocks. The gap hides itself.

It lists only packages **not yet judged**. Once you decide a package is plumbing, record it in `groups.yaml` under `_meta.plumbing` as `<subsystem>:<package>` with a reason, and it is counted rather than reprinted. So the list is normally empty, and anything in it is new code since the last refresh — a real decision, not recurring noise:

```
Every unclaimed package has been judged.
(21 already recorded as plumbing.)
```

Each listed package gets one of three outcomes: extend an existing group's `scope` (the common case, mechanical), record it as plumbing, or — if it is a real concept with no home — a new group, which may imply a new learning-path topic and is therefore a decision for you rather than for the tool.

One trap when extending a scope: a scope token is matched as a path *segment*, and a package counts as claimed when any descendant matches. Writing `unsafe/map/` therefore also claims every `.../util/collection/unsafe/`, silently suppressing an unrelated package from the report. Name a class instead when the path would be too coarse.

**What is checked at which level.** The two directions do not have the same granularity:

| Check | Subsystem | Per group |
|---|---|---|
| `_meta.spark_version` matches the catalog | ✓ | — |
| module directory exists | ✓ | — |
| classes named in a `scope` resolve | ✓ | ✓ (against that group's `modules:`) |
| packages named in a `scope` resolve | ✓ | ✓ |
| unclaimed packages (`--coverage`) | ✓ | ✗ |
| two groups claiming one package (`--coverage`) | — | ✓ |
| claimed package never cited by its sweep (`--sweeps`) | — | ✓ |
| config family cited by no sweep of a fully-swept subsystem (`--sweeps`) | ✓ | ✗ (per-page counts are printed, but the judgement is subsystem-wide) |

`--coverage` joins every group's scope into one string, so a package claimed by *any* group counts as claimed. It will tell you `core` has a hole; it will not tell you which group should own it, or that one group's scope is thin.

`--coverage` also reports the one per-group question that *is* well defined: **two groups claiming the identical package path**. Both sweeps would then walk the same code. A parent/child pair is fine and is not flagged — `sql/core`'s `query-execution` claims `execution/` while `joins-exec` claims `execution/joins/`, and sweeping one does not duplicate the other. Only an exact-path collision counts. Where the sharing is deliberate, set `shared_scope: true` on each group involved and the report labels it declared rather than flagging it; `resource-managers/kubernetes` is the standing example, splitting `k8s/` into `driver-executor` and `auth-networking` by theme.

A general per-group *completeness* score is not well defined. Some groups partition by directory (`sql/core`'s seven groups each take a different `execution/*` child), others by concern *within* one directory — `resource-managers/kubernetes` splits `k8s/` into `driver-executor` and `auth-networking` by theme, not by path. There is no mechanical way to say a themed group covered "enough" of a package, so a ratio threshold would be noise, or would force an unnatural path-based carving.

The falsifiable half of that question *is* checkable, and `--sweeps` checks it: a package a group's scope claims, whose sweep page cites **no file from it at all**, was never opened. That fails when the page says `status: complete`.

```bash
python tools/spark_source_map/check_drift.py --sweeps
```

It resolves each group's scope to real directories, counts the source files under them, and counts how many are named somewhere on the sweep page. The ratio it prints is informational — a sweep names the files carrying a concept, not every file — but zero is a claim the page cannot support. It found two on the first run: `core-submit-standalone.md` declared an `application-registration` concept in its front matter and never wrote the section, leaving `deploy/client/` (`StandaloneAppClient`) unswept, and `deploy/security/` turned out to be claimed by `submit-standalone` while actually being swept by `config-security`.

The same report lists every topic trace sharing a topic code with each sweep, flagging any recorded against a different Spark version — two pages describing the same rules from different releases is a contradiction waiting to be read.

**Config coverage, once a subsystem is fully swept.** Packages are one side of the question; configs are the other, and they are the user-visible surface of everything a subsystem does. So when every group of a subsystem has a page, `--sweeps` also checks that subsystem's configs against the union of its pages — a **whole config family** that appears on none of them is a mechanism nobody wrote up:

```
core  (config surface across every swept group)
    config coverage: 332/546 keys cited (60%), 62/73 families touched
        core-monitoring.md                 cites  123
        core-submit-standalone.md          cites   18
        spark.shuffle.*                      21/56   cited, 35 uncited
        spark.excludeOnFailure.*              1/13   cited, 12 uncited
```

Only a family with **zero** citations fails, and only at three configs or more — a partly-cited family may legitimately hold configs incidental to a concept the page does cover, and one or two configs are weak evidence either way. The ranked list is printed regardless, because a family at `1/13` is where a resweep pays off. Per-page counts locate which page is thin.

This check exists because the config-tie-back rule postdates the earliest sweeps. `core` was 9/9 complete, every page `status: complete`, with 40% of its configs cited nowhere and nothing to notice — the five pages swept on 2026-07-19 predate the rule and are visibly thinner than the later ones. Its first run also found two ownership questions: `spark.log.*` (structured logging, MDC, the Hadoop caller context) was real core surface no group's scope reached, now covered by `monitoring`; and `spark.streaming.dynamicAllocation.*` is declared in core but belongs to the `streaming` subsystem, now recorded in `_meta.config_plumbing`.

Judged-once exclusions go in `groups.yaml` under `_meta.config_plumbing` as `<subsystem>:<key prefix>`, scoped the same way `_meta.plumbing` is — a config excluded for one subsystem stays checkable in the one that owns it.

The rest of per-group completeness is still enforced at sweep time, by the sweeper rather than a script: every config in the group's slice must tie to a concept, and one that doesn't means an area that was never visited. The skill requires that check before a sweep page is written.

Spark 4.x moved classes between modules repeatedly — `StorageLevel` to `common/utils`, the `DataType` hierarchy to `sql/api`. A group can declare `modules: [sql/api]` to name the other modules its classes legitimately live in; that keeps the check strict instead of forcing scopes to stay vague enough to always pass.

Topic and sweep pages carry a `spark_version`. When it trails the catalog, `check_drift.py` warns that `file:line` anchors have likely drifted. Set `version_pinned: "<reason>"` when the older version is deliberate — the Iceberg and Delta traces pin to 4.1 because neither ships a Spark 4.2 module.

### Editing groups.yaml

Adding a group, extending a scope, or recarving a subsystem. All by hand — no generator writes this file.

**Or just ask the skill: `regroup core`.** The `spark-source-map` skill runs this whole loop — survey, propose, edit, check, regenerate, sync the tables, commit — and stops only for the editorial call of what deserves a group. Same for a release: "Spark 4.3 is out" runs the runbook below. The steps here are for doing it by hand, and for knowing what the skill should have done.

**1. Decide what changes.** `--coverage` tells you where the holes are; `--list-groups` shows the current carving and what has already been swept. A new group is warranted when a real body of code has no owner (`sql/core/scripting/` backing topic I12, say); extending an existing scope is right when the code belongs to a group that simply never named it.

**2. Edit the YAML, watching two traps.**

- **Numbers must ascend** within a subsystem. A new group goes last unless you renumber.
- **Inserting after a `scope:` line orphans the following `description:` onto your new group**, producing a duplicate key. `yaml.safe_load` accepts this silently and keeps the last one. Insert after the group's `description:` line, not after its `scope:`.

Verify with a duplicate-key-aware parse before moving on:

```bash
python -c "
import yaml, collections, sys
class D(yaml.SafeLoader): pass
def nodup(l, n, deep=False):
    ks = [l.construct_object(k, deep=True) for k, _ in n.value]
    d = [k for k, c in collections.Counter(ks).items() if c > 1]
    if d: sys.exit(f'DUPLICATE KEYS: {d}')
    return yaml.SafeLoader.construct_mapping(l, n, deep)
D.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, nodup)
g = yaml.load(open('docs/reference/spark-source-map/groups.yaml', encoding='utf-8'), Loader=D)
print(sum(len(v) for k, v in g.items() if not k.startswith('_')), 'groups, no duplicate keys')"
```

**3. Name real classes in the scope, then let the checker prove it.**

```bash
python tools/spark_source_map/check_drift.py
```

Write the classes you actually mean — `WholeStageCodegenExec`, not "Whole-Stage CodeGen" — because a name is what makes the scope checkable. Expect to be wrong: the last five scopes written here named four classes that were in a different module or misspelled. When a class legitimately lives elsewhere, add that module to the group's `modules:` list rather than vaguening the scope.

**4. Re-run coverage.**

```bash
python tools/spark_source_map/check_drift.py --coverage
```

Confirms the change closed the gap you meant, and flags an identical-path collision with another group if you created one.

**5. Bump `_meta`** — `spark_version` and `verified_at` — if you re-walked scopes against a checkout. Note in `_meta.note` what changed and why, since nothing else records the reasoning.

**6. Regenerate and sync.** Both generators consume `groups.yaml`, so both must run:

```bash
python tools/spark_source_map/gen_configs.py   # renders group scopes into configs/index.md
python tools/spark_source_map/gen_coverage.py  # adds the group's row to index.md
```

`gen_configs.py` is easy to forget here — it looks like a catalog-only tool, but `configs/index.md` prints each subsystem's groups and their scopes, so editing `groups.yaml` without re-running it leaves that page describing the old carving. New groups appear in the sweep-status table as `⬜ pending` automatically. Then update the "Sweepable subsystems" table below — the skill's copy was removed in favour of `--list-groups`, so this README holds the only hand-copied one left, and it drifts the moment you add a group. Check it against the file:

```bash
python -c "
import yaml, re
g = yaml.safe_load(open('docs/reference/spark-source-map/groups.yaml', encoding='utf-8'))
rd = open('README.md', encoding='utf-8').read()
for s, v in g.items():
    if s.startswith('_'): continue
    m = re.search(r'^\|\s*\`' + re.escape(s) + r'\`\s*\|([^|]*)\|', rd, re.M)
    want = [x['name'] for x in v]
    got = [t.strip() for t in m.group(1).split(',')] if m else None
    if got != want: print('DRIFT', s, got, '!=', want)
print('table checked')"
```

**7. Commit `groups.yaml` and the regenerated `index.md` together**, so the carving and the rendered matrix never disagree in history.

### When a new Spark version ships

Work in this order — each step feeds the next, and steps 3–4 are the ones that catch silent breakage.

**1. Move the checkout to the new tag.**

```bash
git -C C:/opt/learn/spark/repos/spark fetch --tags
git -C C:/opt/learn/spark/repos/spark checkout v<new>
```

Do this first. Everything downstream reads whatever is checked out, and none of it warns when that isn't what you meant.

**2. Regenerate the config catalog.**

```bash
python tools/spark_source_map/gen_configs.py
python -m pytest tools/spark_source_map/
```

Read the printed summary. Config count should be **> 1000** and in the same ballpark as last release — a sharp drop means a parser regression against new source syntax, not a shrinking Spark. If `unparsed` climbs above ~5, open `catalog.yaml`'s `unparsed:` block and confirm they are genuinely hard cases. Never hand-edit the catalog.

**3. Check for drift, and fix what it names.**

```bash
python tools/spark_source_map/check_drift.py
```

This is the step that earns the release. Spark moves classes between modules every major version — 4.x moved `StorageLevel` to `common/utils` and the `DataType` hierarchy to `sql/api` — and a `groups.yaml` scope naming a relocated class is prose, so nothing else notices. For each error: add the owning module to that group's `modules:` list, or fix the name. Then bump `_meta.spark_version` and `_meta.verified_at` in `groups.yaml` so the stamp matches the catalog and the checker goes green.

Warnings about topic and sweep pages recorded against the old version are advisory. They mean the anchors on those pages likely moved.

Then run the two inverse checks. `--coverage` names packages no group claims — new code in the release usually shows up here first. `--sweeps` names what an already-swept group never wrote about, from both sides: packages its own scope claims but the page never cites, and — once every group of a subsystem is swept — config families no page mentions. A release does both to you at once: new packages under an existing scope, and new configs under an existing family. Either turns a `status: complete` page into an overclaim, and this is the only thing that notices.

```bash
python tools/spark_source_map/check_drift.py --coverage
python tools/spark_source_map/check_drift.py --sweeps
```

**4. Regenerate the coverage matrix.**

```bash
python tools/spark_source_map/gen_coverage.py
```

**5. Re-resolve the anchors mechanically, then decide what to re-trace.** The warnings from step 3 list every page whose anchors predate the new release. Never find-and-replace the tag in the URLs: line numbers drift heavily between releases (26 of 33 anchors moved for B3 between 4.1.2 and 4.2.0; across the whole corpus a two-release move relocates roughly 40% of 1300+ anchors), and a stale anchor still renders perfectly on GitHub while pointing at the wrong code.

```bash
python tools/spark_source_map/refresh_anchors.py --to v<new>          # dry run first
python tools/spark_source_map/refresh_anchors.py --to v<new> --apply
```

This reads each anchor's line *as it was at the version the page records*, finds that line in the new version, and rewrites the URL, the `#L`, and every `:N` in the label. Anything it cannot resolve is reported and left alone, and a page with unresolved anchors keeps its old `spark_version` so it stays flagged. `version_pinned` pages are skipped.

That handles the bookkeeping, **not the meaning**: a resolved anchor points at the same line of source, and says nothing about whether the prose around it is still true. Read the diff, and re-trace properly wherever the code moved a long way, resolved "via declaration", or where the release changed behaviour. Then update each page's `traced_at` and refresh-log row.

**6. Reconcile the prose layers.**

- `docs/learning-path-v2.md` header — bump **Updated**, **Current Spark stable**, and the maintenance lines; note what changed in the new release and which topics it touches. (v1 is frozen: do not update it.)
- `docs/spark-book/index.md` — chapters written against the old version need their status reviewed. Distinguish **wrong** (a changed default, a dropped requirement) from merely **incomplete** (new surface not yet covered): mark the first 🔄 and fix it before trusting the chapter, and treat the second as safe to read as-is. Every chapter also carries a `Spark <version>` line in its header.
- `README.md` — the "Targets Spark X" line at the top.

**7. Commit the catalog, `groups.yaml`, `index.md`, and any re-traced pages together**, so the source map and the path never disagree in history.

**Where the tools look for the Spark checkout.** `gen_configs.py` defaults to `C:/opt/learn/spark/repos/spark`, overridable with `--source` or the `SPARK_SRC` environment variable. `check_drift.py` and `refresh_anchors.py` instead read `_meta.source_root` from `groups.yaml`, also overridable with `--source` — so moving the checkout means editing that one field, not chasing an environment variable.

> **Check the checkout before regenerating.** The catalog records whatever it parsed in `meta.spark_version`, with no warning if that isn't what you meant. A checkout left on `master` yields a `5.0.0-SNAPSHOT` catalog that looks perfectly valid. To target a release: `git -C C:/opt/learn/spark/repos/spark checkout v4.2.1`.

### Sweepable subsystems

This table is hand-copied from `groups.yaml` and is the last such copy left — it goes stale the moment a subsystem is regrouped. For the live carving, plus each group's scope and whether it has already been swept, run `python tools/spark_source_map/gen_coverage.py --list-groups`.

| Subsystem | Groups |
|---|---|
| `sql/catalyst` | analysis, optimizer, planner, expressions, types-parser, framework |
| `sql/core` | query-execution, joins-exec, adaptive, datasources, agg-window-exchange, python-arrow, streaming-exec, classic-api, sql-scripting |
| `core` | rdd-layer, execution-engine, shuffle-memory, storage-serializer, submit-standalone, monitoring, config-security, rpc-resources, api-bridge |
| `sql/pipelines` | graph, autocdc, pipeline-runtime |
| `sql/connect` | client-server, declarative-pipelines |
| `resource-managers/kubernetes` | driver-executor, auth-networking |
| `resource-managers/yarn` | am-executor |
| `sql/hive` | hive-metastore |
| `streaming` | dstream |
| `connector/kafka-0-10` | consumer |
| `connector/kafka-0-10-sql` | source-sink |
| `connector/profiler` | async-profiler |

Order by discovery yield, not by what the book needs next: `sql/catalyst` and `sql/core` first, being the densest in configs and in concepts per file. A group whose concepts back no written chapter is still worth sweeping — often the chapter is missing *because* that code has never been mapped.

**Config counts are deliberately not repeated here.** The sweep-status table in `docs/reference/spark-source-map/index.md` is generated from `catalog.yaml` on every `gen_coverage.py` run, so it is always current; a copy in this file is a second number to maintain, and it rotted last time (this section carried v4.1.2 counts well past the 4.2.0 refresh, and disagreed with its own prose). Counts also say where a config is *declared*, not where the feature runs — nearly every SQL config is declared in `sql/catalyst`'s `SQLConf.scala`, so `sql/core` and `sql/pipelines` show none at all while holding the physical execution behind most of what Spark does.

Two subsystems are not where their name suggests:

- **Structured Streaming is not in `streaming`.** That module is DStream only. Structured Streaming executes in `sql/core` (`execution/streaming/runtime/`) and is covered by the `sql/core — streaming-exec` group.
- **DataSource V2 spans two modules** by design — logical relations in `sql/catalyst`, ~87 physical exec classes in `sql/core`.

Group definitions live in `docs/reference/spark-source-map/groups.yaml`.

Topic traces and source sweeps are LLM-driven, one unit at a time, via the `spark-source-map` skill — see "Driving it from Claude Code" above for the phrasings and for when it stops to ask.

## Fetching vendor pages

Certification pages, training catalogs, and release notes are JavaScript-rendered; a plain fetch returns a login shell or silently drops the exact numbers (question counts, domain weights, versions). `scripts/fetch_page.py` drives system Chrome via Playwright and saves verbatim text:

```bash
python scripts/fetch_page.py "<url>" --slug <slug> --timeout 45000
# Output: cache/web/<slug>.txt  (gitignored scratch)
```

Needs `pip install playwright` once — no browser download, it uses the installed Chrome. Used when re-verifying the learning path against current cert and release facts.

## Adding a new chapter's notes

Reading notes for an external book:

1. Edit `docs/books/<slug>/chapters/<NN>-<slug>.md`.
2. Nav is already wired in `zensical.toml`.
3. Flip the row to ✅ in `docs/books/<slug>/index.md`.
4. Update `docs/topics/index.md` backlog with any topics the chapter touches.
5. Append new terms to `docs/reference/glossary.md` with source attribution.

A synthesized chapter in the book itself is a different job — it blends every source read on one learning-path topic. Use the `spark-book` skill; it handles the chapter arc, the index and nav wiring, and the glossary sync. Zensical has no page auto-discovery, so **any** new page must be added to `nav` in `zensical.toml` or it won't appear.
