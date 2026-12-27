# Skip links on divergent histories

Two branches with 1,000 independent edits each took **2,000 event reads with direct parents, 1,127 with links on the local branch, and 56 with links on both branches**. The walk found the same common ancestor each time.

Distance since the fork matters more than total history length. Siblings at generation 1,000 need just two reads in the comparison-only walk. At the other extreme, 64 separate fork-and-merge cycles on each side forced a full DAG comparison immediately.

Which side has the index matters. When the incoming branch had 1,000 edits and the local branch had 23, local links alone saved no reads. Reversing those lengths reduced the local-only cost from 1,023 reads to 69. A peer that can supply usable links for a long incoming branch could make a substantial difference.

## What the numbers measure

Each mode column gives **event reads / median microseconds**. Reads count calls to `GetEvents::get_event`, including repeated calls. The counter runs outside timed samples. All modes use the deterministic in-memory event source from `event_dag.rs`. No disk or network I/O is simulated.

- **Full** runs the existing `event_dag::compare`. It also validates known generation claims and prepares data for replay. Its budget is at least the number of events in the fixture.
- **Parents** aligns the tips by generation and follows direct parents. It reports the relation and exact common frontier for divergent clocks, or both roots for disjoint clocks.
- **Local** adds links on the comparison side only, modeling a resident history and an incoming branch with no index. The walk can jump down a taller local branch directly. After alignment it can probe ahead on the unindexed side to match the nearest local jump. It waits one stride before attempting this to avoid reading past short forks.
- **Both** makes links available on both sides. At equal height it takes the longest jump whose destinations are at the same generation and still differ. Equal destinations could be older than the nearest common ancestor, so it tries a shorter jump or takes one parent step.

Compare **Parents** against **Local** and **Both** to isolate the effect of indexing. The full comparator does additional work. A caller that needs every intervening operation for replay still has to retrieve those operations.

## Divergent cases

The first two rows share 999 and 997 generations respectively and then add one or three edits per branch. The balanced and uneven rows start with 137 shared events. The uneven rows have 1,000 edits on one branch and 23 on the other.

| Case | Full | Parents | Local | Both | Parents time / Both time |
| --- | ---: | ---: | ---: | ---: | ---: |
| `deep_siblings` | 3 / 5.37 | 2 / 0.166 | 2 / 0.162 | 2 / 0.164 | 1.0× |
| `short_fork` | 7 / 9.10 | 6 / 0.432 | 6 / 0.479 | 6 / 0.513 | 0.8× |
| `balanced_100` | 201 / 195 | 200 / 12.9 | 137 / 9.68 | 38 / 3.09 | 4.2× |
| `balanced_1000` | 2001 / 2153 | 2000 / 143 | 1127 / 81.9 | 56 / 4.81 | 29.7× |
| `incoming_long` | 1024 / 1657 | 1023 / 68.6 | 1023 / 67.9 | 33 / 2.91 | 23.6× |
| `local_long` | 1024 / 1053 | 1023 / 68.2 | 69 / 5.32 | 33 / 2.93 | 23.3× |
| `criss_cross` | 1141 / 1474 | 1143 / 358 | 711 / 321 | 189 / 283 | 1.3× |
| `merge_heavy_64` | 385 / 405 | 387 / 406 | 387 / 411 | 387 / 423 | 1.0× |

The criss-cross case has two independent merges of the same two tips, then 500 more edits on each side. Shortcuts remove most of the tail reads. Finding **both** maximal common ancestors still requires the general comparison, which dominates the remaining in-memory time.

If callers only need to rule out a strict extension, distinct single tips at the same verified, unsaturated generation already rule it out. Finding the exact common frontier or distinguishing disjoint roots requires additional information.

## Existing scenarios and linear control

The original diamond benchmarks compare the two children of the final shared parent. The wide cases compare a merge to the root. The disjoint cases have independent roots. The added `linear_gap_9900` case compares generations 10,000 and 100 on one chain.

| Case | Full | Parents | Local | Both | Parents time / Both time |
| --- | ---: | ---: | ---: | ---: | ---: |
| `diamond_4` | 3 / 6.09 | 2 / 0.167 | 2 / 0.166 | 2 / 0.168 | 1.0× |
| `diamond_16` | 3 / 6.15 | 2 / 0.172 | 2 / 0.174 | 2 / 0.169 | 1.0× |
| `diamond_64` | 3 / 5.79 | 2 / 0.169 | 2 / 0.168 | 2 / 0.166 | 1.0× |
| `linear_10` | 9 / 7.32 | 9 / 0.625 | 9 / 0.616 | 9 / 0.606 | 1.0× |
| `linear_100` | 99 / 79.8 | 99 / 6.72 | 99 / 6.81 | 18 / 1.66 | 4.0× |
| `linear_1000` | 999 / 870 | 999 / 69.0 | 999 / 69.0 | 27 / 2.58 | 26.7× |
| `linear_gap_9900` | 9900 / 10562 | 9900 / 742 | 9900 / 710 | 18 / 1.71 | 433.5× |
| `wide_4` | 5 / 4.72 | 6 / 4.89 | 6 / 5.10 | 6 / 5.17 | 0.9× |
| `wide_16` | 17 / 15.6 | 18 / 15.4 | 18 / 15.0 | 18 / 14.9 | 1.0× |
| `wide_64` | 65 / 55.6 | 66 / 56.1 | 66 / 56.2 | 66 / 57.1 | 1.0× |
| `disjoint_10` | 20 / 19.6 | 20 / 1.46 | 20 / 1.44 | 20 / 1.42 | 1.0× |
| `disjoint_100` | 200 / 190 | 200 / 13.6 | 128 / 9.28 | 38 / 3.20 | 4.2× |

## Correctness checks

Before timing, the harness checks the generation-only and both indexed variants against the existing comparator on 588 fork and merge cases. Shared prefixes end at 9, 10, 11, 99, 100 or 101 events. Each tail independently has 0, 1, 9, 10, 11, 31 or 100 events, both with and without a pair of concurrent merges. All matched, including the full set of maximal common ancestors for divergent results. It also checks each timed case separately.

## Limits of the experiment

The index uses the branch's default intervals of 10, 100, 1,000 and 10,000. The benchmark builds it before timing, using only single-parent paths. A link can land on a merge but can never pass over one. This is stronger than the current storage guarantee that the destination is an ancestor. A parent hidden inside a jump could otherwise change the answer. Multi-tip clocks, saturated generations and unresolved merges go through the existing comparator. The extra reads at a merge include rereading the tips during this handoff.

The prototype assumes complete, trustworthy fixtures. The measured times include in-memory link lookups. They exclude building or validating the index, storage metadata I/O and transmitting links. Two-sided coverage models links available for each branch, whether built locally or supplied separately. Current local metadata does not guarantee that coverage. These results do not establish a need to change event identity.

## Reproduce

Run from the repository root with the history storage changes present.

```sh
ANKURAH_SKIP_LINKS=1 cargo bench --locked -p ankurah-core --features bench-internals --bench event_dag -- \
  skip_links --warm-up-time 0.3 --measurement-time 0.8 --sample-size 30 --noplot
```

Use `-- --test skip_links` after the bench name for just the correctness checks and read counts. Criterion writes medians in nanoseconds to `target/criterion/skip_links_<case>/<mode>/new/estimates.json`. The two runs used Rust 1.102.0-nightly (20fe935d5) on macOS 26.7.3 arm64. The table reports the second run. Read counts matched across runs. Treat small timing differences as noise.
