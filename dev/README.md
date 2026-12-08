# dev/

Code for unit tests, stats and the environment reader for tunables. Tests and the tunables
reader are compiled only for tests and `--features tunables`. Stats are compiled in every build,
so that their updates are type-checked, but they run only with `detailed-stats` (and in their
crate's tests): without it the compiler removes them.

## Layout

```text
dev/
├── README.md                this file
├── check_layout.py          the layout check
├── config/tunables.rs       environment reader for tunables (only with --features tunables)
├── stats/                   the real stats module of ggcat-logging (only with detailed-stats)
└── <crate dir>/<module path>/
    ├── <name>.rs            a module's tests (usually `tests.rs`), or
    ├── <name>/mod.rs        the same, when the tests have child modules (beside mod.rs)
    └── stats.rs             a module's diagnostic counters and their reports
                             (`diagnostics.rs` where `stats` is taken, as by the
                             `ggcat_logging::stats` macro in a crate root)
dev/<crate dir>/integration/<name>.rs
                             an integration test of the crate (what `crates/<dir>/tests/` would hold)
dev/<crate dir>/benches/<name>.rs
                             a benchmark of the crate (what `crates/<dir>/benches/` would hold)
```

The path under `dev/` mirrors the path under `crates/`, with `src/` dropped:

| Source file | Its tests |
|---|---|
| `crates/io/src/varint.rs` | `dev/io/varint/tests.rs` |
| `crates/io/src/memstorage/memvarint.rs` | `dev/io/memstorage/memvarint/tests.rs` |
| `crates/hashes/src/lib.rs` | `dev/hashes/tests.rs` |
| `crates/x/src/a/mod.rs` | `dev/x/a/tests.rs` |

`<crate dir>` is the folder name under `crates/` (for example `simd-accel`), not the package name.

## Integration tests

A crate's integration tests (built as their own crate against its public API) live in
`dev/<crate dir>/integration/`, each named in the crate's `Cargo.toml`:

```toml
[[test]]
name = "simd_equivalence"
path = "../../dev/io/integration/simd_equivalence.rs"
```

They run as before: `cargo test -p ggcat_io --test simd_equivalence`.

Benchmarks likewise live in `dev/<crate dir>/benches/`, each named with its path in a
`[[bench]]` entry:

```toml
[[bench]]
name = "parse-bench"
path = "../../dev/simd-accel/benches/parse-bench.rs"
harness = false
```

They run as before: `cargo bench -p ggcat_simd_accel --bench parse-bench`. No crate keeps a
`tests/` or `benches/` folder; the layout check reports one.

## Hooks

A source file keeps its tests attached with one hook, at file level:

```rust
#[cfg(test)]
#[path = "../../../dev/io/varint/tests.rs"]
mod tests;
```

- The number of `../` is the depth of the source file's folder below the repository root
  (`crates/io/src/` is three levels deep).
- The tests stay a child module, so `use super::*;` and private fields work as before. Keep the
  module's name and visibility (`pub(crate) mod tests` when other modules import it).
- Never put a hook inside an inline `mod m { ... }`: rustc then resolves the path through a folder
  `<file stem>/m/` that does not exist.
- A file loaded through `#[path]` resolves its own `mod child;` next to itself, as a `mod.rs` does.
  Tests with child modules therefore live in `<name>/mod.rs`, with the children beside it.
- Test-only helper methods go in an `impl` block in the test file, not in the source file.

When test-only code must live inside a function body (fields that record what happened), give the
struct a `probe: Probe` field. The owning module declares
`#[cfg(not(test))] #[derive(Default)] struct Probe;` with empty `#[inline(always)]` methods, and
`#[cfg(test)] use tests::Probe;`. The test file defines the real `Probe`. Each site is then one
line, such as `self.probe.record_group(&group)`. Shorter test-only lines may stay inline under
`#[cfg(test)]`.

## Tunables

Settings live in the `tunables!` block of `crates/config/src/lib.rs`:

```rust
tunables! {
    /// Doc comment.
    #[min = 1]
    #[max = 16]
    pub const MAX_BUCKETS_COUNT_LOG: usize = 13;
}
```

- Optional attributes, in this order: `#[min = v]`, `#[max = v]`, `#[env = "NAME"]` (the variable
  is `GGCAT_<NAME>` otherwise).
- Read a tunable as `*config::NAME`. In a normal build it is a constant; with
  `--features tunables` it is read from the environment once per process.
- A constant can be a tunable only if it is a setting (not an identifier or a format bit), it has a
  use, and no use needs a compile-time value (array lengths, const generics, other constants'
  initializers). Read tunables in constructors and `from_config` functions, not in hot loops.
- Bounds between tunables go in `check_tunables()` in the same file.
- Variables read only by tests use the prefix `GGCAT_TEST_`. Any other unknown `GGCAT_*` variable
  is reported as a startup warning.

## Stats

- `stats!(...)` statements compile to nothing without the `detailed-stats` feature. Use them for
  process-wide records. Each thread records into its own shard, so no lock is shared between the
  threads that record; `write_stats` merges the shards.
- Per-instance diagnostic counters live in a struct in `dev/<crate>/<module>/stats.rs`, hooked
  with no `#[cfg]`, and are updated with a one-line `stat!(self.stats.x += 1)`, which expands to
  `if STATS { ... }`: type-checked in every build, removed by the compiler without
  `detailed-stats`. In `minimizer_bucketing`, `lz_superkmers::STATS` is
  `ggcat_logging::STATS || cfg!(test)`, as its tests check counters.
- A counter that production reads (the algorithm, a check, or a log line a test parses) is not a
  diagnostic: it stays a plain field next to the code that uses it.

## Commands

All from the repository root.

```sh
cargo test --workspace                                   # all tests
cargo test --workspace --features ggcat-api/tunables --lib -- tunables_env   # tunables parser tests
cargo build --release --features detailed-stats -p ggcat_cmdline            # stats build
cargo build --release --features tunables -p ggcat_cmdline                  # sweep build
GGCAT_MIN_AVERAGE_CAP=6000 target/release/ggcat build ...                   # one sweep point
python3 dev/check_layout.py                              # layout check, before reporting work done
```

A sweep build logs `Settings mode: tunables` and each override with its default. Confirm a sweep's
winning value with a normal build in which the constant is edited.
