# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Changed
- Orb setup now installs pinned `cargo-release` 1.1.7 and PowerShell 7.7.0 so the release workflow and `release-check.ps1` run in orbs.
- `release-check` verifies packages in a temporary target directory that it deletes afterward. Packaged crates ignore the workspace profile, so that build is a separate ~4 GB full-debug-info copy of the dependencies that used to stay in `target/`.
- Orb setup runs `cargo clean` (workspace, WASM, and example crates) when the Rust toolchain changes, since a new `rustc` leaves every existing artifact stale.
- Ignored the lockfiles `release-check` generates for the standalone `examples/api-demo` crates; they no longer block `cargo release` as uncommitted changes.

## [0.30.3] - 2026-11-28

### Changed
- `release-check` now packages and verifies all four publishable crates in one multi-package `cargo package` run, so `readstat-sys`, `readstat`, and `readstat-cli` are verified before their dependencies exist on crates.io instead of being downgraded to warnings.
- Compiled the integration tests into one `integration_tests` binary instead of one binary per file, cutting a full test build from ~21 GB of test binaries to ~0.5 GB. Dependencies now build with line-table debug info only, halving the remaining binary size; a cold all-feature workspace test build takes ~4 minutes and ~3.5 GB on a 2-vCPU orb.
- Sped up orb setup: skip `apt-get` when packages are present, download pinned `mdbook` and `cargo-deny` binaries instead of compiling them, install the MSRV toolchain, and pre-fetch crates and warm the test build so new orbs start ready.
- Removed the `homepage` manifest field, which Cargo 1.100 flags as redundant with `repository`.

### Fixed
- Updated `url` to 2.5.9 (and `form_urlencoded` to 1.2.3) for RUSTSEC-2026-0592, a stack overflow in `Url::origin()` on nested `blob:` URLs, pulled in by DataFusion.
- Upgraded the SAS Explorer browser test's Playwright pin from 1.54.0 to 1.65.2; 1.54 cannot install Chromium on the Ubuntu 26.04 `ubuntu-latest` CI runners.
- Updated `Cargo.lock` (and the standalone `readstat-wasm` lockfile) to clear RustSec advisories: Arrow/Parquet 58.3.0 → 58.4.2 (pulls `thrift` 0.17 → 0.23), `tokio` 1.54.1, `zstd`/`zstd-safe`/`zstd-sys`, and `libz-sys` 1.1.33. `cargo-deny` now allows the ISC license (build-time `libloading` via `bindgen`) and ignores the `chrono` unmaintained notice, which Arrow and DataFusion still require.
- Restored the workspace build on the declared MSRV (1.88): `readstat-tests` used a multi-line inline TOML table, which Cargo 1.88 cannot parse.
- Marked `readstat-sys`'s link-only `libz-sys` and `readstat-iconv-sys` dependencies as used, silencing Cargo 1.100's `unused_dependencies` false positive in packaged builds.

## [0.30.2] - 2026-09-01

### Fixed
- Made Windows binding regeneration install pinned LLVM 21.1.8 directly from the official LLVM GitHub release instead of relying on Chocolatey's package feed.

## [0.30.1] - 2026-08-13

This release bumps `readstat-sys` to 0.6.0 for the updated ReadStat C ABI.

### Added
- Added support for SAS7BDAT files containing deleted rows; deleted observations are excluded from metadata row counts, row offsets, and parsed data.
- Added raw ReadStat bindings for SAS informats and XPORT v8 informat reading and writing.

### Fixed
- Updated the vendored ReadStat `dev` snapshot from `3c68974` to `da9fcaa`, including parser guards for corrupt SAS numeric widths and row-offset underflow.

## [0.30.0] - 2026-08-13

### Added
- Added browser-local CSV, NDJSON, Parquet, and Feather downloads to SAS Explorer, including selected-variable and bounded row-range exports with browser/PyArrow round-trip coverage.
- Added stateful, pull-based Arrow IPC ingestion for SAS Explorer SQL, with retained input and metadata, 10,000-row batches, and DuckDB backpressure instead of a complete intermediate Parquet buffer.

### Changed
- Updated `num-derive` from 0.4 to 0.5 after validating the workspace and standalone WASM crate.

### Fixed
- Hardened fuzz harness metadata validation for invalid variable and row counts.
- Corrected dependency update reporting so a transitive constraint cannot be reported as a successful lockfile update.

## [0.29.1] - 2026-07-30

### Added
- Added the browser-local SAS Explorer to GitHub Pages with searchable metadata, bounded previews, operation progress, type-colored columns, explicit dataset replacement, and an expanded view for wide tables.

### Changed
- Documented the precision limits of SAS 8-byte numeric datetime values and strengthened generated date, datetime, and time fixtures with value-level precision checks.

### Fixed
- Corrected SAS temporal format recognition to use concrete format names and widths, including `DTMONYY`, instead of documentation placeholders that are not executable SAS formats.
- Preserved metadata-defined columns that contain only missing values in SAS Explorer previews.

## [0.29.0] - 2026-07-28

This release also bumps `readstat-sys` to 0.5.2 and `readstat-iconv-sys` to
0.4.2 for their vendored C updates.

### Added
- Added bounded, transactional parallel CSV and NDJSON writers and native parallel Parquet column encoding while preserving deterministic row order.
- Added a canonical versioned WASM release bundle with checksums and a borrowed `readstat_last_error()` ABI that exposes parser, serialization, writer, and panic errors to JavaScript callers.
- Added reproducible large-file benchmark tooling and a separate design for a minimal local-only SAS Explorer compatibility proof on GitHub Pages.

### Changed
- Made bounded parallel writing the default for CSV, NDJSON, and Parquet file output. Added `--serial-write` for unusually wide or memory-constrained datasets; Feather, stdout, and SQL output remain sequential.
- Routed default CLI conversions through one ReadStat parser and a bounded ordered batch pipeline instead of parser-per-partition prefix rescans.
- Updated the vendored ReadStat development snapshot from `3add3a5` to `3c68974`, adding allocation-failure checks in SAS and other parser/writer paths.
- Updated vendored win-iconv from `9d16924` to `70a279d`, including a fix for undefined signed left shifts during UTF-32 conversion.
- Kept Arrow and Parquet at 58 because DataFusion 54 does not support Arrow 59.

### Fixed
- Contained Rust panics at ReadStat callback and WASM export boundaries, represented unknown row counts explicitly, used ReadStat's combined missing-value predicate, and bounded string preallocation for hostile or very wide metadata.
- Preserved native WASM errors in Node and browser wrappers while making temporary input, output, string, and binary allocation cleanup exception-safe.
- Fixed zero-row conversion behavior, transactional staging cleanup, destination preservation, writer poisoning, and minimal-feature/Emscripten CI compilation.

### Removed
- Removed the deprecated CLI `--parallel` parser-per-partition reader and the temporary `--parallel-write` opt-in flag. Public low-level row-offset APIs remain available.
- Removed the slower temporary-Parquet-file merge path that decoded and re-encoded its own output.

## [0.28.0] - 2026-07-26

### Changed
- Made DataFusion SQL support opt-in for `readstat-cli` to restore a substantially smaller default binary. `cargo install readstat-cli --features sql` retains `--sql` and `--sql-file`; the `readstat` library's defaults are unchanged. Official release candidates now build only the CLI package so workspace feature unification cannot accidentally include SQL.

## [0.27.0] - 2026-07-25

### Changed
- Split GitHub Actions by lifecycle into focused CI, safety, release, bindings, fuzzing, and Pages workflows. Superseded PR work is canceled, binding regeneration is input-sensitive, and release candidates now build in parallel with validation before a single all-or-nothing publication step.
- Updated the README CLI capture to demonstrate the canonical `convert` subcommand and extension-based output format inference.

### Fixed
- Made metadata output handle an early-closed stdout pipe without panicking, and made stderr diagnostics best-effort so a closed diagnostic stream cannot abort conversion or alter runtime error exit codes.
- Fixed release version validation when a crate declares the same sys dependency under both normal and build dependency sections.

## [0.26.0] - 2026-07-23

### Added
- Added `CONTRIBUTING.md` as a concise workspace orientation map and expanded equivalent Unix/Windows release gates for the book, advertised API examples, WASM, packaging, and dependency policy.
- Added a required Emscripten CI build for the standalone `readstat-wasm` crate.

### Changed
- Redesigned the primary library surface around `ReadStatReader` (path/bytes/mmap, selection, metadata/read/chunks/visit) and `WriteConfig` plus schema-bound `ReadStatWriter`; SQL sync and async APIs are enabled by default.
- Made `readstat convert` canonical, with extension-based output inference, CSV stdout when output is omitted, strict extension/format validation, and diagnostics on stderr.
- Strengthened normal and tag CI so all-feature verification and advertised examples pass before release artifacts are produced.
- Made writer finalization consume the writer and publish fully finalized filesystem output from a same-directory staging file; failed conversion preserves an existing destination, and overwrite refusal remains race-free.
- Added a discoverable bounded SQL input channel constructor; channel-backed async SQL no longer blocks Tokio workers, and async output encoding runs on a blocking worker with bounded backpressure.

### Fixed
- Reconciled release documentation around explicit tag pushes and `--allow-dirty` publishing of vendor-prepared sys crates.
- Fixed writer row counts, zero-row output finalization, metadata parse rollback, zero-sized offset chunks, broken-pipe handling, and ineffective CLI option combinations.

## [0.25.1] - 2026-07-13

Bumps `readstat` and `readstat-cli` to 0.25.1; `readstat-sys` to 0.5.1; `readstat-iconv-sys` to 0.4.1 (both sys crates' build scripts changed behavior — see the bindings regeneration note under Changed).

### Added
- MSRV (`1.88`) is now CI-enforced: a new `msrv` job in `main.yml` type-checks the workspace on the exact `rust-version` toolchain, and `scripts/release-check.sh` / `.ps1` run the same check locally when that toolchain is installed.

### Fixed
- `execute_sql_and_write_stream` now writes a valid empty output file (header-only CSV, empty Parquet/Feather/NDJSON) carrying the result schema when a query returns zero rows, matching the buffered `execute_sql` path; previously no output file was produced at all.
- The CLI's `preview` and `data` subcommands now surface a corrupt header reporting a negative row count as an error instead of wrapping it to ~4 billion rows.
- The library's CSV-to-stdout header write no longer panics on a closed pipe (e.g. piping into `head`); it surfaces a normal I/O error instead.
- The `--parallel --parallel-write` Parquet path now prints the same "In total, wrote N rows" summary as the sequential write path.

### Changed
- Regenerating the checked-in per-target bindings now requires setting `READSTAT_REGEN_BINDINGS=1` in addition to `--features buildtime_bindgen` (both `readstat-sys` and `readstat-iconv-sys`). The feature alone only writes to `OUT_DIR`, so a workspace-wide `--all-features` build can no longer silently rewrite committed bindings with output from whatever `libclang` is installed locally. CI's `regen`/`regen-iconv` jobs set the variable.
- Scope docs (crate READMEs, rustdoc, ARCHITECTURE.md) now state explicitly that SPSS/Stata support in the high-level crates is a possible future addition but not planned at this time, and point to the `readstat-sys` bindings, which already expose the complete SPSS/Stata C API.

## [0.25.0] - 2026-07-12

Bumps `readstat` and `readstat-cli` to 0.25.0; `readstat-sys` to 0.5.0; `readstat-iconv-sys` to 0.4.0.

### Added
- `x86_64-pc-windows-gnu` is now a first-class target: dedicated pre-generated bindings (`bindings_windows_gnu_x86_64.rs` — the MSVC and GNU ABIs differ in C enum signedness), `consume`/`regen` CI coverage on Windows runners with the MinGW toolchain, and build instructions for native MSYS2 and Linux cross-compilation in `docs/BUILDING.md`.
- Character-encoding test coverage: WINDOWS-1251 and EUC-TW variants of `messydata.sas7bdat`, derived reproducibly by `crates/readstat-tests/util/create_encoding_variants.py`, with tests asserting real iconv conversion (Cyrillic output) and the Windows-specific unsupported-charset behavior.

### Changed
- **Windows licensing**: `readstat-iconv-sys` now vendors [win-iconv](https://github.com/win-iconv/win-iconv) (public domain) instead of GNU libiconv (`LGPL-2.1-or-later`). Statically linked Windows binaries no longer carry LGPL §6 obligations; every crate and artifact is now plain MIT. The crate license field changed from `LGPL-2.1-or-later AND MIT` to `MIT`.
- On Windows, `sas7bdat` files in encodings with no Win32 codepage (e.g. EUC-TW, ISO-2022-KR/CN, SHIFT_JISX0213) now fail cleanly at open with `READSTAT_ERROR_UNSUPPORTED_CHARSET` instead of being converted by GNU libiconv's software tables. Mainstream encodings (WINDOWS-125x, ISO-8859-x, UTF-8/16/32, CJK codepages, GB18030, BIG5) are unaffected.
- The `aarch64-unknown-linux-gnu` release binary is now built on a native arm64 runner (`ubuntu-24.04-arm`) and the test suite runs on arm64 before the artifact ships; previously it was cross-compiled and never executed in CI.
- `readstat-sys` and `readstat-iconv-sys` now version independently; `release-check` verifies `readstat-sys`'s dependency requirement on `readstat-iconv-sys` instead of requiring equal version numbers.
- The `readstat-sys cross-platform CI` workflow also runs on changes under `crates/readstat-tests/**`, so test-only changes are validated on Windows/macOS/arm instead of only Linux.

## [0.24.0] - 2026-06-13

Bumps `readstat` and `readstat-cli` to 0.24.0; `readstat-sys` to 0.4.1; `readstat-iconv-sys` to 0.3.1.

### Added
- `readstat::read_metadata(path)` and `readstat::read_to_batch(path)` convenience free functions for the common "read a whole file" case.
- `ReadStatData::init_filtered(md, mapping, start, end)` — a single, order-safe entry point for column-filtered reads (replaces the error-prone `set_column_filter` + `init` two-step in most callers).
- `Display` impl for `ReadStatCError`, so `ReadStatError::CLibrary(..)` now renders a human-readable message (e.g. `ReadStat C library error: failed to open the file`) instead of the raw variant name.
- `readstat-iconv-sys` now ships a checked-in, pre-generated Windows bindings file and a `buildtime_bindgen` feature, so Windows consumers no longer need `libclang` (mirrors `readstat-sys`). The CI `regen-iconv` job regenerates and drift-checks the file.
- `SECURITY.md` with the vulnerability-reporting policy.

### Changed
- `ReadStatPath::new` now accepts `impl AsRef<Path>` (e.g. `&str`, `String`, `&Path`, `PathBuf`) instead of only `PathBuf`.
- Date/time/sub-second value conversions now use range-checked `f64`→integer conversions; out-of-range values raise `ReadStatError::DateOverflow` instead of silently saturating.
- A value/builder type mismatch (previously a silent drop) or an unexpected value type (previously `unreachable!()`) now aborts parsing with a descriptive `ReadStatError` rather than panicking across the FFI boundary or desyncing columns.
- `release.toml` now keeps the crate versions cited in `docs/ARCHITECTURE.md` in sync on release via `pre-release-replacements`.
- Bumped `datafusion` from 53 to 54 (powers the optional `sql` feature). The Arrow ecosystem is intentionally **held at v58**: `datafusion` 54 requires `arrow ^58`, so adopting `arrow`/`parquet` v59 now would make the `sql` feature uncompilable. The v59 bump is deferred until a `datafusion` release tracks it.
- Bumped vendored `libiconv-win-build` (the Windows-only `iconv` backing `readstat-iconv-sys`) from `v1.18-p1` to `v1.19`. Source-only change — `build.rs` and the public surface are unaffected; the checked-in Windows bindings are regenerated and drift-checked by CI's `regen-iconv` job.
- Refreshed semver-compatible dependencies via `scripts/check-updates.sh` (notably `generic-array`, `uuid`, the `wasm-bindgen` family, and `zerocopy`).

### Removed
- **Breaking**: removed the no-op `ReadStatData::set_no_progress` and `set_total_rows_to_process` builder methods and the unused public `errors` field. Several `ReadStatData` bookkeeping fields were demoted from `pub` to `pub(crate)`.

## [0.23.0] - 2026-05-21

Bumps `readstat` and `readstat-cli` to 0.23.0; `readstat-sys` to 0.4.0.

### Changed
- **Breaking**: `var_format` strings now include format width where ReadStat previously returned just the format name. Affects both string formats (`"$"` → `"$5"`) and numeric formats (`"BEST"` → `"BEST12"`). Reflects upstream [ReadStat #361](https://github.com/WizardMac/ReadStat/pull/361) ("Add support for w.d format") and [#364](https://github.com/WizardMac/ReadStat/pull/364) ("Read format_width and format_digits for 32-bit files"). Downstream impact:
  - Parquet output: column-level `sas_format` metadata values change accordingly. Parquet files written before this release will differ from those written after, even from the same source file.
  - Code that string-matches `var_format == "$"` (or similar) must be updated to either accept the new width-suffixed form or strip the suffix.
  - `var_format_class` classification (date/time/datetime detection in `formats.rs`) is unaffected — the regex matcher already handles widths.
- Bumped vendored `ReadStat` from `05cadd8` to `3add3a5`, picking up a little-endian 64-bit FP collision fix ([#369](https://github.com/WizardMac/ReadStat/pull/369)) and the format-width changes above.
- `readstat-sys` now ships per-target pre-generated bindings (`crates/readstat-sys/src/bindings/bindings_<os>_<arch>.rs`) so default consumer builds no longer require `libclang` on any platform. The `bindgen` build dependency is gated behind a new `buildtime_bindgen` feature for maintainers regenerating the bindings.
- `wasm32-unknown-emscripten` builds must enable `--features readstat-sys/buildtime_bindgen` — the emsdk sysroot can't be reproduced from checked-in bindings.
- Dropped LLVM install steps from the Windows `build-win`, `asan-windows`, and `asan-windows-full` jobs in CI now that default builds no longer need `libclang`. The MSVC ASAN runtime continues to be sourced from Visual Studio.

## [0.22.0] - 2026-05-12

Pre-release crates.io polish: API cleanup, documentation, and CI hardening.

### Added
- `cargo-release` configuration and an updated `RELEASING.md` workflow for publishing crates in dependency order
- `MAX_VARS` cap in the parser to guard against crafted files claiming an unbounded variable count

### Changed
- Pre-release API and documentation cleanup across the `readstat` and `readstat-cli` crates
- Restored full unit-test coverage under Miri, skipping only the proptest suites (which are 100–1000× slower under the interpreter)
- api-demo: hardened the Rust/Axum server (format validation, error handling, response-header lifetime) and aligned the Python server response shape

### Fixed
- Fuzz crashes surfaced by the byte-parsing targets
- ARM64 Linux build: use `c_char` instead of `i8` in `ptr_to_string`
- ASan CI build failure caused by the transitive `ethnum` dependency (dropped the unused `polars` dev dependency)

## [0.21.0] - 2026-04-01

### Changed
- **Breaking**: Upgraded Arrow ecosystem from v57 to v58 (arrow, arrow-array, arrow-cast, arrow-csv, arrow-ipc, arrow-json, arrow-schema, parquet)
- Upgraded DataFusion from v52 to v53
- Upgraded Criterion from v0.5 to v0.8 (dev dependency)
- Added dependency update checker script (`scripts/check-updates.sh`, `scripts/check-updates.ps1`) with supply chain quarantine support
- Added "More Examples" section to CLI cheatsheet with links to web-demo, sql-explorer, api-demo, bun-demo, and cli-demo

## [0.20.2] - 2026-03-04

### Changed
- Bumped `readstat` and `readstat-cli` to 0.20.2 for crates.io release
- Applied `cargo fmt` to fix formatting drift in `cb.rs`, `rs_data.rs`, and `rs_query.rs`
- Replaced `CString::new("").unwrap()` with `expect("empty string is valid C string")` in buffer I/O dummy paths for clearer intent

## [0.20.1] - 2026-03-03

Pre-publish cleanup ahead of the first crates.io release.

### Fixed
- Undefined behavior in the WASM `free_binary` export
- Added bounds-checking to the C-string read path (`readCString`)
- Documentation corrections

## [0.20.0] - 2026-03-03

### Changed
- Applied clippy nursery lints across `readstat` and `readstat-cli` crates:
  - `use_self`: replaced explicit type names with `Self` in `ColumnBuilder` impl methods, `From` trait impls, and `std::ptr::from_mut` calls
  - `option_if_let_else`: simplified `FromPrimitive` match expressions with `unwrap_or()` and `if let Some/else` with `map_or()`
  - `missing_const_for_fn`: added `const` to `ReadStatBufferCtx::new()` and `ReadStatWriter::new()`
  - `branches_sharing_code`: hoisted shared `Ok(self)` returns in `ReadStatParser::set_row_limit` and `set_row_offset`
- Removed unnecessary explicit `drop()` calls in CLI parallel write and sequential write loops
- Added missing metadata fields to `readstat-wasm` Cargo.toml (`authors`, `description`, `license`, `repository`, `homepage`, `rust-version`) for consistency with published crates

### Fixed
- bun-demo README: documented all 8 WASM exports (was 5, missing `read_data_parquet`, `read_data_feather`, `free_binary`)

## [0.19.0] - 2026-02-26

### Added
- SQL Explorer web example for interactive SAS7BDAT querying with NDJSON export (#138)
- API server examples: Rust/Axum and Python/FastAPI (#127)
- API usage examples to `readstat` crate rustdoc (#130)
- Windows AddressSanitizer CI jobs: Rust-only (`asan-windows`) and experimental full C+Rust (`asan-windows-full`) using the shared MSVC runtime (#128)
- Plan document for numeric type narrowing (#129)

### Changed
- Bumped `readstat` and `readstat-cli` to 0.19.0 for crates.io release
- Modernized format strings to use inline variable capture (`{var}` instead of `{}", var`)
- Changed `&PathBuf` parameters to `&Path` in public API for idiomatic Rust
- Replaced `Debug`-based `Display` impls with explicit `Display` for `OutFormat` and `ParquetCompression`
- Replaced redundant closures with function references (e.g., `.map(Into::into)`)
- Removed unnecessary `extern crate readstat_sys` from CLI binary
- Added `version = "0.19.0"` to `readstat` dependency in `readstat-cli` for crates.io compatibility
- Updated README: renamed Usage to CLI Usage, added api-demo examples (#135)

### Fixed
- Variable metadata parsing in SQL Explorer (#138)
- Windows ASAN CI: pinned LLVM for bindgen only and added MSVC ASan runtime DLL to PATH via `vswhere.exe` to fix `STATUS_DLL_NOT_FOUND` at test time
- Suppressed `improper_ctypes` warning in `readstat-iconv-sys` from bindgen-generated SIMD intrinsic bindings
- Resolved all `clippy::pedantic` warnings across the workspace (zero warnings with `-W clippy::all -W clippy::pedantic`)
- Fixed `ptr_as_ptr` lints in `readstat` library (`.cast::<i8>()` instead of `as *const i8`)
- Fixed `uninlined_format_args` in library tests and benchmarks
- Suppressed bindgen-generated lint noise (`missing_safety_doc`, `useless_transmute`, `ptr_offset_with_cast`) in `-sys` crates
- Added pedantic clippy `#![allow]` blocks to all integration test files for test-acceptable patterns (`float_cmp`, `cast_sign_loss`, etc.)
- Replaced `String::from("")` with `String::new()` across test crate
- Added missing date to CHANGELOG version 0.18.0
- Updated `cargo-deny` configuration for latest API and added MPL-2.0, CC0-1.0, LGPL-2.1-or-later to allowed licenses
- Fixed release check script to use `cargo deny` exit code instead of fragile grep
- Synced `release-check.ps1` with `release-check.sh` (cargo-deny exit code, readstat-sys dep check, vendor status check)

### crates.io release preparation
- Renamed `iconv-sys` package to `readstat-iconv-sys` to avoid crates.io name conflict (#136)
- Renamed `crates/iconv-sys` directory to `crates/readstat-iconv-sys`
- Added `include` fields to `readstat-iconv-sys` and `readstat-sys` `Cargo.toml` to reduce crate package sizes
- Changed `readme` paths in `readstat` and `readstat-cli` from `../../README.md` to per-crate `README.md`
- Added `documentation` URL to `readstat-cli` `Cargo.toml`
- Replaced `println!` with `log::warn!` for compression warnings in `WriteConfig` validation
- Renamed `OutFormat` variants from `snake_case` to `PascalCase` (`csv` → `Csv`, `parquet` → `Parquet`, etc.)
- Renamed `CliOutFormat` and `Reader` CLI enum variants to `PascalCase` (clap `ValueEnum` preserves lowercase CLI input)
- Removed crate-level `#[allow(non_camel_case_types)]` from `readstat` library; added targeted `#[allow]` to C-mirroring enums
- Added `#[must_use]` to all `ReadStatData` builder methods (`init`, `init_shared`, `set_no_progress`, etc.)
- Changed `ReadStatMetadata` public fields from `c_int` to `i32` (`row_count`, `var_count`, `version`, `is64bit`)
- Extracted `indicatif` progress bar from `readstat` library into `ProgressCallback` trait; CLI provides the `indicatif` implementation
- Removed `indicatif` dependency from `readstat` library crate
- Fixed clippy `doc_markdown` warnings (backtick `ReadStat` and other identifiers in doc comments)
- Applied pedantic clippy auto-fixes

## [0.18.0] - 2026-02-20

### Added
- DataFusion SQL query support behind `sql` feature flag
- Exposed all ReadStat functionality in readstat-sys 0.3.0
- Focused documentation files broken out from README
- Streaming SQL execution via DataFusion `StreamingTable` integration
- Memory-mapped file reading via `memmap2`
- Support for reading SAS files from in-memory byte slices
- Benchmarks comparing file, mmap, and bytes I/O strategies
- CSV integration tests for header and row count verification
- Miri CI job for detecting undefined behavior in pure-Rust unsafe code
- AddressSanitizer CI jobs on Linux (with C code instrumentation) and macOS
- `READSTAT_SANITIZE_ADDRESS` build flag in `readstat-sys` for targeted ASan instrumentation
- Memory safety documentation (`docs/MEMORY-SAFETY.md`) and mdBook integration

### Changed
- Restructured workspace: extracted `readstat-cli` binary crate from `readstat` library crate
- Feature-gated output format writers (csv, parquet, feather, ndjson) in the library crate
- Arc-wrapped metadata for zero-cost parallel chunk sharing
- Replaced `Vec<ReadStatVar>` intermediate representation with direct Arrow builder pipeline for zero-copy parsing
- Pure-arithmetic f64 rounding (no string formatting or heap allocation)
- Column widths and SAS format strings persisted as Arrow field metadata
- Improved parallelism: local thread pool, ordered reads, bounded-batch writes

### Removed
- Dead code: `ReadStatVar` type, `lexical` dependency, unused dependencies

### Fixed
- CSV file output missing header row due to file truncation during two-step write
- CLI demo convert scripts failing to find `readstat` binary on Windows (missing `.exe` extension)

## [0.17.0] - 2026-02-17

### Added
- Column selection feature with `--columns` and `--columns-file` options (#104)

## [0.16.0] - 2026-02-17

### Added
- Unit tests to core modules (10 to 86 unit tests) (#106)
- Metadata and data tests for all 13 sas7bdat test datasets (#105)
- Comprehensive docs for docs.rs, upgraded CI, and AHS download scripts (#101)

### Changed
- Replaced `unwrap()` calls with typed error handling using `thiserror` (#100)
- Extracted duplicated logic between Preview and Data subcommands (#106)
- Idiomatic Rust improvements: reduced duplication, simplified logic (#106)
- Improved integration test organization with shared helpers (#106)
- Updated README and ARCHITECTURE docs for accuracy (#102)

### Fixed
- Windows CI by updating `install-llvm-action` to v2 (#103)
- Build error with helpful message when `LIBCLANG_PATH` is missing (#101)

### Removed
- Dead code in Preview subcommand (#106)
- Custom serde data format from long-term goals (#102)

## [0.15.0-rc.1] - 2026-02-17

### Added
- AGENTS.md, ARCHITECTURE.md, and CLAUDE.md for LLM context (#96)
- `.gitattributes` for consistent line endings across platforms (#96)
- Microsecond precision support for datetimes and times (#96)
- Missing SPSS C source files to readstat-sys build (#95)

### Changed
- Documented platform-specific iconv and zlib linking (#97)

### Fixed
- Linux musl build by making `libz-sys` an unconditional dependency (#99)

## [0.14.0-rc.2] - 2026-02-16

### Added
- Parallel write support with BufWriter and SpooledTempFile optimization (#93)
- Comprehensive Criterion benchmarking infrastructure (#93)
- Indicatif progress bar showing row counts during processing (#94)
- SAS labels written to Parquet metadata (#94)
- Expanded SAS date/time/datetime format recognition to all 118 formats (#94)

### Changed
- Replaced deprecated `cargo_bin` with `escargot` for cross-platform testing (#93)

## [0.14.0-rc.1] - 2026-01-25

### Added
- `workflow_dispatch` and `repository_dispatch` triggers for CI (#87)

### Changed
- Migrated from `arrow2` to `arrow` crate (#87)
- Upgraded to Rust edition 2024 (#92)

### Fixed
- Datetime milliseconds truncation in CSV output (#91)
- Datetime format detection and variant creation after dependency update (#87)
- Restricted releases to tag pushes only to prevent accidental releases (#88, #89)

### Removed
- Gitpod references (#90)

## [0.13.0] - 2024-10-10

### Added
- Parquet compression support with Snappy, Zstd, Brotli, Gzip, and Lz4Raw (#82)
- Compression level validation for supported codecs

## [0.12.2] - 2023-12-01

### Fixed
- Malformed UTF-8 handling: use lossy conversion for C strings instead of assuming valid UTF-8 (#79, issue #78)
- Updated GitHub Actions checkout and Rust toolchain setup
- LLVM version and Windows release path patterns

## [0.12.1] - 2023-10-13

### Changed
- Updated dependencies
- Clarified installation vs. building instructions in README
- Updated LICENSE for 2023

### Fixed
- Documentation link and header formatting issues

## [0.12.0] - 2023-07-22

### Changed
- Updated all dependencies and corrected for changing APIs (#77)
- Added macOS ARM (aarch64-apple-darwin) build target
- Migrated from deprecated `set-output` to `GITHUB_OUTPUT` in CI
- Updated ReadStat to version 1.1.9
- Migrated to clap 4 (#75)

### Fixed
- ODBC linker error by disabling `all-features` compilation (#74)
- Compiler warnings for unnecessary casts and deprecated functions

## [0.11.0] - 2022-09-18

### Changed
- Restructured project as a Cargo workspace (#73)
- Moved iconv-sys into workspace `Cargo.toml`
- Rebuilt CLI tests to no-op if binary has not been built
- Conditional compilation for iconv-sys (only builds on Windows)

## [0.10] - 2022-08-24

### Changed
- Replaced `arrow-rs` with `arrow2` crate for improved performance and API
- Migrated to clap for CLI argument parsing (replacing structopt)
- Bumped arrow2 through multiple iterations (v0.11, v0.12, v0.13)
- Updated ReadStat submodule
- Major refactoring of internal data structures for arrow2 compatibility
- Significant rewrite of writer to use `ParquetWriter` struct, preserving writer across streaming chunks
- Moved writer into `ReadStatData` struct to avoid cloning chunks
- Set channel to bounded to prevent reader from outpacing writer on large files
- Utilized atomics rather than mutex for global counter
- Switched to 15-digit float precision
- Removed jemalloc dependency

### Added
- CLI tests using polars for round-trip parquet verification
- Builder pattern for `ReadStatData` struct construction
- Metadata as JSON output (`--metadata` flag)
- Row offset option for data access
- Skip row count option for metadata review
- `--overwrite` parameter for output files
- `--no-progress` flag to suppress progress bar

### Fixed
- Streaming for large files (previously read into memory by default)
- File truncation when overwriting existing files
- Parquet writer not appending — now keeps same file across batches
- Scientific notation parsing

## [0.9.4] - 2022-05-19

### Changed
- Updated parquet and arrow crates to 14.0
- Updated ReadStat to version 1.1.8

## [0.9.3] - 2022-03-09

### Changed
- Updated parquet and arrow to 10.0

### Fixed
- Parquet writer creating a new file after every batch instead of appending

## [0.9.2] - 2022-03-02

### Fixed
- Parquet writer not closing properly, causing memory to not flush
- Default stream rows set to 10,000

## [0.9.1] - 2022-02-28

### Fixed
- Memory leak by explicitly dropping `ReadStatData` struct and parser to free memory

## [0.9.0] - 2022-02-26

### Added
- Parallel file reading using rayon with channel-based reader/writer separation
- `--parallel` CLI option for concurrent reads
- Gitpod development environment support

### Changed
- Separated reading from writing using channels for better architecture
- Writer finalization now explicit rather than flag-based
- Rayon thread pool defaults to single thread when `--parallel` is not set

## [0.8.3] - 2022-01-22

### Added
- Metadata output as JSON
- Row offset option for skipping rows
- Option to skip row count when reviewing metadata

### Changed
- Significant refactor: broke `rs.rs` into `data`, `metadata`, `parser`, and `path` modules
- Restructured metadata capture with new `ReadStatMetadata` struct
- Simplified metadata access patterns

## [0.8.2] - 2022-01-19

### Added
- `--overwrite` parameter for output files
- `--no-progress` flag to suppress progress bar
- Metadata tests for `all_types.sas7bdat`

### Changed
- `ReadStatData` struct creation now fully based on builder pattern
- Differentiated between `no_progress` and `no_write` modes

## [0.8.1] - 2022-01-18

### Changed
- Renamed `--json` CLI parameter to `--ndjson` (newline-delimited JSON) for clarity

## [0.8.0] - 2022-01-18

### Added
- NDJSON (newline-delimited JSON) output format
- Integration tests with refactored common test helpers

### Changed
- Bumped arrow and parquet crates
- Utilized jemalloc for musl builds

## [0.7.0] - 2022-01-08

### Added
- `--stream-rows` CLI option to control the number of rows streamed at a time
- `all_types` and `scientific_notation` test datasets
- Reimplemented and expanded integration tests for Apache Arrow-based code

## [0.6.1] - 2022-01-08

### Changed
- Updated arrow and parquet to 6.5

### Fixed
- Removed commented code causing parsing errors from unnecessary string conversions

## [0.6.0] - 2021-11-17

### Changed
- Upgraded to Rust 2021 edition
- Bumped arrow, parquet, and iconv-sys crates
- Updated GitHub Actions versions

## [0.5.2] - 2021-09-15

### Changed
- Updated ReadStat to 1.1.7
- Updated arrow and parquet crates
- Bumped LLVM and `action-gh-release` versions

## [0.5.1] - 2021-08-11

### Fixed
- Incorrect date format detection — all types were incorrectly labeled as `Date32`
- Added additional SAS date formats

## [0.5.0] - 2021-08-09

### Added
- Apache Feather (IPC) output format via `--format feather`

### Changed
- Renamed `--out-type` CLI parameter to `--format`
- Updated ReadStat to v1.1.7-rc1
- Bumped arrow and other dependencies

## [0.4.2] - 2021-07-25

### Changed
- Updated to dev version of ReadStat library
- Added README section on dates, times, and datetimes

## [0.4.1] - 2021-07-25

### Added
- Random test datasets for troubleshooting large SAS files (page sizes > 1 MiB)

### Fixed
- Version information missing from CLI output
- Improved error messaging for unsupported file extensions

## [0.4.0] - 2021-07-22

### Added
- Apache Parquet output format
- Apache Arrow as the in-memory columnar format (replacing custom approach)

### Changed
- Major rewrite to use Arrow for in-memory data representation
- Updated LLVM to version 12
- Updated all cargo dependencies
- Cleaned up progress spinner for write operations (bytes written instead of row count)
- Moved test utilities and data into readstat crate tests directory

## [0.3.2] - 2021-04-14

### Changed
- Improved progress bar formatting for both read and write phases

## [0.3.1] - 2021-04-14

### Fixed
- Off-by-one error in row count display
- Progress bar display improvements — cleaner rendering
- Metadata progress bar/spinner now clears properly
- Updated bindgen to 0.58

## [0.3.0] - 2021-04-12

### Added
- Progress bar and spinner via `indicatif` for tracking read/write progress
- Utility SAS program for creating date and datetime test datasets

### Changed
- Updated ReadStat submodule
- Improved error handling comments for write operations

## [0.2.3] - 2021-01-15

### Changed
- Improved variable format class detection using regex
- Added `lazy_static` and `regex` dependencies for format matching

### Fixed
- Extraneous OR in format-matching regex

## [0.2.2] - 2021-01-14

### Added
- SAS date, datetime, and time type detection based on variable format strings
- Strong typing for dates/datetimes/times (no longer stored as plain strings)
- Conversion logic for SAS datetime doubles to string representations (SAS epoch to Unix epoch)

## [0.2.1] - 2021-01-01

### Added
- Expanded metadata output including column-level metadata
- `chrono` dependency for datetime handling
- Test dataset with all SAS data types

## [0.2.0] - 2020-12-29

### Added
- In-memory reader mode (`--reader mem`) alongside existing streaming mode
- File extension validation for both input and output files

### Changed
- Refactored `ReadStatReader` to simply `Reader`
- Internal buffer rows set to 10,000

## [0.1.8] - 2020-12-27

### Added
- `--reader` CLI parameter to choose between `mem` (in-memory) and `stream` reading modes
- macOS build support with iconv linking

### Changed
- General README cleanup and language improvements

## [0.1.7] - 2020-12-22

### Changed
- Utilize modulo operator for row processing to keep memory in check

## [0.1.6] - 2020-12-22

### Changed
- Updated ReadStat to 1.1.6
- Reduced size of internal buffer (vec) for lower memory usage

## [0.1.5] - 2020-12-22

### Added
- Benchmarking section in README
- Install section with link to releases page
- Utility SAS program to create random test datasets
- Help section in README

### Changed
- Updated ReadStat to 1.1.5

## [0.1.4] - 2020-12-15

### Added
- Initial release of `readstat-rs` CLI tool
- Read SAS7BDAT files using the ReadStat C library via FFI
- CSV output to stdout or file
- `data` and `preview` subcommands
- `--rows` option to limit output rows
- Internal row buffering (10k rows) for write performance
- GitHub Actions CI with cross-platform builds (Linux, macOS, Windows)
