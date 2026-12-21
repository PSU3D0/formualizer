# Contributing to Formualizer

Thanks for contributing!

<!-- The docs site shows the sections Prerequisites, Rust workspace, Python
bindings, WASM bindings, Docs site, Pull request guidelines and Where to ask
questions with <include>. An include stops at the next heading of any level:
keep those sections free of sub-headings, and keep their ids. -->

## Prerequisites

- Rust 1.100.0, the version pinned in `mise.toml`, with the
  `wasm32-unknown-unknown` target (`rustup target add wasm32-unknown-unknown`).
- [uv](https://docs.astral.sh/uv/) with Python 3.12, for the Python bindings.
- Node.js 24 with pnpm (`corepack enable` provides the version pinned by each
  `package.json`), for the WASM bindings and the docs site.
- [wasm-pack](https://github.com/rustwasm/wasm-pack), for the WASM bindings.

## Build and test

### Rust workspace

Build, format and lint the workspace as CI does:

```bash
cargo build --workspace
cargo fmt --all
cargo clippy --workspace --all-targets -- -D warnings
```

Prefer focused crate tests while iterating, and run the whole workspace before
opening a pull request (environment permitting):

```bash
cargo test -p formualizer-eval
cargo test -p formualizer-workbook
cargo test --workspace
```

### Python bindings

From `bindings/python`, create the environment once, then rebuild the extension
with `maturin develop` after each Rust change:

```bash
cd bindings/python
uv venv --python 3.12
uv pip install --python .venv maturin -e ".[dev]"
uv run --no-sync maturin develop
uv run --no-sync pytest
```

### WASM bindings

From `bindings/wasm`, build the package first: the TypeScript wrapper imports
it from `pkg/`.

```bash
cd bindings/wasm
wasm-pack build --target bundler --out-dir pkg --release
pnpm install --frozen-lockfile
npm test
```

### Docs site

The site at [formualizer.dev](https://formualizer.dev) lives in `docs-site/`:

```bash
cd docs-site
pnpm install --frozen-lockfile
pnpm dev
```

After any docs edit, refresh the generated pages and the content date manifest
from the repository root, and include the generated files in the same change:

```bash
cargo run -p xtask -- ref --apply --allow-dirty
```

## Pull request guidelines

- Keep PRs focused and reviewable.
- Add/adjust tests for behavior changes.
- Run fmt + clippy + relevant tests before opening PR.
- Update docs/examples when changing public APIs.
- Use conventional commit style when possible (e.g. `feat(...)`, `fix(...)`, `docs(...)`).

## Where to ask questions

- Use GitHub Discussions for usage/design questions.
- Use GitHub Issues for bugs and concrete feature requests.

## Maintainer checks

### Builtin docs audit and schema generation

Use workspace tasks to keep builtin docs structured:

```bash
cargo run -p xtask -- audit
# strict CI-style mode:
cargo run -p xtask -- audit --strict

# check generated schema sections are up to date:
cargo run -p xtask -- schema
# apply updates in place:
cargo run -p xtask -- schema --apply --allow-dirty
```

`cargo run -p xtask -- ref` checks the generated function reference and evaluates every example. Edit argument signatures in `crates/xtask/function-signatures.txt` and worked examples in `crates/xtask/function-examples.txt`. Run `cargo run -p xtask -- ref --apply --allow-dirty` after any docs edit or change to an engine result. The command refreshes the pages, metadata and the content date manifest, which covers `docs/`, `docs-site/content/docs/`, the home page’s source files, `skills/formualizer-recalc/` and this guide. Even a typo fix in a guide makes the manifest stale, and the Rust workspace tests fail until it is refreshed. Include the generated files in the same change.

From `docs-site/`, run `pnpm check:wasm-examples` to compare the generated examples with the published browser package. If the report changes, review it, run `pnpm check:wasm-examples --write`, then regenerate the reference from the repository root to update indexing metadata.

For builtin doc comments:

- Use template: `docs/architecture/builtin-doc-comment-template.md`
- Prefer `formualizer::doc_examples::eval_scalar` in Rust snippets to keep examples concise.

### Public Rust API snapshots

The published Rust crates have deterministic API snapshots under `public-api/`.
Canonical generation requires Linux `x86_64-unknown-linux-gnu`; use a Linux
environment, not macOS or Windows output. Rustup, Python 3, Bash 4.2 or newer,
and standard Linux utilities including `flock` are required.
Install the pinned isolated tools, then run the same drift check as CI:

```bash
scripts/public-api.sh setup
scripts/public-api.sh check
```

If a public API change is intentional, update all affected snapshots with
`scripts/public-api.sh update [crate ...]`, review the unified diff for semver
impact, and commit it with the source change. See `public-api/README.md` for the
crate scope, native feature profiles, exclusions, and review limitations.
