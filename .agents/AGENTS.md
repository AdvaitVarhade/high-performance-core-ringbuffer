# Workspace Rules — High-Performance Systems Roadmap (Phase 1)

## Version Control Protocol
- **Automatic Commits**: After completing any major step, cycle task, or bug fix, you MUST automatically stage all changes and commit with a descriptive, conventional commit message (e.g., `feat:`, `fix:`, `refactor:`, `test:`, `docs:`, `chore:`).
- **Granular Commits**: Prefer smaller, focused commits over large monolithic ones. Each commit should represent a single logical change.

## Process Model
- **Strict Incremental**: Build, benchmark, and lock in each component completely before starting the next. Do NOT anticipate future architectures in current code.
- **Cycle-Based Execution**: Follow the cycles defined in `plan.md` sequentially. Do not skip ahead.

## Ledger Maintenance
- **Auto-Update `plan.md`**: After every cycle completion or major bug fix, update the `plan.md` file:
  - Check off completed tasks with `[x]`
  - Mark in-progress tasks with `[/]`
  - Log any race conditions, memory layout issues, or build errors in the Bug Tracking & Resolution Ledger

## Hardware Sympathy Defaults
- Default to `#[repr(C, align(64))]` for shared atomic variables to prevent false sharing.
- Never use heap allocation on the hot path.
- Use `Acquire/Release` memory ordering — never `SeqCst` unless explicitly justified.

## Rust Conventions
- Use `$env:PATH = "$env:USERPROFILE\.cargo\bin;$env:PATH"` prefix when running cargo/rustc commands in PowerShell.
