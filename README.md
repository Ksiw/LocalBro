# LocalBro (`localbro`)

Standalone high-performance MQTT 5.0 / 3.1.1 broker with an interactive TUI, background daemon mode, and IPC control (`localbro ctl`).

## Building from Source

```bash
cargo build --release --offline --locked
```

Cross-checking Windows target (`x86_64-pc-windows-gnu`):

```bash
cargo check --offline --locked --target x86_64-pc-windows-gnu
```

## Running Tests

```bash
cargo test --offline --locked
cargo check --offline --locked --all-targets
```

## Project Structure

- `src/main.rs` — CLI entry point (`--tui`, `--attach`, `--local`, `--headless`, `--managed`, `ctl`, `--init`, `--check`, `--lang`, `--export-lang`)
- `src/config.rs` — `StandaloneBrokerConfig`, Argon2id user/ACL management, and `mqtt5::BrokerConfig` builder
- `src/runner.rs` — In-process `BrokerController` and headless daemon loop
- `src/daemon_ctl.rs` — Cross-platform IPC (`CtlRequest` / `CtlResponse` over Unix domain sockets / Windows named pipes)
- `src/console_cmd.rs` — Interactive console command parser and `Tab` autocomplete
- `src/metrics.rs` — Telemetry sampling and rate/history collector
- `src/file_picker.rs` — Modal file/directory picker for TLS/storage/language paths
- `src/cat_pet.rs` — Interactive TUI cat mascot and donation modal
- `src/i18n/` — Localization (`mod.rs`, `en.rs`, `ru.rs`, `zh.rs`, `es.rs`, `de.rs`, `fr.rs`)
- `src/tui/` — Terminal UI (`mod.rs`, `render.rs`, `input.rs`, `tabs.rs`)
- `third_party/mqtt5/` — Vendored patched `mqtt5` broker library
