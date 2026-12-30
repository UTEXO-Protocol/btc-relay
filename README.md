# btc-relay

Rust daemon that keeps an on-chain BTC relay contract synchronized with Bitcoin headers.

## What This Service Does

Functional statement:

- Read Bitcoin tip and headers from Bitcoin RPC.
- Read current relay tip/chainwork from EVM BTCRelay contract.
- Build relay payloads and submit missing headers.
- Wait for confirmations and retry temporary failures.
- Persist local progress for visibility/debugging.

This project is MVP-first and intentionally narrow: one daemon process, one sync loop, one relay contract write path (`submitMainBlockheaders`).

## Architecture

Each module has a clear role (see `//!` headers in source). Not full onion architecture yet, but boundaries are explicit.

| Module | Responsibility |
|--------|----------------|
| `src/main.rs` | Composition root: wire deps, start the loop. |
| `src/configs.rs` | Env в†’ `AppConfig` + validation. |
| `src/startup.rs` | Pre-flight checks (no submissions). |
| `src/bitcoin_rpc.rs` | Bitcoin Core JSON-RPC client. |
| `src/evm_relay_contract_client.rs` | EVM BTCRelay contract client (`EvmRelayContractClient`). |
| `src/interfaces.rs` | Port traits (`BitcoinRpcClient`, `BtcRelaySubmitter`) + shared DTOs. |
| `src/sync_engine.rs` | Sync loop + payload assembly + retry policy. |
| `src/persistence.rs` | JSON checkpoint I/O only. |

## Main Runtime Flow

1. `main` loads `.env` and initializes `tracing`.
2. Startup validates config + probes Bitcoin RPC + probes EVM relay reads.
3. `run_sync_loop` starts and repeats forever:
   - fetch Bitcoin tip
   - fetch relay tip (`getBlockheight`)
   - compute missing range
   - submit in catch-up batches or single-header live mode
   - wait tx confirmations
   - persist local checkpoint
   - retry temporary failures with exponential backoff

If a submission is rejected after another relayer advances the contract, the sync loop
checks that the accepted header matches the Bitcoin node and continues from the first
missing height. Headers submitted by another relayer do not increment this process's
submission counter or overwrite its last-submitted checkpoint.

Without matching contract progress, the sync loop follows a Bitcoin reorg if it finds one.
Any other failure that is not temporary is logged, counted in `sync_poll_cycle_errors_total`
and tried again on the next poll. The process ends when two polls in a row fail at the same
height, when a poll cannot read the Bitcoin or contract tip at its start, or when it cannot
read or write the state file. An RPC provider that returns old contract state for two polls
can cause the first case.

## Module Responsibility Map (If You Need To Change X)

- **Config/env vars**: `src/configs.rs`, `.env.example`
- **Startup / smoke checks**: `src/startup.rs`
- **Bitcoin RPC**: `src/bitcoin_rpc.rs`
- **EVM relay contract (reads + signed txs)**: `src/evm_relay_contract_client.rs` (`EvmRelayContractClient`)
- **Sync orchestration**: `src/sync_engine.rs`
- **JSON checkpoint**: `src/persistence.rs`
- **Ports / test doubles**: `src/interfaces.rs`

## Run

1. Copy env file and fill values:
   - `cp .env.example .env`
2. Run daemon:
   - `cargo run`

## Priority fee configuration

`EVM_PRIORITY_FEE_WEI` sets the EIP-1559 `maxPriorityFeePerGas` in whole wei per gas.
The value is an unsigned decimal integer, passed to the transaction without unit conversion.
It is a per-gas tip cap, not a fixed payment per transaction. Base fees and data-posting fees still apply.

| Value | Equivalent priority fee |
|-------|-------------------------|
| `0` | No priority tip |
| `1` | 1 wei (0.000000001 gwei) |
| `100000000` | 0.1 gwei |
| `1000000000` | 1 gwei |

The example configuration explicitly sets `0`. If the variable is omitted, the wallet/provider
fills the priority fee; omission is different from explicitly setting zero.
Accepted values range from `0` to `18446744073709551615` (`u64::MAX`).
Fractional wei, negative values, and values outside that range are rejected at startup.

**Migration:** replace `EVM_PRIORITY_FEE_GWEI` with `EVM_PRIORITY_FEE_WEI` and multiply
its value by `1000000000`. For example, old `1` becomes `1000000000`, and old `0` stays `0`.
Startup fails with a migration message if the old variable is present, even if the new one
is also set. Update the deployment environment and restart the daemon to apply the change.
`EVM_MAX_FEE_GWEI` continues to use whole gwei.

## Run In Docker

1. Build image:
   - `make build`
2. Run with env file and persisted state:
   - `make run`
3. Follow logs:
   - `make logs`

Notes:

- Container writes local checkpoint to `STATE_FILE_PATH` (default `/app/artifacts/relay-state.json`).
- Metrics are exposed on `METRICS_BIND_ADDR` (default `0.0.0.0:9090` in container).
- Use `--add-host=host.docker.internal:host-gateway` if your RPC endpoints run on host and you refer to `host.docker.internal`.
- `make help` shows all available targets.
- Shared defaults and image tag formulas live in `config.mk` (including `REGISTRY_HOST=ghcr.io/utexo-protocol`).
- Image tags follow `IMAGE_UTEXO_BTC_RELAY_LATEST` / `IMAGE_UTEXO_BTC_RELAY_BACKUP` and support optional `ENVIRONMENT` suffix.

## CI Docker Build/Push

- Workflow: `.github/workflows/docker-build-push.yml`
- Triggers:
  - manual run (`workflow_dispatch`)
  - push to `main`
- Auth:
  - uses built-in `GITHUB_TOKEN` (no custom GHCR secrets required)
- Publishes two tags to GHCR:
  - `ghcr.io/utexo-protocol/btc-relayer:latest`
  - `ghcr.io/utexo-protocol/btc-relayer:<YYYY-MM-DD>-<shortsha>`

## Test

- Run unit tests:
  - `cargo test`
- Compile-only check:
  - `cargo check`

Current test focus:

- Bitcoin RPC payload/response validation (`src/bitcoin_rpc.rs` tests).
- EVM payload encoding and helper parsing (`src/evm_relay_contract_client.rs` tests).
- Sync engine range math, retry classification, catch-up behavior with fakes (`src/sync_engine.rs` tests).
- JSON persistence roundtrip (`src/persistence.rs` tests).

Coverage gap to keep in mind:

- Integration/e2e paths (real Bitcoin RPC + real EVM endpoint + funded tx path) are documented but not fully automated in CI.

## Known Design Debt 

- Sync engine and payload builder are still dense and carry multiple responsibilities.
- EVM client currently creates some dependencies inside methods (testability can be improved with injected abstractions).
- Error classification for retries is string-based.
- Metrics are in place, but dashboards/alert thresholds still need environment tuning.

## Monitoring

- Metrics endpoint: `GET /metrics` on `METRICS_BIND_ADDR` (default `0.0.0.0:9090`)
- Setup guide: `docs/monitoring.md`
- Starter files:
  - `monitoring/prometheus-alerts.yml`
  - `monitoring/prometheus.yml`

## License

Copyright (C) 2026 Utexo. See [LICENSE](LICENSE) for copying information.
