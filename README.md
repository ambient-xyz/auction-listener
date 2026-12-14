# auction-listener

This crate provides four command-line tools and shared library code for the Ambient Auction V2 program on Solana.
The library exposes OpenAI-compatible inference request types in `src/run.rs` and shared V0 transaction helpers in `src/v2_tx.rs`.
The default Solana JSON-RPC endpoint is `http://localhost:8899` (`CLIENT_URL`), and the default program address is `ambient_auction_api::ID` (`ID`).

## Repository layout

The source tree contains these modules and binaries:

- `src/lib.rs`: Exports the `run` and `v2_tx` modules, `CLIENT_URL`, and `ID`.
- `src/run.rs`: Defines inference request types, response types, and HTTP streaming helpers.
- `src/v2_tx.rs`: Resolves address lookup tables, prepends compute-budget instructions, submits V0 transactions, and decodes program errors.
- `src/bin/init-config-policy-v2.rs`: Creates a `ConfigPolicyV2` account on a cluster or writes a fixture file for `solana-test-validator`.
- `src/bin/set-config-policy-v2.rs`: Patches fields on an existing `ConfigPolicyV2` account.
- `src/bin/dispute-bundle-verification-v2.rs`: Opens a verification dispute against a V2 bundle escrow account.
- `src/bin/mock-server.rs`: Runs a local HTTP server that simulates an inference backend for testing.

## Prerequisites and tests

You need a Rust stable toolchain with `rustfmt` and `clippy`.
Live cluster commands also need a reachable Solana JSON-RPC endpoint and a funded keypair file.
Unit tests run offline with no network access and no live validator.

Run formatting, linting, and all unit tests from the repository root:

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
```

If you want to inspect the current flags for any binary, run its help command:

```sh
cargo run --locked --bin init-config-policy-v2 -- --help
cargo run --locked --bin set-config-policy-v2 -- --help
cargo run --locked --bin dispute-bundle-verification-v2 -- --help
cargo run --locked --bin mock-server -- --help
```

## Shared transaction flags

The three V2 Solana binaries share transaction flags from `src/v2_tx.rs`.
An address lookup table is an on-chain list of account addresses that shrinks V0 transactions.
A compute unit limit caps execution work, and a compute unit price adds a priority fee in micro-lamports (millionths of a lamport).

You can pass these flags to `init-config-policy-v2` (with `--payer-keypair`), `set-config-policy-v2`, and `dispute-bundle-verification-v2`:

- `-r`, `--cluster-rpc <CLUSTER_RPC>`: Sets the Solana JSON-RPC URL. Defaults to `http://localhost:8899`.
- `--lookup-table <PUBKEY>`: Adds an active address lookup table to the V0 message. You can repeat this flag.
- `--compute-unit-limit <UNITS>`: Requests a compute unit limit from `1` through `1400000`.
- `--compute-unit-price <MICRO_LAMPORTS>`: Requests a compute unit price in micro-lamports.

Each V2 binary fetches lookup tables in batches of 100 accounts and rejects deactivated tables.
When an instruction fails, the binary decodes custom Ambient Auction error codes without mislabeling errors from other programs.

## init-config-policy-v2

`init-config-policy-v2` builds a `ConfigPolicyV2` account (the on-chain policy configuration for V2 auctions).
It writes a JSON file for `solana-test-validator --account`, submits an initialization transaction to a live cluster, or does both.
Before it writes a file or sends a transaction, it makes sure that the policy passes `ConfigPolicyV2::validate`.

You must pass `--initial-admin-authority`, `--service-authority`, and at least one of `--test-validator-account-file` or `--payer-keypair`.
If you omit `--payer-keypair`, you must not pass `--cluster-rpc`, `--lookup-table`, `--compute-unit-limit`, or `--compute-unit-price`.
The admin authority and the service authority must be distinct, nonzero public keys.

Supported flags:

- `--test-validator-account-file <PATH>`: Writes a JSON account file for `solana-test-validator`.
- `--payer-keypair <PATH>`: Reads the fee-payer keypair file and submits the initialization transaction.
- `--initial-admin-authority <PUBKEY>`: Places this key in `admin_authorities[0]`.
- `--service-authority <PUBKEY>`: Places this key in `service_authorities[0]`.
- `--enable-page-backed-finalize-payout`: Adds `AllowServicePageBackedFinalizePayout` alongside the default bypass flag.
- `--standard-settlement-window-slots <SLOTS>`: Overrides the Standard tier settlement window in slots.
- `--standard-result-window-slots <SLOTS>`: Overrides the Standard tier result window in slots.
- `--standard-verification-window-slots <SLOTS>`: Overrides the Standard tier verification window in slots.
- `--standard-claim-window-slots <SLOTS>`: Overrides the Standard tier claim window in slots.
- `--minimum-bundle-auction-pairs <COUNT>`: Overrides the minimum bundle and auction account pairs per request.
- `--max-auction-credits-per-update <CREDITS>`: Overrides the maximum auction credits per update.
- `--v2-verifiers-per-auction <COUNT>`: Sets verifiers drawn per V2 auction (`1` through `MAX_VERIFIERS_PER_AUCTION`).
- `--v2-verifier-quorum <COUNT>`: Sets the quorum (minimum agreeing verifiers) per V2 auction. Must not exceed `--v2-verifiers-per-auction` or `2`.

Write a local validator fixture file:

```sh
cargo run --locked --bin init-config-policy-v2 -- \
  --initial-admin-authority <ADMIN_PUBKEY> \
  --service-authority <SERVICE_PUBKEY> \
  --test-validator-account-file policy-v2.json
```

Live initialization requires a program built with `dev-config-policy-init`.
On a cluster with that feature enabled, run the following command.

```sh
cargo run --locked --bin init-config-policy-v2 -- \
  --cluster-rpc http://localhost:8899 \
  --payer-keypair payer.json \
  --initial-admin-authority <ADMIN_PUBKEY> \
  --service-authority <SERVICE_PUBKEY>
```

## set-config-policy-v2

`set-config-policy-v2` reads the current on-chain `ConfigPolicyV2` account, applies one subcommand patch, and submits the transaction.
It makes sure that `--authority-keypair` belongs to `admin_authorities` and that the patched policy passes `ConfigPolicyV2::validate`.
If the requested value already matches the on-chain policy, the binary prints a no-op message and submits no transaction.

Top-level flags:

- `--authority-keypair <PATH>`: Admin keypair used as both policy authority and transaction fee payer.
- `-r`, `--cluster-rpc <CLUSTER_RPC>`, `--lookup-table <PUBKEY>`, `--compute-unit-limit <UNITS>`, `--compute-unit-price <MICRO_LAMPORTS>`: Shared transaction flags.

Available subcommands:

- `flags`: Replaces all flags with `--set-bits <U64>` (rejects unknown bits), or toggles named flags with `--enable` and `--disable`. Valid flag names are `open-escrow-args-bypass`, `commit-override`, `result-post-override`, `finalize-override`, `page-backed-finalize-bypass`, and `page-backed-finalize-payout`.
- `admin-authority`: Replaces slot `--index <0..7>` with `--pubkey <PUBKEY>`.
- `service-authority`: Replaces slot `--index <0..15>` with `--pubkey <PUBKEY>`.
- `verifier-settings`: Sets `--v2-verifiers-per-auction <COUNT>` and `--v2-verifier-quorum <COUNT>`.
- `max-auction-credits-per-update`: Sets `--value <CREDITS>`.
- `dispute-settings`: Sets `--missed-verification-dispute-window-slots`, `--dispute-verification-window-slots`, `--paid-verification-dispute-window-slots`, and `--paid-verification-dispute-bond-lamports`.
- `tier-config`: Patches one tier (`--tier eco|small|standard|pro|large`) while keeping unspecified fields unchanged. Override flags are `--bid-reveal-duration`, `--active-auction-duration`, `--bundle-duration`, `--requests-per-bundle`, `--max-context-length-tokens`, `--job-submission-duration-slots`, `--bid-commitment-amount-multiplier`, `--auction-credits-multiplier`, `--settlement-window-slots`, `--result-window-slots`, `--verification-window-slots`, and `--claim-window-slots`.

Example command that enables a policy flag:

```sh
cargo run --locked --bin set-config-policy-v2 -- \
  --cluster-rpc http://localhost:8899 \
  --authority-keypair admin.json \
  flags --enable page-backed-finalize-payout
```

## dispute-bundle-verification-v2

`dispute-bundle-verification-v2` opens a verification dispute for a V2 bundle escrow account.
A bundle escrow is the on-chain account that holds payment funds for a batch of inference jobs.
For `paid-verdict-dispute`, the instruction automatically includes the verifier history account (`AUCTION_VERIFIERS_HISTORY_ID`).

Supported flags:

- `--dispute-payer-keypair <PATH>`: Keypair that pays account rent and any dispute bond.
- `--bundle-escrow <PUBKEY>`: V2 bundle escrow account to dispute.
- `--kind <missed-verification|paid-verdict-dispute>`: Dispute kind to submit.
- `--round <ROUND>`: Optional dispute round index for follow-up disputes on the same escrow.
- `--bond-refund-recipient <PUBKEY>`: Account that receives rent and any refundable bond. Defaults to the dispute payer.
- `-r`, `--cluster-rpc <CLUSTER_RPC>`, `--lookup-table <PUBKEY>`, `--compute-unit-limit <UNITS>`, `--compute-unit-price <MICRO_LAMPORTS>`: Shared transaction flags.

Example command:

```sh
cargo run --locked --bin dispute-bundle-verification-v2 -- \
  --cluster-rpc http://localhost:8899 \
  --dispute-payer-keypair payer.json \
  --bundle-escrow <BUNDLE_ESCROW_PUBKEY> \
  --kind missed-verification
```

## mock-server

`mock-server` starts an HTTP server on `0.0.0.0:3002` that simulates an inference node during local testing.
It serves three routes: `GET /health`, `POST /v1/chat/completions` (both streaming and non-streaming), and `POST /ambient/v1/inference/verify`.
If you set `--error-rate` above `0.0`, the server injects HTTP errors, mid-stream error events, and abrupt stream drops at that probability.

Supported flags:

- `--tps <TPS>`: Target tokens per second for streaming responses. Defaults to `40`.
- `--min-delay <SECONDS>`: Minimum response delay in seconds. Defaults to `1`.
- `--max-delay <SECONDS>`: Maximum response delay in seconds. Defaults to `60`.
- `--max-load <FLOAT>`: Upper bound for the random load reported by `/health`. Defaults to `1.0`.
- `--max-verification-delay <SECONDS>`: Maximum random delay in seconds for `/ambient/v1/inference/verify`. Defaults to `15`.
- `--error-rate <FLOAT>`: Error injection probability from `0.0` through `1.0`. Defaults to `0.0`.

Start the mock server locally:

```sh
cargo run --locked --bin mock-server -- --tps 40 --error-rate 0.0
```
