//! Shared v0 transaction options and lookup-table validation for V2 admin CLIs.

use ambient_auction_client::{ComputeBudgetConfig, TxSendConfig, TxSender};
use anyhow::{anyhow, bail, Context as _, Result};
use clap::Args;
use solana_client::nonblocking::rpc_client::RpcClient;
use solana_sdk::{
    account::Account,
    address_lookup_table::{program as lookup_table_program, state::AddressLookupTable},
    commitment_config::CommitmentConfig,
    instruction::Instruction,
    message::AddressLookupTableAccount,
    pubkey::Pubkey,
    signature::{Keypair, Signature},
};

/// Maximum Solana transaction compute unit limit.
pub const MAX_COMPUTE_UNIT_LIMIT: u32 = 1_400_000;

/// Maximum pubkeys accepted by a single Solana `getMultipleAccounts` RPC request.
const MAX_MULTIPLE_ACCOUNTS: usize = 100;

/// Shared transaction flags for V2 admin and dispute CLIs.
#[derive(Args, Clone, Debug, Default, Eq, PartialEq)]
pub struct V2TxOptions {
    /// Address lookup table pubkey resolved into the v0 transaction message.
    #[arg(long = "lookup-table", value_name = "PUBKEY", global = true)]
    pub lookup_tables: Vec<Pubkey>,
    /// Compute unit limit requested via `ComputeBudgetInstruction`.
    #[arg(
        long,
        value_name = "UNITS",
        value_parser = clap::value_parser!(u32).range(1..=MAX_COMPUTE_UNIT_LIMIT as i64),
        global = true
    )]
    pub compute_unit_limit: Option<u32>,
    /// Compute unit price in micro-lamports requested via `ComputeBudgetInstruction`.
    #[arg(long, value_name = "MICRO_LAMPORTS", global = true)]
    pub compute_unit_price: Option<u64>,
}

impl V2TxOptions {
    /// Returns `true` when no lookup-table or compute-budget overrides are set.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.lookup_tables.is_empty()
            && self.compute_unit_limit.is_none()
            && self.compute_unit_price.is_none()
    }

    /// Converts CLI compute-budget flags into an `ambient-auction-client` [`ComputeBudgetConfig`].
    #[must_use]
    pub fn compute_budget_config(&self) -> ComputeBudgetConfig {
        ComputeBudgetConfig::new(self.compute_unit_limit, self.compute_unit_price)
    }

    /// Builds a confirmed-commitment [`TxSendConfig`] targeting the Ambient Auction program.
    #[must_use]
    pub fn to_tx_send_config(&self) -> TxSendConfig {
        TxSendConfig::default()
            .with_auction_program_id(ambient_auction_client::ID)
            .with_commitment(CommitmentConfig::confirmed())
            .with_compute_budget(self.compute_budget_config())
            .with_lookup_table_addresses(self.lookup_tables.iter().copied())
    }

    fn validate(&self) -> Result<()> {
        if let Some(limit) = self.compute_unit_limit {
            if !(1..=MAX_COMPUTE_UNIT_LIMIT).contains(&limit) {
                bail!(
                    "compute unit limit {limit} is out of range (expected 1..={MAX_COMPUTE_UNIT_LIMIT})"
                );
            }
        }
        Ok(())
    }
}

/// Creates a confirmed-commitment Solana JSON-RPC client for V2 admin commands.
#[must_use]
pub fn new_rpc_client(cluster_rpc: &str) -> RpcClient {
    RpcClient::new_with_commitment(cluster_rpc.to_owned(), CommitmentConfig::confirmed())
}

/// Deserializes an active on-chain address lookup table account into an [`AddressLookupTableAccount`].
///
/// # Errors
///
/// Returns an error if the account is not owned by the address lookup table program, its data
/// cannot be deserialized, or the lookup table has been deactivated.
pub fn decode_lookup_table_account(
    key: Pubkey,
    account: &Account,
) -> Result<AddressLookupTableAccount> {
    let expected_owner = lookup_table_program::id();
    if account.owner != expected_owner {
        bail!(
            "address lookup table {key} owner mismatch: expected {expected_owner}, got {}",
            account.owner
        );
    }
    let table = AddressLookupTable::deserialize(&account.data)
        .map_err(|err| anyhow!("failed to deserialize address lookup table {key}: {err}"))?;
    if table.meta.deactivation_slot != u64::MAX {
        bail!(
            "address lookup table {key} is deactivated at slot {}",
            table.meta.deactivation_slot
        );
    }
    Ok(AddressLookupTableAccount {
        key,
        addresses: table.addresses.into_owned(),
    })
}

/// Fetches and decodes unique active address lookup table accounts in first-seen order.
///
/// # Errors
///
/// Returns an error if the RPC fetch fails, the RPC returns a mismatched account count, an account
/// does not exist, or any fetched account is not an active address lookup table.
pub async fn resolve_lookup_tables(
    client: &RpcClient,
    keys: &[Pubkey],
) -> Result<Vec<AddressLookupTableAccount>> {
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let mut unique_keys = Vec::with_capacity(keys.len());
    for key in keys {
        if !unique_keys.contains(key) {
            unique_keys.push(*key);
        }
    }
    let mut resolved = Vec::with_capacity(unique_keys.len());
    for chunk in unique_keys.chunks(MAX_MULTIPLE_ACCOUNTS) {
        let accounts = client
            .get_multiple_accounts(chunk)
            .await
            .context("failed to fetch address lookup table accounts")?;
        if accounts.len() != chunk.len() {
            bail!(
                "getMultipleAccounts returned {} lookup table accounts for {} requested keys",
                accounts.len(),
                chunk.len()
            );
        }
        for (&key, maybe_account) in chunk.iter().zip(accounts) {
            let account = maybe_account
                .with_context(|| format!("address lookup table account {key} does not exist"))?;
            resolved.push(decode_lookup_table_account(key, &account)?);
        }
    }
    Ok(resolved)
}

/// Resolves active lookup tables, compiles a v0 transaction with optional compute-budget
/// instructions, submits and confirms it via [`TxSender`], and decodes auction program failures.
///
/// # Errors
///
/// Returns an error if option validation, lookup-table resolution, blockhash retrieval, v0
/// compilation, signing, or transaction confirmation fails.
pub async fn send_and_confirm_v2_instructions(
    client: RpcClient,
    payer: &Keypair,
    instructions: &[Instruction],
    options: &V2TxOptions,
) -> Result<Signature> {
    options.validate()?;
    let lookup_tables = resolve_lookup_tables(&client, &options.lookup_tables).await?;
    let sender = TxSender::new(client, options.to_tx_send_config());
    if !lookup_tables.is_empty() {
        sender.set_lookup_tables(lookup_tables).await;
    }
    sender
        .send_and_confirm(payer, instructions, &[])
        .await
        .map_err(anyhow::Error::from)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ambient_auction_api::error::AuctionError;
    use clap::Parser;
    use solana_client::{
        client_error::{ClientError, ClientErrorKind},
        rpc_request::{RpcError, RpcResponseErrorData},
        rpc_response::RpcSimulateTransactionResult,
    };
    use solana_sdk::{
        address_lookup_table::state::LookupTableMeta,
        compute_budget::ComputeBudgetInstruction,
        hash::Hash,
        instruction::{AccountMeta, InstructionError},
        message::VersionedMessage,
        transaction::{TransactionError, VersionedTransaction},
    };
    use std::{
        borrow::Cow,
        collections::HashMap,
        sync::{Arc, Mutex},
    };

    #[derive(Parser, Debug)]
    struct TestCli {
        #[command(flatten)]
        tx: V2TxOptions,
    }

    fn sample_auction_instruction(extra_readonly: Pubkey) -> Instruction {
        Instruction {
            program_id: ambient_auction_client::ID,
            accounts: vec![AccountMeta::new_readonly(extra_readonly, false)],
            data: vec![1, 2, 3],
        }
    }

    #[test]
    fn v2_tx_options_parse_lookup_table_and_compute_budget_flags() {
        let lut_a = Pubkey::new_unique();
        let lut_b = Pubkey::new_unique();
        let parsed = TestCli::parse_from([
            "test-cli",
            "--lookup-table",
            &lut_a.to_string(),
            "--lookup-table",
            &lut_b.to_string(),
            "--compute-unit-limit",
            "250000",
            "--compute-unit-price",
            "1500",
        ]);

        assert_eq!(parsed.tx.lookup_tables, vec![lut_a, lut_b]);
        assert_eq!(parsed.tx.compute_unit_limit, Some(250_000));
        assert_eq!(parsed.tx.compute_unit_price, Some(1_500));
    }

    #[test]
    fn decode_lookup_table_account_rejects_wrong_owner() {
        let wrong_owner_account = Account {
            lamports: 1_000_000,
            data: vec![0; 64],
            owner: Pubkey::new_unique(),
            executable: false,
            rent_epoch: 0,
        };

        let err = decode_lookup_table_account(Pubkey::new_unique(), &wrong_owner_account)
            .expect_err("wrong owner should be rejected");
        assert!(
            err.to_string().contains("owner mismatch"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn decode_lookup_table_account_rejects_deactivated_table() {
        let lut_key = Pubkey::new_unique();
        let serialized_lut = AddressLookupTable {
            meta: LookupTableMeta {
                deactivation_slot: 42,
                ..LookupTableMeta::default()
            },
            addresses: Cow::Owned(vec![Pubkey::new_unique()]),
        }
        .serialize_for_tests()
        .expect("lookup table should serialize");
        let deactivated_account = Account {
            lamports: 1_000_000,
            data: serialized_lut,
            owner: lookup_table_program::id(),
            executable: false,
            rent_epoch: 0,
        };

        let err = decode_lookup_table_account(lut_key, &deactivated_account)
            .expect_err("deactivated lookup table should be rejected");
        assert!(
            err.to_string().contains("deactivated"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn v2_tx_options_rejects_zero_and_over_limit_compute_unit_limit() {
        assert!(
            TestCli::try_parse_from(["test-cli", "--compute-unit-limit", "0"]).is_err(),
            "compute unit limit 0 must be rejected"
        );
        assert!(
            TestCli::try_parse_from(["test-cli", "--compute-unit-limit", "1400001"]).is_err(),
            "compute unit limit above 1_400_000 must be rejected"
        );
        assert_eq!(
            TestCli::parse_from(["test-cli", "--compute-unit-limit", "1"])
                .tx
                .compute_unit_limit,
            Some(1)
        );
        assert_eq!(
            TestCli::parse_from(["test-cli", "--compute-unit-limit", "1400000"])
                .tx
                .compute_unit_limit,
            Some(1_400_000)
        );
    }

    #[derive(Default)]
    struct MockRpcState {
        accounts: Mutex<HashMap<Pubkey, Account>>,
        get_multiple_accounts_batch_sizes: Mutex<Vec<usize>>,
        truncate_next_multiple_accounts: Mutex<Option<usize>>,
        preflight_error: Mutex<Option<TransactionError>>,
        confirmed_error: Mutex<Option<TransactionError>>,
        sent_transaction: Mutex<Option<VersionedTransaction>>,
    }

    impl MockRpcState {
        fn client(self: &Arc<Self>) -> RpcClient {
            RpcClient::new_sender(
                MockRpcSender(Arc::clone(self)),
                solana_client::rpc_client::RpcClientConfig::with_commitment(
                    CommitmentConfig::confirmed(),
                ),
            )
        }

        fn insert_active_lookup_table(&self, key: Pubkey, addresses: Vec<Pubkey>) {
            let data = AddressLookupTable {
                meta: LookupTableMeta::default(),
                addresses: Cow::Owned(addresses),
            }
            .serialize_for_tests()
            .expect("lookup table should serialize");
            self.accounts.lock().expect("lock poisoned").insert(
                key,
                Account {
                    lamports: 1_000_000,
                    data,
                    owner: lookup_table_program::id(),
                    executable: false,
                    rent_epoch: 0,
                },
            );
        }

        fn insert_deactivated_lookup_table(
            &self,
            key: Pubkey,
            deactivation_slot: u64,
            addresses: Vec<Pubkey>,
        ) {
            let data = AddressLookupTable {
                meta: LookupTableMeta {
                    deactivation_slot,
                    ..LookupTableMeta::default()
                },
                addresses: Cow::Owned(addresses),
            }
            .serialize_for_tests()
            .expect("lookup table should serialize");
            self.accounts.lock().expect("lock poisoned").insert(
                key,
                Account {
                    lamports: 1_000_000,
                    data,
                    owner: lookup_table_program::id(),
                    executable: false,
                    rent_epoch: 0,
                },
            );
        }
    }

    struct MockRpcSender(Arc<MockRpcState>);

    impl solana_client::rpc_sender::RpcSender for MockRpcSender {
        fn send<'life0, 'async_trait>(
            &'life0 self,
            request: solana_client::rpc_request::RpcRequest,
            params: serde_json::Value,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = solana_client::client_error::Result<serde_json::Value>,
                    > + Send
                    + 'async_trait,
            >,
        >
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            use base64::{engine::general_purpose::STANDARD as BASE64_STANDARD, Engine as _};
            use solana_account_decoder_client_types::{
                UiAccount, UiAccountData, UiAccountEncoding,
            };
            use solana_client::rpc_response::{
                Response as RpcResponse, RpcBlockhash, RpcResponseContext,
            };

            Box::pin(async move {
                let context = RpcResponseContext {
                    slot: 100,
                    api_version: None,
                };
                match request {
                    solana_client::rpc_request::RpcRequest::GetMultipleAccounts => {
                        let keys = params[0].as_array().expect("pubkey list");
                        self.0
                            .get_multiple_accounts_batch_sizes
                            .lock()
                            .expect("lock poisoned")
                            .push(keys.len());
                        let accounts = self.0.accounts.lock().expect("lock poisoned");
                        let mut values: Vec<Option<UiAccount>> = keys
                            .iter()
                            .map(|item| {
                                let key: Pubkey = item
                                    .as_str()
                                    .expect("pubkey string")
                                    .parse()
                                    .expect("valid pubkey");
                                accounts.get(&key).map(|account| UiAccount {
                                    lamports: account.lamports,
                                    data: UiAccountData::Binary(
                                        BASE64_STANDARD.encode(&account.data),
                                        UiAccountEncoding::Base64,
                                    ),
                                    owner: account.owner.to_string(),
                                    executable: account.executable,
                                    rent_epoch: account.rent_epoch,
                                    space: Some(account.data.len() as u64),
                                })
                            })
                            .collect();
                        if let Some(limit) = self
                            .0
                            .truncate_next_multiple_accounts
                            .lock()
                            .expect("lock poisoned")
                            .take()
                        {
                            values.truncate(limit);
                        }
                        Ok(serde_json::json!(RpcResponse {
                            context,
                            value: values,
                        }))
                    }
                    solana_client::rpc_request::RpcRequest::GetLatestBlockhash => {
                        Ok(serde_json::json!(RpcResponse {
                            context,
                            value: RpcBlockhash {
                                blockhash: Hash::new_from_array([0x42; 32]).to_string(),
                                last_valid_block_height: 500,
                            },
                        }))
                    }
                    solana_client::rpc_request::RpcRequest::SendTransaction => {
                        let raw_tx = BASE64_STANDARD
                            .decode(params[0].as_str().expect("base64 transaction"))
                            .expect("valid base64 transaction");
                        let tx: VersionedTransaction =
                            bincode::deserialize(&raw_tx).expect("signed transaction");
                        let signature = tx.signatures[0];
                        *self.0.sent_transaction.lock().expect("lock poisoned") = Some(tx);
                        if let Some(tx_err) =
                            self.0.preflight_error.lock().expect("lock poisoned").take()
                        {
                            return Err(ClientError::from(ClientErrorKind::RpcError(
                                RpcError::RpcResponseError {
                                    code: -32002,
                                    message: "Transaction simulation failed".to_string(),
                                    data: RpcResponseErrorData::SendTransactionPreflightFailure(
                                        RpcSimulateTransactionResult {
                                            err: Some(tx_err),
                                            logs: None,
                                            accounts: None,
                                            units_consumed: Some(10_000),
                                            return_data: None,
                                            inner_instructions: None,
                                            replacement_blockhash: None,
                                            loaded_accounts_data_size: None,
                                        },
                                    ),
                                },
                            )));
                        }
                        Ok(serde_json::json!(signature.to_string()))
                    }
                    solana_client::rpc_request::RpcRequest::GetSignatureStatuses => {
                        let error = self.0.confirmed_error.lock().expect("lock poisoned").take();
                        let status = error.as_ref().map_or(Ok(()), Err);
                        Ok(serde_json::json!(RpcResponse {
                            context,
                            value: vec![serde_json::json!({
                                "slot": 100,
                                "confirmations": 1,
                                "status": status,
                                "err": error,
                                "confirmationStatus": "confirmed"
                            })],
                        }))
                    }
                    other => panic!("unexpected RPC request in test: {other:?}"),
                }
            })
        }

        fn get_transport_stats(&self) -> solana_client::rpc_sender::RpcTransportStats {
            solana_client::rpc_sender::RpcTransportStats::default()
        }

        fn url(&self) -> String {
            "http://mock.invalid".to_string()
        }
    }

    #[tokio::test]
    async fn resolve_lookup_tables_chunks_requests_by_100_and_deduplicates() {
        let state = Arc::new(MockRpcState::default());
        let mut keys = Vec::with_capacity(106);
        for _ in 0..105 {
            let key = Pubkey::new_unique();
            state.insert_active_lookup_table(key, vec![Pubkey::new_unique()]);
            keys.push(key);
        }
        // Duplicate an earlier key to verify deduplication preserves first-seen order.
        keys.push(keys[0]);

        let resolved = resolve_lookup_tables(&state.client(), &keys)
            .await
            .expect("lookup tables should resolve across chunks");

        assert_eq!(resolved.len(), 105);
        assert_eq!(resolved[0].key, keys[0]);
        assert_eq!(resolved[104].key, keys[104]);
        assert_eq!(
            *state
                .get_multiple_accounts_batch_sizes
                .lock()
                .expect("lock poisoned"),
            vec![100, 5]
        );
    }

    #[tokio::test]
    async fn resolve_lookup_tables_rejects_short_rpc_response() {
        let state = Arc::new(MockRpcState::default());
        let key_a = Pubkey::new_unique();
        let key_b = Pubkey::new_unique();
        state.insert_active_lookup_table(key_a, vec![Pubkey::new_unique()]);
        state.insert_active_lookup_table(key_b, vec![Pubkey::new_unique()]);
        *state
            .truncate_next_multiple_accounts
            .lock()
            .expect("lock poisoned") = Some(1);

        let err = resolve_lookup_tables(&state.client(), &[key_a, key_b])
            .await
            .expect_err("short RPC reply must fail");
        assert!(
            err.to_string().contains("returned 1") && err.to_string().contains("2"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn send_uses_compute_options_once_and_reuses_the_resolved_lookup_table() {
        let lut_key = Pubkey::new_unique();
        let looked_up = Pubkey::new_unique();
        let payer = Keypair::new();
        let ix = sample_auction_instruction(looked_up);
        let options = V2TxOptions {
            lookup_tables: vec![lut_key, lut_key],
            compute_unit_limit: Some(200_000),
            compute_unit_price: Some(1_000),
        };

        let limit = ComputeBudgetInstruction::set_compute_unit_limit(200_000);
        let price = ComputeBudgetInstruction::set_compute_unit_price(1_000);
        let existing_limit = ComputeBudgetInstruction::set_compute_unit_limit(150_000);

        for (instructions, expected_budget) in [
            (vec![ix.clone()], [limit, price.clone()]),
            (
                vec![existing_limit.clone(), ix.clone()],
                [price, existing_limit],
            ),
        ] {
            let state = Arc::new(MockRpcState::default());
            state.insert_active_lookup_table(lut_key, vec![looked_up]);
            let signature =
                send_and_confirm_v2_instructions(state.client(), &payer, &instructions, &options)
                    .await
                    .expect("transaction should confirm");
            let tx = state.sent_transaction.lock().unwrap().take().unwrap();
            assert_eq!(tx.signatures, [signature]);
            tx.verify_and_hash_message().expect("valid signature");
            let VersionedMessage::V0(message) = tx.message else {
                panic!("expected v0 message");
            };

            assert_eq!(
                *state.get_multiple_accounts_batch_sizes.lock().unwrap(),
                [1]
            );
            assert_eq!(message.address_table_lookups.len(), 1);
            assert_eq!(message.address_table_lookups[0].account_key, lut_key);
            assert_eq!(message.address_table_lookups[0].readonly_indexes, [0]);
            assert!(!message.account_keys.contains(&looked_up));
            assert_eq!(message.instructions.len(), 3);
            let expected = expected_budget.iter().chain([&ix]);
            for (compiled, instruction) in message.instructions.iter().zip(expected) {
                assert_eq!(
                    message.account_keys[usize::from(compiled.program_id_index)],
                    instruction.program_id
                );
                assert_eq!(compiled.data, instruction.data);
            }
        }
    }

    #[tokio::test]
    async fn send_and_confirm_v2_instructions_rejects_deactivated_lut_before_sending() {
        let state = Arc::new(MockRpcState::default());
        let lut_key = Pubkey::new_unique();
        state.insert_deactivated_lookup_table(lut_key, 99, vec![Pubkey::new_unique()]);

        let payer = Keypair::new();
        let ix = sample_auction_instruction(Pubkey::new_unique());
        let options = V2TxOptions {
            lookup_tables: vec![lut_key],
            compute_unit_limit: None,
            compute_unit_price: None,
        };

        let err = send_and_confirm_v2_instructions(state.client(), &payer, &[ix], &options)
            .await
            .expect_err("deactivated lookup table must be rejected");
        assert!(err.to_string().contains("deactivated"), "got: {err}");
        assert!(state.sent_transaction.lock().unwrap().is_none());
    }

    #[tokio::test]
    async fn send_decodes_only_auction_errors_during_preflight_and_confirmation() {
        let payer = Keypair::new();
        let instructions = [sample_auction_instruction(Pubkey::new_unique())];
        let options = V2TxOptions {
            compute_unit_limit: Some(200_000),
            ..V2TxOptions::default()
        };
        let auction_error = AuctionError::VerificationDisputeWindowClosed;

        // The limit is at index 0, the auction instruction at 1, and 9 is out of bounds.
        for index in [0, 1, 9] {
            let state = Arc::new(MockRpcState::default());
            for failure in [&state.preflight_error, &state.confirmed_error] {
                *failure.lock().unwrap() = Some(TransactionError::InstructionError(
                    index,
                    InstructionError::Custom(auction_error.code()),
                ));
                let error = send_and_confirm_v2_instructions(
                    state.client(),
                    &payer,
                    &instructions,
                    &options,
                )
                .await
                .expect_err("instruction should fail")
                .to_string();
                assert_eq!(
                    error.contains("VerificationDisputeWindowClosed"),
                    index == 1,
                    "{error}"
                );
                assert_eq!(
                    error.contains(auction_error.message()),
                    index == 1,
                    "{error}"
                );
            }
        }
    }
}
