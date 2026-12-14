//! Shared v0 transaction compilation, lookup-table resolution, and error decoding for V2 admin CLIs.

use ambient_auction_client::{
    sdk::decode_transaction_error_with_instructions,
    tx_sender::prepend_compute_budget_instructions, ComputeBudgetConfig, TxSendConfig, TxSender,
};
use anyhow::{anyhow, bail, Context as _, Result};
use clap::Args;
use solana_client::{client_error::ClientError, nonblocking::rpc_client::RpcClient};
use solana_sdk::{
    account::Account,
    address_lookup_table::{program as lookup_table_program, state::AddressLookupTable},
    commitment_config::CommitmentConfig,
    hash::Hash,
    instruction::Instruction,
    message::{v0::Message, AddressLookupTableAccount, VersionedMessage},
    pubkey::Pubkey,
    signature::{Keypair, Signature},
    signer::Signer as _,
    transaction::VersionedTransaction,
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

/// Prepends missing compute-budget instructions, compiles a v0 message, and signs the transaction.
///
/// # Errors
///
/// Returns an error if transaction options are invalid or v0 message compilation or signing fails.
pub fn compile_v2_transaction(
    payer: &Keypair,
    instructions: &[Instruction],
    lookup_tables: &[AddressLookupTableAccount],
    recent_blockhash: Hash,
    options: &V2TxOptions,
) -> Result<(Vec<Instruction>, VersionedTransaction)> {
    options.validate()?;
    let (compiled_instructions, _) =
        prepend_compute_budget_instructions(instructions, options.compute_budget_config());
    let message = Message::try_compile(
        &payer.pubkey(),
        &compiled_instructions,
        lookup_tables,
        recent_blockhash,
    )
    .context("failed to compile v0 transaction message")?;
    let tx = VersionedTransaction::try_new(VersionedMessage::V0(message), &[payer])
        .context("failed to sign v0 transaction")?;
    Ok((compiled_instructions, tx))
}

/// Formats a Solana RPC [`ClientError`], decoding auction custom instruction failures into
/// human-readable `AuctionError` names and messages without misattributing non-auction or
/// out-of-bounds instruction errors.
#[must_use]
pub fn format_v2_client_error(error: ClientError, instructions: &[Instruction]) -> anyhow::Error {
    if let Some(tx_error) = error.get_transaction_error() {
        let decoded = decode_transaction_error_with_instructions(
            tx_error,
            instructions,
            ambient_auction_client::ID,
        );
        if decoded.auction_program_error().is_some() {
            return anyhow::Error::new(error).context(decoded.to_string());
        }
    }
    anyhow::Error::new(error)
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
        client_error::ClientErrorKind,
        rpc_request::{RpcError, RpcResponseErrorData},
        rpc_response::RpcSimulateTransactionResult,
    };
    use solana_sdk::{
        address_lookup_table::state::LookupTableMeta,
        compute_budget::ComputeBudgetInstruction,
        instruction::{AccountMeta, InstructionError},
        transaction::TransactionError,
    };
    use std::borrow::Cow;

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
    fn compile_v2_transaction_prepends_compute_budget_instructions_when_requested() {
        let payer = Keypair::new();
        let target_account = Pubkey::new_unique();
        let auction_ix = sample_auction_instruction(target_account);
        let options = V2TxOptions {
            lookup_tables: Vec::new(),
            compute_unit_limit: Some(300_000),
            compute_unit_price: Some(5_000),
        };

        let (compiled_ixs, tx) = compile_v2_transaction(
            &payer,
            std::slice::from_ref(&auction_ix),
            &[],
            Hash::new_unique(),
            &options,
        )
        .expect("transaction should compile");

        assert_eq!(
            compiled_ixs,
            vec![
                ComputeBudgetInstruction::set_compute_unit_limit(300_000),
                ComputeBudgetInstruction::set_compute_unit_price(5_000),
                auction_ix,
            ]
        );
        let VersionedMessage::V0(message) = &tx.message else {
            panic!("expected v0 message");
        };
        assert_eq!(message.instructions.len(), 3);
    }

    #[test]
    fn decode_lookup_table_and_compile_v2_transaction_resolves_addresses_into_v0_lookups() {
        let payer = Keypair::new();
        let lut_key = Pubkey::new_unique();
        let looked_up_account = Pubkey::new_unique();
        let serialized_lut = AddressLookupTable {
            meta: LookupTableMeta::default(),
            addresses: Cow::Owned(vec![looked_up_account]),
        }
        .serialize_for_tests()
        .expect("lookup table should serialize");
        let raw_account = Account {
            lamports: 1_000_000,
            data: serialized_lut,
            owner: lookup_table_program::id(),
            executable: false,
            rent_epoch: 0,
        };

        let decoded_lut =
            decode_lookup_table_account(lut_key, &raw_account).expect("lookup table should decode");
        assert_eq!(decoded_lut.key, lut_key);
        assert_eq!(decoded_lut.addresses, vec![looked_up_account]);

        let auction_ix = sample_auction_instruction(looked_up_account);
        let (_, tx) = compile_v2_transaction(
            &payer,
            &[auction_ix],
            &[decoded_lut],
            Hash::new_unique(),
            &V2TxOptions::default(),
        )
        .expect("v0 transaction with lookup table should compile");

        let VersionedMessage::V0(message) = &tx.message else {
            panic!("expected v0 message");
        };
        assert_eq!(message.address_table_lookups.len(), 1);
        assert_eq!(message.address_table_lookups[0].account_key, lut_key);
        assert_eq!(message.address_table_lookups[0].readonly_indexes, vec![0]);
        assert!(!message.account_keys.contains(&looked_up_account));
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
    fn format_v2_client_error_decodes_custom_auction_error_from_preflight_with_compute_budget_prefix(
    ) {
        let auction_ix = sample_auction_instruction(Pubkey::new_unique());
        let instructions = vec![
            ComputeBudgetInstruction::set_compute_unit_limit(200_000),
            auction_ix,
        ];
        let preflight_error =
            ClientError::from(ClientErrorKind::RpcError(RpcError::RpcResponseError {
                code: -32002,
                message: "Transaction simulation failed".to_string(),
                data: RpcResponseErrorData::SendTransactionPreflightFailure(
                    RpcSimulateTransactionResult {
                        err: Some(TransactionError::InstructionError(
                            1,
                            InstructionError::Custom(
                                AuctionError::VerificationDisputeWindowClosed.code(),
                            ),
                        )),
                        logs: Some(vec!["Program failed".to_string()]),
                        accounts: None,
                        units_consumed: Some(12_345),
                        return_data: None,
                        inner_instructions: None,
                        replacement_blockhash: None,
                        loaded_accounts_data_size: None,
                    },
                ),
            }));

        let formatted = format_v2_client_error(preflight_error, &instructions);
        let display = formatted.to_string();
        assert!(
            display.contains("VerificationDisputeWindowClosed"),
            "missing AuctionError name in: {display}"
        );
        assert!(
            display.contains(AuctionError::VerificationDisputeWindowClosed.message()),
            "missing AuctionError message in: {display}"
        );
    }

    #[test]
    fn format_v2_client_error_decodes_confirmed_transaction_custom_auction_error() {
        let auction_ix = sample_auction_instruction(Pubkey::new_unique());
        let tx_error = ClientError::from(ClientErrorKind::TransactionError(
            TransactionError::InstructionError(
                0,
                InstructionError::Custom(AuctionError::UnauthorizedConfigPolicyAuthority.code()),
            ),
        ));

        let formatted = format_v2_client_error(tx_error, &[auction_ix]);
        let display = formatted.to_string();
        assert!(
            display.contains("UnauthorizedConfigPolicyAuthority"),
            "missing AuctionError name in: {display}"
        );
        assert!(
            display.contains(AuctionError::UnauthorizedConfigPolicyAuthority.message()),
            "missing AuctionError message in: {display}"
        );
    }

    #[test]
    fn format_v2_client_error_does_not_mislabel_non_auction_custom_errors() {
        let non_auction_ix = ComputeBudgetInstruction::set_compute_unit_limit(200_000);
        let auction_ix = sample_auction_instruction(Pubkey::new_unique());
        let instructions = vec![non_auction_ix, auction_ix];
        let tx_error = ClientError::from(ClientErrorKind::TransactionError(
            TransactionError::InstructionError(
                0,
                InstructionError::Custom(AuctionError::UnauthorizedConfigPolicyAuthority.code()),
            ),
        ));

        let formatted = format_v2_client_error(tx_error, &instructions);
        let display = formatted.to_string();
        assert!(
            !display.contains("UnauthorizedConfigPolicyAuthority"),
            "non-auction instruction custom error was misdecoded as AuctionError: {display}"
        );
    }

    #[test]
    fn format_v2_client_error_does_not_mislabel_out_of_bounds_instruction_index() {
        let auction_ix = sample_auction_instruction(Pubkey::new_unique());
        let tx_error = ClientError::from(ClientErrorKind::TransactionError(
            TransactionError::InstructionError(
                5,
                InstructionError::Custom(AuctionError::UnauthorizedConfigPolicyAuthority.code()),
            ),
        ));

        let formatted = format_v2_client_error(tx_error, &[auction_ix]);
        let display = formatted.to_string();
        assert!(
            !display.contains("UnauthorizedConfigPolicyAuthority"),
            "out-of-bounds instruction custom error was misdecoded as AuctionError: {display}"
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

    #[test]
    fn compile_v2_transaction_skips_duplicate_compute_budget_instructions() {
        let payer = Keypair::new();
        let existing_limit = ComputeBudgetInstruction::set_compute_unit_limit(150_000);
        let existing_price = ComputeBudgetInstruction::set_compute_unit_price(2_500);
        let auction_ix = sample_auction_instruction(Pubkey::new_unique());
        let options = V2TxOptions {
            lookup_tables: Vec::new(),
            compute_unit_limit: Some(300_000),
            compute_unit_price: Some(5_000),
        };

        let (compiled_ixs, _) = compile_v2_transaction(
            &payer,
            &[existing_limit.clone(), auction_ix.clone()],
            &[],
            Hash::new_unique(),
            &options,
        )
        .expect("transaction should compile");
        assert_eq!(
            compiled_ixs,
            vec![
                ComputeBudgetInstruction::set_compute_unit_price(5_000),
                existing_limit.clone(),
                auction_ix.clone(),
            ]
        );

        let (compiled_ixs, _) = compile_v2_transaction(
            &payer,
            &[existing_price.clone(), auction_ix.clone()],
            &[],
            Hash::new_unique(),
            &options,
        )
        .expect("transaction should compile");
        assert_eq!(
            compiled_ixs,
            vec![
                ComputeBudgetInstruction::set_compute_unit_limit(300_000),
                existing_price.clone(),
                auction_ix.clone(),
            ]
        );

        let (compiled_ixs, _) = compile_v2_transaction(
            &payer,
            &[
                existing_limit.clone(),
                existing_price.clone(),
                auction_ix.clone(),
            ],
            &[],
            Hash::new_unique(),
            &options,
        )
        .expect("transaction should compile");
        assert_eq!(
            compiled_ixs,
            vec![existing_limit, existing_price, auction_ix]
        );
    }

    struct MockRpcState {
        accounts: std::sync::Mutex<std::collections::HashMap<Pubkey, Account>>,
        get_multiple_accounts_batch_sizes: std::sync::Mutex<Vec<usize>>,
        truncate_next_multiple_accounts: std::sync::Mutex<Option<usize>>,
        preflight_error: std::sync::Mutex<Option<TransactionError>>,
        sent_tx_count: std::sync::atomic::AtomicUsize,
        last_sent_signature: std::sync::Mutex<Option<Signature>>,
        blockhash: Hash,
    }

    impl MockRpcState {
        fn new() -> Self {
            Self {
                accounts: std::sync::Mutex::new(std::collections::HashMap::new()),
                get_multiple_accounts_batch_sizes: std::sync::Mutex::new(Vec::new()),
                truncate_next_multiple_accounts: std::sync::Mutex::new(None),
                preflight_error: std::sync::Mutex::new(None),
                sent_tx_count: std::sync::atomic::AtomicUsize::new(0),
                last_sent_signature: std::sync::Mutex::new(None),
                blockhash: Hash::new_from_array([0x42; 32]),
            }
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

    struct MockRpcSender(std::sync::Arc<MockRpcState>);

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
                                blockhash: self.0.blockhash.to_string(),
                                last_valid_block_height: 500,
                            },
                        }))
                    }
                    solana_client::rpc_request::RpcRequest::SendTransaction => {
                        self.0
                            .sent_tx_count
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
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
                        let raw_tx = BASE64_STANDARD
                            .decode(params[0].as_str().expect("base64 transaction"))
                            .expect("valid base64 transaction");
                        assert_eq!(raw_tx[0], 1, "expected single-signature transaction");
                        let signature =
                            Signature::try_from(&raw_tx[1..65]).expect("64-byte signature");
                        *self.0.last_sent_signature.lock().expect("lock poisoned") =
                            Some(signature);
                        Ok(serde_json::json!(signature.to_string()))
                    }
                    solana_client::rpc_request::RpcRequest::GetSignatureStatuses => {
                        Ok(serde_json::json!(RpcResponse {
                            context,
                            value: vec![serde_json::json!({
                                "slot": 100,
                                "confirmations": 1,
                                "status": { "Ok": null },
                                "err": null,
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
        let state = std::sync::Arc::new(MockRpcState::new());
        let mut keys = Vec::with_capacity(106);
        for _ in 0..105 {
            let key = Pubkey::new_unique();
            state.insert_active_lookup_table(key, vec![Pubkey::new_unique()]);
            keys.push(key);
        }
        // Duplicate an earlier key to verify deduplication preserves first-seen order.
        keys.push(keys[0]);

        let client = RpcClient::new_sender(
            MockRpcSender(std::sync::Arc::clone(&state)),
            solana_client::rpc_client::RpcClientConfig::with_commitment(
                CommitmentConfig::confirmed(),
            ),
        );
        let resolved = resolve_lookup_tables(&client, &keys)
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
        let state = std::sync::Arc::new(MockRpcState::new());
        let key_a = Pubkey::new_unique();
        let key_b = Pubkey::new_unique();
        state.insert_active_lookup_table(key_a, vec![Pubkey::new_unique()]);
        state.insert_active_lookup_table(key_b, vec![Pubkey::new_unique()]);
        *state
            .truncate_next_multiple_accounts
            .lock()
            .expect("lock poisoned") = Some(1);

        let client = RpcClient::new_sender(
            MockRpcSender(std::sync::Arc::clone(&state)),
            solana_client::rpc_client::RpcClientConfig::with_commitment(
                CommitmentConfig::confirmed(),
            ),
        );
        let err = resolve_lookup_tables(&client, &[key_a, key_b])
            .await
            .expect_err("short RPC reply must fail");
        assert!(
            err.to_string().contains("returned 1") && err.to_string().contains("2"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn send_and_confirm_v2_instructions_confirms_via_tx_sender_without_refetching_luts() {
        let state = std::sync::Arc::new(MockRpcState::new());
        let lut_key = Pubkey::new_unique();
        let looked_up = Pubkey::new_unique();
        state.insert_active_lookup_table(lut_key, vec![looked_up]);

        let client = RpcClient::new_sender(
            MockRpcSender(std::sync::Arc::clone(&state)),
            solana_client::rpc_client::RpcClientConfig::with_commitment(
                CommitmentConfig::confirmed(),
            ),
        );
        let payer = Keypair::new();
        let ix = sample_auction_instruction(looked_up);
        let options = V2TxOptions {
            lookup_tables: vec![lut_key, lut_key],
            compute_unit_limit: Some(200_000),
            compute_unit_price: Some(1_000),
        };

        let signature = send_and_confirm_v2_instructions(client, &payer, &[ix], &options)
            .await
            .expect("transaction should confirm");
        assert_eq!(
            Some(signature),
            *state.last_sent_signature.lock().expect("lock poisoned")
        );
        assert_eq!(
            *state
                .get_multiple_accounts_batch_sizes
                .lock()
                .expect("lock poisoned"),
            vec![1],
            "lookup table must be fetched once and reused by TxSender"
        );
    }

    #[tokio::test]
    async fn send_and_confirm_v2_instructions_rejects_deactivated_lut_before_sending() {
        let state = std::sync::Arc::new(MockRpcState::new());
        let lut_key = Pubkey::new_unique();
        state.insert_deactivated_lookup_table(lut_key, 99, vec![Pubkey::new_unique()]);

        let client = RpcClient::new_sender(
            MockRpcSender(std::sync::Arc::clone(&state)),
            solana_client::rpc_client::RpcClientConfig::with_commitment(
                CommitmentConfig::confirmed(),
            ),
        );
        let payer = Keypair::new();
        let ix = sample_auction_instruction(Pubkey::new_unique());
        let options = V2TxOptions {
            lookup_tables: vec![lut_key],
            compute_unit_limit: None,
            compute_unit_price: None,
        };

        let err = send_and_confirm_v2_instructions(client, &payer, &[ix], &options)
            .await
            .expect_err("deactivated lookup table must be rejected");
        assert!(err.to_string().contains("deactivated"), "got: {err}");
        assert_eq!(
            state
                .sent_tx_count
                .load(std::sync::atomic::Ordering::Relaxed),
            0
        );
    }

    #[tokio::test]
    async fn send_and_confirm_v2_instructions_decodes_preflight_auction_error_and_guards_oob_index()
    {
        let payer = Keypair::new();
        let ix = sample_auction_instruction(Pubkey::new_unique());
        let options = V2TxOptions {
            lookup_tables: Vec::new(),
            compute_unit_limit: Some(200_000),
            compute_unit_price: None,
        };

        // Auction instruction is at index 1 after the prepended compute-unit limit.
        let state = std::sync::Arc::new(MockRpcState::new());
        *state.preflight_error.lock().expect("lock poisoned") =
            Some(TransactionError::InstructionError(
                1,
                InstructionError::Custom(AuctionError::VerificationDisputeWindowClosed.code()),
            ));
        let client = RpcClient::new_sender(
            MockRpcSender(std::sync::Arc::clone(&state)),
            solana_client::rpc_client::RpcClientConfig::with_commitment(
                CommitmentConfig::confirmed(),
            ),
        );
        let err =
            send_and_confirm_v2_instructions(client, &payer, std::slice::from_ref(&ix), &options)
                .await
                .expect_err("preflight auction error should fail");
        assert!(
            err.to_string().contains("VerificationDisputeWindowClosed"),
            "expected decoded auction error, got: {err}"
        );

        // Out-of-bounds instruction index must not be mislabeled as an AuctionError.
        let oob_state = std::sync::Arc::new(MockRpcState::new());
        *oob_state.preflight_error.lock().expect("lock poisoned") =
            Some(TransactionError::InstructionError(
                9,
                InstructionError::Custom(AuctionError::UnauthorizedConfigPolicyAuthority.code()),
            ));
        let oob_client = RpcClient::new_sender(
            MockRpcSender(std::sync::Arc::clone(&oob_state)),
            solana_client::rpc_client::RpcClientConfig::with_commitment(
                CommitmentConfig::confirmed(),
            ),
        );
        let oob_err = send_and_confirm_v2_instructions(oob_client, &payer, &[ix], &options)
            .await
            .expect_err("out-of-bounds preflight error should fail");
        assert!(
            !oob_err
                .to_string()
                .contains("UnauthorizedConfigPolicyAuthority"),
            "out-of-bounds error was mislabeled: {oob_err}"
        );
    }
}
