//! Shared v0 transaction compilation, lookup-table resolution, and error decoding for V2 admin CLIs.

use anyhow::{anyhow, bail, Context as _, Result};
use clap::Args;
use solana_client::{client_error::ClientError, nonblocking::rpc_client::RpcClient};
use solana_sdk::{
    account::Account,
    address_lookup_table::{program as lookup_table_program, state::AddressLookupTable},
    commitment_config::CommitmentConfig,
    compute_budget::ComputeBudgetInstruction,
    hash::Hash,
    instruction::Instruction,
    message::{v0::Message, AddressLookupTableAccount, VersionedMessage},
    pubkey::Pubkey,
    signature::{Keypair, Signature},
    signer::Signer as _,
    transaction::{TransactionError, VersionedTransaction},
};

/// Shared transaction flags for V2 admin and dispute CLIs.
#[derive(Args, Clone, Debug, Default, Eq, PartialEq)]
pub struct V2TxOptions {
    /// Address lookup table pubkey resolved into the v0 transaction message.
    #[arg(long = "lookup-table", value_name = "PUBKEY", global = true)]
    pub lookup_tables: Vec<Pubkey>,
    /// Compute unit limit requested via `ComputeBudgetInstruction`.
    #[arg(long, value_name = "UNITS", global = true)]
    pub compute_unit_limit: Option<u32>,
    /// Compute unit price in micro-lamports requested via `ComputeBudgetInstruction`.
    #[arg(long, value_name = "MICRO_LAMPORTS", global = true)]
    pub compute_unit_price: Option<u64>,
}

/// Creates a confirmed-commitment Solana JSON-RPC client for V2 admin commands.
#[must_use]
pub fn new_rpc_client(cluster_rpc: &str) -> RpcClient {
    RpcClient::new_with_commitment(cluster_rpc.to_owned(), CommitmentConfig::confirmed())
}

/// Deserializes an on-chain address lookup table account into an [`AddressLookupTableAccount`].
///
/// # Errors
///
/// Returns an error if the account is not owned by the address lookup table program or its data
/// cannot be deserialized as an active lookup table.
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
    Ok(AddressLookupTableAccount {
        key,
        addresses: table.addresses.into_owned(),
    })
}

/// Fetches and decodes unique address lookup table accounts in first-seen order.
///
/// # Errors
///
/// Returns an error if the RPC fetch fails, an account does not exist, or any fetched account is
/// not a valid address lookup table.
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
    let accounts = client
        .get_multiple_accounts(&unique_keys)
        .await
        .context("failed to fetch address lookup table accounts")?;
    unique_keys
        .into_iter()
        .zip(accounts)
        .map(|(key, maybe_account)| {
            let account = maybe_account
                .with_context(|| format!("address lookup table account {key} does not exist"))?;
            decode_lookup_table_account(key, &account)
        })
        .collect()
}

fn build_transaction_instructions(
    instructions: &[Instruction],
    options: &V2TxOptions,
) -> Vec<Instruction> {
    let extra = usize::from(options.compute_unit_limit.is_some())
        + usize::from(options.compute_unit_price.is_some());
    let mut compiled = Vec::with_capacity(extra + instructions.len());
    if let Some(units) = options.compute_unit_limit {
        compiled.push(ComputeBudgetInstruction::set_compute_unit_limit(units));
    }
    if let Some(micro_lamports) = options.compute_unit_price {
        compiled.push(ComputeBudgetInstruction::set_compute_unit_price(
            micro_lamports,
        ));
    }
    compiled.extend_from_slice(instructions);
    compiled
}

/// Prepends optional compute-budget instructions, compiles a v0 message, and signs the transaction.
///
/// # Errors
///
/// Returns an error if v0 message compilation or transaction signing fails.
pub fn compile_v2_transaction(
    payer: &Keypair,
    instructions: &[Instruction],
    lookup_tables: &[AddressLookupTableAccount],
    recent_blockhash: Hash,
    options: &V2TxOptions,
) -> Result<(Vec<Instruction>, VersionedTransaction)> {
    let compiled_instructions = build_transaction_instructions(instructions, options);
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
/// human-readable `AuctionError` names and messages.
#[must_use]
pub fn format_v2_client_error(error: ClientError, instructions: &[Instruction]) -> anyhow::Error {
    if let Some(tx_error) = error.get_transaction_error() {
        let is_non_auction_instruction = match &tx_error {
            TransactionError::InstructionError(index, _) => instructions
                .get(usize::from(*index))
                .is_some_and(|ix| ix.program_id != ambient_auction_client::ID),
            _ => false,
        };
        if !is_non_auction_instruction {
            if let Some(decoded) = ambient_auction_client::sdk::decode_transaction_error(tx_error) {
                return anyhow::Error::new(error).context(decoded.to_string());
            }
        }
    }
    anyhow::Error::new(error)
}

/// Resolves optional lookup tables, compiles a v0 transaction with optional compute-budget
/// instructions, submits it with confirmation, and decodes auction program failures.
///
/// # Errors
///
/// Returns an error if lookup-table resolution, blockhash retrieval, v0 compilation, signing, or
/// transaction submission fails.
pub async fn send_and_confirm_v2_instructions(
    client: &RpcClient,
    payer: &Keypair,
    instructions: &[Instruction],
    options: &V2TxOptions,
) -> Result<Signature> {
    let lookup_tables = resolve_lookup_tables(client, &options.lookup_tables).await?;
    let recent_blockhash = client
        .get_latest_blockhash()
        .await
        .context("failed to fetch latest blockhash")?;
    let (compiled_instructions, tx) = compile_v2_transaction(
        payer,
        instructions,
        &lookup_tables,
        recent_blockhash,
        options,
    )?;
    client
        .send_and_confirm_transaction_with_spinner(&tx)
        .await
        .map_err(|error| format_v2_client_error(error, &compiled_instructions))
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
        instruction::{AccountMeta, InstructionError},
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
}
