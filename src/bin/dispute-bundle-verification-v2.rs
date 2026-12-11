use ambient_auction_api::BundleVerificationDisputeV2Kind;
use ambient_auction_listener::{
    v2_tx::{self, V2TxOptions},
    CLIENT_URL,
};
use anyhow::{anyhow, Result};
use clap::{Parser, ValueEnum};
use solana_sdk::{pubkey::Pubkey, signature::read_keypair_file, signer::Signer};
use std::path::PathBuf;

#[derive(Parser, Debug)]
struct Cli {
    /// Solana RPC cluster URL
    #[arg(short = 'r', long, default_value = CLIENT_URL)]
    cluster_rpc: String,
    /// Keypair that pays for the dispute account and any configured dispute bond
    #[arg(long)]
    dispute_payer_keypair: PathBuf,
    /// V2 bundle escrow account to dispute
    #[arg(long)]
    bundle_escrow: Pubkey,
    /// Dispute type to submit
    #[arg(long, value_enum)]
    kind: DisputeKindArg,
    /// Account that receives the rent refund and any refundable dispute bond
    #[arg(long)]
    bond_refund_recipient: Option<Pubkey>,
    #[command(flatten)]
    tx_options: V2TxOptions,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
enum DisputeKindArg {
    #[value(name = "missed-verification")]
    MissedVerification,
    #[value(name = "paid-verdict-dispute")]
    PaidVerdictDispute,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let dispute_payer = read_keypair_file(&cli.dispute_payer_keypair)
        .map_err(|err| anyhow!("failed to read dispute payer keypair: {err}"))?;
    let dispute_payer_pubkey = dispute_payer.pubkey();
    let bond_refund_recipient = cli.bond_refund_recipient.unwrap_or(dispute_payer_pubkey);
    let bundle_verification_dispute =
        ambient_auction_client::sdk::find_bundle_verification_dispute_v2(
            ambient_auction_client::ID,
            cli.bundle_escrow,
        );
    let ix = ambient_auction_client::sdk::dispute_bundle_verification_v2(
        ambient_auction_client::ID,
        dispute_payer_pubkey,
        cli.bundle_escrow,
        bond_refund_recipient,
        match cli.kind {
            DisputeKindArg::MissedVerification => {
                BundleVerificationDisputeV2Kind::MissedVerification
            }
            DisputeKindArg::PaidVerdictDispute => {
                BundleVerificationDisputeV2Kind::PaidVerdictDispute
            }
        },
    );

    let client = v2_tx::new_rpc_client(&cli.cluster_rpc);
    let sig = v2_tx::send_and_confirm_v2_instructions(
        &client,
        &dispute_payer,
        std::slice::from_ref(&ix),
        &cli.tx_options,
    )
    .await?;

    println!("Bundle escrow: {}", cli.bundle_escrow);
    println!("Bundle verification dispute: {bundle_verification_dispute}");
    println!("Dispute payer: {dispute_payer_pubkey}");
    println!("Bond refund recipient: {bond_refund_recipient}");
    println!("Signature: {sig}");

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dispute_bundle_verification_v2_accepts_shared_v2_tx_flags() {
        let bundle_escrow = Pubkey::new_unique().to_string();
        let lookup_table = Pubkey::new_unique().to_string();

        let parsed = Cli::try_parse_from([
            "dispute-bundle-verification-v2",
            "--dispute-payer-keypair",
            "payer.json",
            "--bundle-escrow",
            &bundle_escrow,
            "--kind",
            "missed-verification",
            "--lookup-table",
            &lookup_table,
            "--compute-unit-limit",
            "200000",
            "--compute-unit-price",
            "1000",
        ]);
        assert!(
            parsed.is_ok(),
            "expected shared v2 tx flags to parse: {parsed:?}"
        );
    }
}
