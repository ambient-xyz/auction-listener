use ambient_auction_api::BundleVerificationDisputeV2Kind;
use ambient_auction_client::sdk::BundleDisputeRound;
use ambient_auction_listener::{
    v2_tx::{self, V2TxOptions},
    CLIENT_URL,
};
use anyhow::{anyhow, Result};
use clap::{Parser, ValueEnum};
use solana_sdk::{
    instruction::Instruction, pubkey::Pubkey, signature::read_keypair_file, signer::Signer,
};
use std::path::PathBuf;

/// Submit a V2 bundle verification dispute transaction.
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
    /// Optional dispute round index for follow-up disputes on the same escrow
    #[arg(long)]
    round: Option<u32>,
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

struct DisputeSubmission {
    bundle_verification_dispute: Pubkey,
    bond_refund_recipient: Pubkey,
    instruction: Instruction,
}

fn build_dispute_submission(cli: &Cli, dispute_payer_pubkey: Pubkey) -> DisputeSubmission {
    let bond_refund_recipient = cli.bond_refund_recipient.unwrap_or(dispute_payer_pubkey);
    let dispute_round = match cli.round {
        Some(round) => BundleDisputeRound::from((cli.bundle_escrow, round)),
        None => BundleDisputeRound::from(cli.bundle_escrow),
    };
    let bundle_verification_dispute = match cli.round {
        Some(round) => ambient_auction_client::sdk::find_bundle_verification_dispute_v2_for_round(
            ambient_auction_client::ID,
            cli.bundle_escrow,
            round,
        ),
        None => ambient_auction_client::sdk::find_bundle_verification_dispute_v2(
            ambient_auction_client::ID,
            cli.bundle_escrow,
        ),
    };
    let instruction = ambient_auction_client::sdk::dispute_bundle_verification_v2(
        ambient_auction_client::ID,
        dispute_payer_pubkey,
        dispute_round,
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
    DisputeSubmission {
        bundle_verification_dispute,
        bond_refund_recipient,
        instruction,
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let dispute_payer = read_keypair_file(&cli.dispute_payer_keypair)
        .map_err(|err| anyhow!("failed to read dispute payer keypair: {err}"))?;
    let dispute_payer_pubkey = dispute_payer.pubkey();
    let submission = build_dispute_submission(&cli, dispute_payer_pubkey);

    let client = v2_tx::new_rpc_client(&cli.cluster_rpc);
    let sig = v2_tx::send_and_confirm_v2_instructions(
        client,
        &dispute_payer,
        std::slice::from_ref(&submission.instruction),
        &cli.tx_options,
    )
    .await?;

    println!("Bundle escrow: {}", cli.bundle_escrow);
    println!(
        "Bundle verification dispute: {}",
        submission.bundle_verification_dispute
    );
    if let Some(round) = cli.round {
        println!("Dispute round: {round}");
    }
    println!("Dispute payer: {dispute_payer_pubkey}");
    println!(
        "Bond refund recipient: {}",
        submission.bond_refund_recipient
    );
    println!("Signature: {sig}");

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use ambient_auction_api::{DisputeBundleVerificationV2Args, AUCTION_VERIFIERS_HISTORY_ID};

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

    #[test]
    fn dispute_bundle_verification_v2_paid_dispute_includes_verifiers_history_account() {
        let bundle_escrow = Pubkey::new_unique();
        let payer = Pubkey::new_unique();
        let refund_recipient = Pubkey::new_unique();
        let cli = Cli::parse_from([
            "dispute-bundle-verification-v2",
            "--dispute-payer-keypair",
            "payer.json",
            "--bundle-escrow",
            &bundle_escrow.to_string(),
            "--kind",
            "paid-verdict-dispute",
            "--bond-refund-recipient",
            &refund_recipient.to_string(),
        ]);

        let submission = build_dispute_submission(&cli, payer);
        assert_eq!(submission.bond_refund_recipient, refund_recipient);
        assert_eq!(submission.instruction.accounts.len(), 7);
        assert_eq!(
            submission.instruction.accounts[6].pubkey,
            Pubkey::new_from_array(AUCTION_VERIFIERS_HISTORY_ID)
        );
        assert!(!submission.instruction.accounts[6].is_writable);

        let (args, round) =
            DisputeBundleVerificationV2Args::decode_with_round(&submission.instruction.data[1..])
                .expect("dispute args should decode");
        assert_eq!(
            args.kind,
            BundleVerificationDisputeV2Kind::PaidVerdictDispute
        );
        assert_eq!(round, None);
    }

    #[test]
    fn dispute_bundle_verification_v2_missed_dispute_with_round_encodes_round_pda_and_args() {
        let bundle_escrow = Pubkey::new_unique();
        let payer = Pubkey::new_unique();
        let cli = Cli::parse_from([
            "dispute-bundle-verification-v2",
            "--dispute-payer-keypair",
            "payer.json",
            "--bundle-escrow",
            &bundle_escrow.to_string(),
            "--kind",
            "missed-verification",
            "--round",
            "2",
        ]);

        let submission = build_dispute_submission(&cli, payer);
        let expected_pda =
            ambient_auction_client::sdk::find_bundle_verification_dispute_v2_for_round(
                ambient_auction_client::ID,
                bundle_escrow,
                2,
            );
        assert_eq!(submission.bundle_verification_dispute, expected_pda);
        assert_eq!(submission.bond_refund_recipient, payer);
        assert_eq!(submission.instruction.accounts.len(), 6);
        assert_eq!(submission.instruction.accounts[2].pubkey, expected_pda);

        let (args, round) =
            DisputeBundleVerificationV2Args::decode_with_round(&submission.instruction.data[1..])
                .expect("dispute round args should decode");
        assert_eq!(
            args.kind,
            BundleVerificationDisputeV2Kind::MissedVerification
        );
        assert_eq!(round, Some(2));
    }
}
