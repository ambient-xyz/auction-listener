use ambient_auction_api::{
    AccountLayoutVersion, ConfigPolicyV2, ConfigPolicyV2Flag, ConfigPolicyV2Flags,
    MAX_VERIFIERS_PER_AUCTION,
};
use ambient_auction_listener::{
    v2_tx::{self, V2TxOptions},
    CLIENT_URL,
};
use anyhow::{anyhow, bail, Context as _, Result};
use base64::{engine::general_purpose::STANDARD as BASE64_STANDARD, Engine as _};
use clap::Parser;
use serde::Serialize;
use solana_account_decoder_client_types::{UiAccount, UiAccountData, UiAccountEncoding};
use solana_client::nonblocking::rpc_client::RpcClient;
use solana_sdk::{
    pubkey::Pubkey,
    rent::Rent,
    signature::{read_keypair_file, Keypair},
    signer::Signer as _,
    slot_hashes::MAX_ENTRIES as SLOT_HASHES_MAX_ENTRIES,
};
use std::path::{Path, PathBuf};

const STANDARD_TIER_CONFIG_INDEX: usize = 2;
const MAX_SLOT_HISTORY_ENTRIES: u64 = SLOT_HASHES_MAX_ENTRIES as u64;

/// Initialize a ConfigPolicyV2 account or write a local validator account fixture.
#[derive(Parser, Debug)]
struct Args {
    /// Write a solana-test-validator --account JSON file for local bootstrap
    #[arg(long)]
    test_validator_account_file: Option<PathBuf>,
    /// The keypair that pays for the config-policy account when initializing a live cluster
    #[arg(long)]
    payer_keypair: Option<PathBuf>,
    /// The Solana RPC cluster URL. Defaults to http://localhost:8899 when --payer-keypair is used
    #[arg(short = 'r', long)]
    cluster_rpc: Option<String>,
    /// The first admin authority to place in admin_authorities[0]
    #[arg(long)]
    initial_admin_authority: Pubkey,
    /// The service signer pubkey to place in service_authorities[0]
    #[arg(long)]
    service_authority: Pubkey,
    /// Add AllowServicePageBackedFinalizePayout to the default page-backed finalize bypass policy
    #[arg(long)]
    enable_page_backed_finalize_payout: bool,
    /// Override the Standard tier settlement window in slots
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    standard_settlement_window_slots: Option<u64>,
    /// Override the Standard tier result window in slots
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    standard_result_window_slots: Option<u64>,
    /// Override the Standard tier verification window in slots
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    standard_verification_window_slots: Option<u64>,
    /// Override the Standard tier claim window in slots
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    standard_claim_window_slots: Option<u64>,
    /// Override the minimum bundle/auction account pairs per request
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    minimum_bundle_auction_pairs: Option<u64>,
    /// Override the maximum auction credits applied by one update
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    max_auction_credits_per_update: Option<u64>,
    /// Override the verifier count drawn for each V2 auction
    #[arg(long, value_parser = clap::value_parser!(u8).range(1..=MAX_VERIFIERS_PER_AUCTION as i64))]
    v2_verifiers_per_auction: Option<u8>,
    /// Override the verifier quorum required for each V2 auction
    #[arg(long, value_parser = clap::value_parser!(u8).range(1..=MAX_VERIFIERS_PER_AUCTION as i64))]
    v2_verifier_quorum: Option<u8>,
    #[command(flatten)]
    tx_options: V2TxOptions,
}

#[derive(Clone, Copy, Debug, Default)]
struct StandardTierWindowOverrides {
    settlement: Option<u64>,
    result: Option<u64>,
    verification: Option<u64>,
    claim: Option<u64>,
}

#[derive(Clone, Copy, Debug)]
struct StandardTierWindows {
    settlement: u64,
    result: u64,
    verification: u64,
    claim: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct TestValidatorAccountFile {
    pubkey: String,
    account: UiAccount,
}

fn standard_tier_window_overrides(args: &Args) -> StandardTierWindowOverrides {
    StandardTierWindowOverrides {
        settlement: args.standard_settlement_window_slots,
        result: args.standard_result_window_slots,
        verification: args.standard_verification_window_slots,
        claim: args.standard_claim_window_slots,
    }
}

fn apply_standard_tier_window_overrides(
    policy: &mut ConfigPolicyV2,
    overrides: StandardTierWindowOverrides,
) {
    let tier_config = &mut policy.tier_configs[STANDARD_TIER_CONFIG_INDEX];
    if let Some(settlement) = overrides.settlement {
        tier_config.settlement_window_slots = settlement;
    }
    if let Some(result) = overrides.result {
        tier_config.result_window_slots = result;
    }
    if let Some(verification) = overrides.verification {
        tier_config.verification_window_slots = verification;
    }
    if let Some(claim) = overrides.claim {
        tier_config.claim_window_slots = claim;
    }
}

fn standard_tier_windows(policy: &ConfigPolicyV2) -> StandardTierWindows {
    let tier_config = &policy.tier_configs[STANDARD_TIER_CONFIG_INDEX];
    StandardTierWindows {
        settlement: tier_config.settlement_window_slots,
        result: tier_config.result_window_slots,
        verification: tier_config.verification_window_slots,
        claim: tier_config.claim_window_slots,
    }
}

fn desired_policy_flags(enable_page_backed_finalize_payout: bool) -> ConfigPolicyV2Flags {
    let flags =
        ConfigPolicyV2Flags::from_flag(ConfigPolicyV2Flag::AllowServicePageBackedFinalizeBypass);
    if enable_page_backed_finalize_payout {
        flags.union(ConfigPolicyV2Flags::from_flag(
            ConfigPolicyV2Flag::AllowServicePageBackedFinalizePayout,
        ))
    } else {
        flags
    }
}

fn validate_args(args: &Args) -> Result<()> {
    if args.test_validator_account_file.is_none() && args.payer_keypair.is_none() {
        bail!("pass --test-validator-account-file, --payer-keypair, or both");
    }
    if args.payer_keypair.is_none() && (args.cluster_rpc.is_some() || !args.tx_options.is_empty()) {
        bail!(
            "transaction submission flags (--cluster-rpc, --lookup-table, --compute-unit-limit, --compute-unit-price) require --payer-keypair"
        );
    }
    Ok(())
}

fn validate_policy(policy: &ConfigPolicyV2) -> Result<()> {
    let verifiers = usize::from(policy.v2_verifiers_per_auction);
    if verifiers == 0 || verifiers > MAX_VERIFIERS_PER_AUCTION {
        bail!("v2_verifiers_per_auction ({verifiers}) must be in 1..={MAX_VERIFIERS_PER_AUCTION}");
    }
    if policy.v2_verifier_quorum == 0 || policy.v2_verifier_quorum > policy.v2_verifiers_per_auction
    {
        bail!(
            "v2_verifier_quorum ({}) must be in 1..={}",
            policy.v2_verifier_quorum,
            policy.v2_verifiers_per_auction
        );
    }
    policy
        .validate(AccountLayoutVersion::V4, MAX_SLOT_HISTORY_ENTRIES)
        .map_err(|err| anyhow!("invalid config policy: {}: {}", err.name(), err.message()))
}

fn desired_policy(
    initial_admin_authority: Pubkey,
    service_authority: Pubkey,
    enable_page_backed_finalize_payout: bool,
    standard_tier_window_overrides: StandardTierWindowOverrides,
    args: &Args,
) -> Result<ConfigPolicyV2> {
    if initial_admin_authority == Pubkey::default() || service_authority == Pubkey::default() {
        bail!("--initial-admin-authority and --service-authority must both be nonzero public keys");
    }
    let mut policy = ConfigPolicyV2::default();
    policy.admin_authorities[0] = initial_admin_authority.to_bytes().into();
    policy.service_authorities[0] = service_authority.to_bytes().into();
    policy.policy_flags = desired_policy_flags(enable_page_backed_finalize_payout);
    if let Some(minimum_bundle_auction_pairs) = args.minimum_bundle_auction_pairs {
        policy.minimum_bundle_auction_pairs = minimum_bundle_auction_pairs;
    }
    if let Some(max_auction_credits_per_update) = args.max_auction_credits_per_update {
        policy.max_auction_credits_per_update = max_auction_credits_per_update;
    }
    if let Some(v2_verifiers_per_auction) = args.v2_verifiers_per_auction {
        policy.v2_verifiers_per_auction = v2_verifiers_per_auction;
    }
    if let Some(v2_verifier_quorum) = args.v2_verifier_quorum {
        policy.v2_verifier_quorum = v2_verifier_quorum;
    }
    apply_standard_tier_window_overrides(&mut policy, standard_tier_window_overrides);
    validate_policy(&policy)?;
    Ok(policy)
}

fn print_policy_summary(
    policy_pda: Pubkey,
    initial_admin_authority: Pubkey,
    service_authority: Pubkey,
    policy: &ConfigPolicyV2,
) {
    let windows = standard_tier_windows(policy);
    println!("Config policy PDA: {policy_pda}");
    println!("Initial admin authority: {initial_admin_authority}");
    println!("Service authority: {service_authority}");
    println!("Policy flags: {}", policy.policy_flags.bits());
    println!(
        "Runtime settings: minimum_bundle_auction_pairs={} max_auction_credits_per_update={} v2_verifiers_per_auction={} v2_verifier_quorum={}",
        policy.minimum_bundle_auction_pairs,
        policy.max_auction_credits_per_update,
        policy.v2_verifiers_per_auction,
        policy.v2_verifier_quorum,
    );
    println!(
        "Standard tier windows: settlement={} result={} verification={} claim={}",
        windows.settlement, windows.result, windows.verification, windows.claim
    );
}

fn write_test_validator_account_file(
    path: &Path,
    policy_pda: Pubkey,
    policy: ConfigPolicyV2,
) -> Result<()> {
    let encoded_policy = BASE64_STANDARD.encode(bytemuck::bytes_of(&policy));
    let account_file = TestValidatorAccountFile {
        pubkey: policy_pda.to_string(),
        account: UiAccount {
            lamports: Rent::default().minimum_balance(ConfigPolicyV2::LEN),
            data: UiAccountData::Binary(encoded_policy, UiAccountEncoding::Base64),
            owner: ambient_auction_client::ID.to_string(),
            executable: false,
            rent_epoch: u64::MAX,
            space: Some(ConfigPolicyV2::LEN as u64),
        },
    };

    let encoded = serde_json::to_vec_pretty(&account_file)?;
    std::fs::write(path, encoded)
        .with_context(|| format!("failed to write account file {}", path.display()))
}

async fn initialize_config_policy(
    client: RpcClient,
    payer: &Keypair,
    initial_admin_authority: Pubkey,
    service_authority: Pubkey,
    policy: ConfigPolicyV2,
    tx_options: &V2TxOptions,
) -> Result<()> {
    let config_policy_lamports = client
        .get_minimum_balance_for_rent_exemption(ConfigPolicyV2::LEN)
        .await
        .context("failed to fetch rent-exempt balance for ConfigPolicyV2")?;
    let ix = ambient_auction_client::sdk::init_config_policy_v2(
        ambient_auction_client::ID,
        payer.pubkey(),
        config_policy_lamports,
        initial_admin_authority,
        service_authority,
        policy,
    );
    let sig = v2_tx::send_and_confirm_v2_instructions(
        client,
        payer,
        std::slice::from_ref(&ix),
        tx_options,
    )
    .await?;

    eprintln!("Signature: {sig}");
    Ok(())
}

fn main() -> Result<()> {
    let args = Args::parse();
    validate_args(&args)?;
    let standard_tier_window_overrides = standard_tier_window_overrides(&args);
    let policy = desired_policy(
        args.initial_admin_authority,
        args.service_authority,
        args.enable_page_backed_finalize_payout,
        standard_tier_window_overrides,
        &args,
    )?;
    let policy_pda = ambient_auction_client::sdk::find_config_policy_v2(ambient_auction_client::ID);

    print_policy_summary(
        policy_pda,
        args.initial_admin_authority,
        args.service_authority,
        &policy,
    );
    if let Some(test_validator_account_file) = args.test_validator_account_file.as_deref() {
        write_test_validator_account_file(test_validator_account_file, policy_pda, policy)?;
        println!(
            "Test validator account file: {}",
            test_validator_account_file.display()
        );
    }
    if let Some(payer_keypair) = args.payer_keypair.as_deref() {
        let payer = read_keypair_file(payer_keypair)
            .map_err(|err| anyhow!("failed to read payer keypair: {err}"))?;
        let rpc = v2_tx::new_rpc_client(args.cluster_rpc.as_deref().unwrap_or(CLIENT_URL));
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(initialize_config_policy(
                rpc,
                &payer,
                args.initial_admin_authority,
                args.service_authority,
                policy,
                &args.tx_options,
            ))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn init_config_policy_v2_desired_policy_sets_primary_service_authority_and_bypass_flag() {
        let initial_admin_authority = Pubkey::new_unique();
        let service_authority = Pubkey::new_unique();
        let args = Args::parse_from([
            "init-config-policy-v2",
            "--initial-admin-authority",
            &initial_admin_authority.to_string(),
            "--service-authority",
            &service_authority.to_string(),
            "--test-validator-account-file",
            "policy.json",
        ]);
        let policy = desired_policy(
            initial_admin_authority,
            service_authority,
            false,
            StandardTierWindowOverrides::default(),
            &args,
        )
        .expect("default policy should be valid");

        assert_eq!(
            policy.admin_authorities[0].inner(),
            initial_admin_authority.to_bytes()
        );
        assert_eq!(
            policy.service_authorities[0].inner(),
            service_authority.to_bytes()
        );
        assert!(policy
            .policy_flags
            .contains(ConfigPolicyV2Flag::AllowServicePageBackedFinalizeBypass));
        assert!(!policy
            .policy_flags
            .contains(ConfigPolicyV2Flag::AllowServicePageBackedFinalizePayout));
    }

    #[test]
    fn init_config_policy_v2_desired_policy_adds_payout_flag_when_requested() {
        let initial_admin_authority = Pubkey::new_unique();
        let service_authority = Pubkey::new_unique();
        let args = Args::parse_from([
            "init-config-policy-v2",
            "--initial-admin-authority",
            &initial_admin_authority.to_string(),
            "--service-authority",
            &service_authority.to_string(),
            "--test-validator-account-file",
            "policy.json",
        ]);
        let policy = desired_policy(
            initial_admin_authority,
            service_authority,
            true,
            StandardTierWindowOverrides::default(),
            &args,
        )
        .expect("payout policy should be valid");

        assert_eq!(policy.policy_flags.bits(), 48);
        assert!(policy.policy_flags.contains_all(
            ConfigPolicyV2Flags::from_flag(
                ConfigPolicyV2Flag::AllowServicePageBackedFinalizeBypass
            )
            .union(ConfigPolicyV2Flags::from_flag(
                ConfigPolicyV2Flag::AllowServicePageBackedFinalizePayout
            ))
        ));
    }

    #[test]
    fn init_config_policy_v2_desired_policy_applies_standard_tier_window_overrides() {
        let initial_admin_authority = Pubkey::new_unique();
        let service_authority = Pubkey::new_unique();
        let args = Args::parse_from([
            "init-config-policy-v2",
            "--initial-admin-authority",
            &initial_admin_authority.to_string(),
            "--service-authority",
            &service_authority.to_string(),
            "--test-validator-account-file",
            "policy.json",
        ]);
        let policy = desired_policy(
            initial_admin_authority,
            service_authority,
            false,
            StandardTierWindowOverrides {
                settlement: Some(40),
                result: Some(120),
                verification: Some(120),
                claim: Some(5),
            },
            &args,
        )
        .expect("window overrides should be valid");
        let windows = standard_tier_windows(&policy);

        assert_eq!(windows.settlement, 40);
        assert_eq!(windows.result, 120);
        assert_eq!(windows.verification, 120);
        assert_eq!(windows.claim, 5);
    }

    #[test]
    fn init_config_policy_v2_desired_policy_applies_runtime_overrides() {
        let initial_admin_authority = Pubkey::new_unique();
        let service_authority = Pubkey::new_unique();
        let args = Args::parse_from([
            "init-config-policy-v2",
            "--initial-admin-authority",
            &initial_admin_authority.to_string(),
            "--service-authority",
            &service_authority.to_string(),
            "--test-validator-account-file",
            "policy.json",
            "--minimum-bundle-auction-pairs",
            "3",
            "--max-auction-credits-per-update",
            "42",
            "--v2-verifiers-per-auction",
            "2",
            "--v2-verifier-quorum",
            "1",
        ]);
        let policy = desired_policy(
            initial_admin_authority,
            service_authority,
            false,
            StandardTierWindowOverrides::default(),
            &args,
        )
        .expect("default policy should be valid");

        assert_eq!(policy.minimum_bundle_auction_pairs, 3);
        assert_eq!(policy.max_auction_credits_per_update, 42);
        assert_eq!(policy.v2_verifiers_per_auction, 2);
        assert_eq!(policy.v2_verifier_quorum, 1);
    }

    #[test]
    fn init_config_policy_v2_accepts_shared_v2_tx_flags() {
        let initial_admin_authority = Pubkey::new_unique().to_string();
        let service_authority = Pubkey::new_unique().to_string();
        let lookup_table = Pubkey::new_unique().to_string();

        let parsed = Args::try_parse_from([
            "init-config-policy-v2",
            "--initial-admin-authority",
            &initial_admin_authority,
            "--service-authority",
            &service_authority,
            "--payer-keypair",
            "payer.json",
            "--cluster-rpc",
            "http://localhost:8899",
            "--lookup-table",
            &lookup_table,
            "--compute-unit-limit",
            "200000",
            "--compute-unit-price",
            "1000",
        ])
        .expect("expected shared v2 tx flags to parse");
        validate_args(&parsed).expect("tx flags with --payer-keypair should validate");
    }

    #[test]
    fn init_config_policy_v2_rejects_verifiers_above_max_in_cli() {
        let initial_admin_authority = Pubkey::new_unique().to_string();
        let service_authority = Pubkey::new_unique().to_string();

        assert!(
            Args::try_parse_from([
                "init-config-policy-v2",
                "--initial-admin-authority",
                &initial_admin_authority,
                "--service-authority",
                &service_authority,
                "--test-validator-account-file",
                "policy.json",
                "--v2-verifiers-per-auction",
                "4",
            ])
            .is_err(),
            "v2_verifiers_per_auction above MAX_VERIFIERS_PER_AUCTION must be rejected"
        );
    }

    #[test]
    fn init_config_policy_v2_rejects_zero_authorities() {
        let zero = Pubkey::default();
        let valid = Pubkey::new_unique();
        for (admin, service) in [(zero, valid), (valid, zero), (zero, zero)] {
            let args = Args::parse_from([
                "init-config-policy-v2",
                "--initial-admin-authority",
                &admin.to_string(),
                "--service-authority",
                &service.to_string(),
                "--test-validator-account-file",
                "policy.json",
            ]);
            assert!(
                desired_policy(
                    admin,
                    service,
                    false,
                    StandardTierWindowOverrides::default(),
                    &args,
                )
                .is_err(),
                "zero authority accepted for admin {admin} and service {service}"
            );
        }
    }

    #[test]
    fn init_config_policy_v2_rejects_invalid_verifier_quorum_and_cross_field_policy() {
        let admin = Pubkey::new_unique();
        let service = Pubkey::new_unique();

        // Overriding verifiers to 1 while leaving quorum at the default of 2 must fail.
        let implicit_quorum_too_high = Args::parse_from([
            "init-config-policy-v2",
            "--initial-admin-authority",
            &admin.to_string(),
            "--service-authority",
            &service.to_string(),
            "--test-validator-account-file",
            "policy.json",
            "--v2-verifiers-per-auction",
            "1",
        ]);
        assert!(
            desired_policy(
                admin,
                service,
                false,
                StandardTierWindowOverrides::default(),
                &implicit_quorum_too_high,
            )
            .is_err(),
            "quorum (2) > verifiers (1) must be rejected"
        );

        // Explicit quorum exceeding protocol cap of 2 (even when verifiers == 3) must fail.
        let quorum_three = Args::parse_from([
            "init-config-policy-v2",
            "--initial-admin-authority",
            &admin.to_string(),
            "--service-authority",
            &service.to_string(),
            "--test-validator-account-file",
            "policy.json",
            "--v2-verifiers-per-auction",
            "3",
            "--v2-verifier-quorum",
            "3",
        ]);
        assert!(
            desired_policy(
                admin,
                service,
                false,
                StandardTierWindowOverrides::default(),
                &quorum_three,
            )
            .is_err(),
            "quorum 3 must be rejected by ConfigPolicyV2::validate"
        );

        // Admin and service authorities must be distinct.
        let valid_args = Args::parse_from([
            "init-config-policy-v2",
            "--initial-admin-authority",
            &admin.to_string(),
            "--service-authority",
            &admin.to_string(),
            "--test-validator-account-file",
            "policy.json",
        ]);
        assert!(
            desired_policy(
                admin,
                admin,
                false,
                StandardTierWindowOverrides::default(),
                &valid_args,
            )
            .is_err(),
            "identical admin and service authority must be rejected"
        );

        // Settlement + result window exceeding SlotHashes::MAX_ENTRIES (512) must fail.
        let valid_args = Args::parse_from([
            "init-config-policy-v2",
            "--initial-admin-authority",
            &admin.to_string(),
            "--service-authority",
            &service.to_string(),
            "--test-validator-account-file",
            "policy.json",
        ]);
        assert!(
            desired_policy(
                admin,
                service,
                false,
                StandardTierWindowOverrides {
                    settlement: Some(300),
                    result: Some(300),
                    verification: None,
                    claim: None,
                },
                &valid_args,
            )
            .is_err(),
            "settlement + result window above 512 slots must be rejected"
        );
    }

    #[test]
    fn init_config_policy_v2_rejects_tx_flags_without_payer_keypair() {
        let admin = Pubkey::new_unique().to_string();
        let service = Pubkey::new_unique().to_string();
        let lookup_table = Pubkey::new_unique().to_string();

        let cases: [(&str, Vec<&str>); 5] = [
            (
                "missing output and payer",
                vec![
                    "init-config-policy-v2",
                    "--initial-admin-authority",
                    &admin,
                    "--service-authority",
                    &service,
                ],
            ),
            (
                "--cluster-rpc without --payer-keypair",
                vec![
                    "init-config-policy-v2",
                    "--initial-admin-authority",
                    &admin,
                    "--service-authority",
                    &service,
                    "--test-validator-account-file",
                    "policy.json",
                    "--cluster-rpc",
                    "http://localhost:8899",
                ],
            ),
            (
                "--lookup-table without --payer-keypair",
                vec![
                    "init-config-policy-v2",
                    "--initial-admin-authority",
                    &admin,
                    "--service-authority",
                    &service,
                    "--test-validator-account-file",
                    "policy.json",
                    "--lookup-table",
                    &lookup_table,
                ],
            ),
            (
                "--compute-unit-limit without --payer-keypair",
                vec![
                    "init-config-policy-v2",
                    "--initial-admin-authority",
                    &admin,
                    "--service-authority",
                    &service,
                    "--test-validator-account-file",
                    "policy.json",
                    "--compute-unit-limit",
                    "200000",
                ],
            ),
            (
                "--compute-unit-price without --payer-keypair",
                vec![
                    "init-config-policy-v2",
                    "--initial-admin-authority",
                    &admin,
                    "--service-authority",
                    &service,
                    "--test-validator-account-file",
                    "policy.json",
                    "--compute-unit-price",
                    "1000",
                ],
            ),
        ];

        for (label, argv) in cases {
            let parsed = Args::parse_from(argv);
            assert!(
                validate_args(&parsed).is_err(),
                "expected validate_args to reject case: {label}"
            );
        }
    }
}
