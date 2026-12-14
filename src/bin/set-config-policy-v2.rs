use ambient_auction_api::{
    AccountLayoutVersion, ConfigPolicyV2, ConfigPolicyV2Flag, ConfigPolicyV2Flags,
    Pubkey as ApiPubkey, RequestTier, RequestTierConfigV2, CONFIG_POLICY_V2_ADMIN_CAPACITY,
    CONFIG_POLICY_V2_SERVICE_CAPACITY, MAX_VERIFIERS_PER_AUCTION,
};
use ambient_auction_listener::{
    v2_tx::{self, V2TxOptions},
    CLIENT_URL,
};
use anyhow::{anyhow, bail, Result};
use clap::{Args as ClapArgs, Parser, Subcommand, ValueEnum};
use solana_client::nonblocking::rpc_client::RpcClient;
use solana_sdk::{
    instruction::Instruction, pubkey::Pubkey, signature::read_keypair_file, signer::Signer,
    slot_hashes::MAX_ENTRIES as SLOT_HASHES_MAX_ENTRIES,
};
use std::path::PathBuf;

const MAX_SLOT_HISTORY_ENTRIES: u64 = SLOT_HASHES_MAX_ENTRIES as u64;

/// Patch an existing on-chain ConfigPolicyV2 account.
#[derive(Parser, Debug)]
struct Cli {
    /// Solana RPC cluster URL
    #[arg(short = 'r', long, default_value = CLIENT_URL)]
    cluster_rpc: String,
    /// Admin keypair used as both config authority and fee payer
    #[arg(long)]
    authority_keypair: PathBuf,
    #[command(flatten)]
    tx_options: V2TxOptions,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Patch config policy flags
    Flags(FlagsArgs),
    /// Replace one admin authority slot
    AdminAuthority(AdminAuthorityArgs),
    /// Replace one service authority slot
    ServiceAuthority(ServiceAuthorityArgs),
    /// Patch V2 verifier settings
    VerifierSettings(VerifierSettingsArgs),
    /// Patch max auction credits per update
    MaxAuctionCreditsPerUpdate(MaxAuctionCreditsArgs),
    /// Patch V2 verification dispute settings
    DisputeSettings(DisputeSettingsArgs),
    /// Patch one request tier config, preserving unspecified fields
    TierConfig(TierConfigArgs),
}

#[derive(ClapArgs, Debug)]
struct FlagsArgs {
    /// Replace the whole flag bitset
    #[arg(long, conflicts_with_all = ["enable", "disable"])]
    set_bits: Option<u64>,
    /// Enable a named flag
    #[arg(long, value_enum)]
    enable: Vec<PolicyFlagArg>,
    /// Disable a named flag
    #[arg(long, value_enum)]
    disable: Vec<PolicyFlagArg>,
}

#[derive(ClapArgs, Debug)]
struct AdminAuthorityArgs {
    /// Admin authority slot index
    #[arg(long, value_parser = clap::value_parser!(u8).range(0..CONFIG_POLICY_V2_ADMIN_CAPACITY as i64))]
    index: u8,
    /// Replacement admin authority pubkey
    #[arg(long)]
    pubkey: Pubkey,
}

#[derive(ClapArgs, Debug)]
struct ServiceAuthorityArgs {
    /// Service authority slot index
    #[arg(long, value_parser = clap::value_parser!(u8).range(0..CONFIG_POLICY_V2_SERVICE_CAPACITY as i64))]
    index: u8,
    /// Replacement service authority pubkey
    #[arg(long)]
    pubkey: Pubkey,
}

#[derive(ClapArgs, Debug)]
struct VerifierSettingsArgs {
    /// Number of verifiers drawn for each V2 auction
    #[arg(long, value_parser = clap::value_parser!(u8).range(1..=MAX_VERIFIERS_PER_AUCTION as i64))]
    v2_verifiers_per_auction: u8,
    /// Verifier quorum required for each V2 auction
    #[arg(long, value_parser = clap::value_parser!(u8).range(1..=MAX_VERIFIERS_PER_AUCTION as i64))]
    v2_verifier_quorum: u8,
}

#[derive(ClapArgs, Debug)]
struct MaxAuctionCreditsArgs {
    /// Maximum auction credits that one update can apply
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    value: u64,
}

#[derive(ClapArgs, Debug)]
struct DisputeSettingsArgs {
    /// Slots after verification deadline when a missed verification can be disputed
    #[arg(long)]
    missed_verification_dispute_window_slots: u64,
    /// Slots replacement verifiers have to resolve an opened dispute
    #[arg(long)]
    dispute_verification_window_slots: u64,
    /// Slots after provisional finalize when a paid verdict dispute can be opened
    #[arg(long)]
    paid_verification_dispute_window_slots: u64,
    /// Lamports paid to open a paid verdict dispute
    #[arg(long)]
    paid_verification_dispute_bond_lamports: u64,
}

#[derive(ClapArgs, Debug)]
struct TierConfigArgs {
    /// Request tier to patch
    #[arg(long, value_enum)]
    tier: TierArg,
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    bid_reveal_duration: Option<u64>,
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    active_auction_duration: Option<u64>,
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    bundle_duration: Option<u64>,
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    requests_per_bundle: Option<u64>,
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    max_context_length_tokens: Option<u64>,
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    job_submission_duration_slots: Option<u64>,
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    bid_commitment_amount_multiplier: Option<u64>,
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    auction_credits_multiplier: Option<u64>,
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    settlement_window_slots: Option<u64>,
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    result_window_slots: Option<u64>,
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    verification_window_slots: Option<u64>,
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    claim_window_slots: Option<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
enum PolicyFlagArg {
    #[value(name = "open-escrow-args-bypass")]
    OpenEscrowArgsBypass,
    #[value(name = "commit-override")]
    CommitOverride,
    #[value(name = "result-post-override")]
    ResultPostOverride,
    #[value(name = "finalize-override")]
    FinalizeOverride,
    #[value(name = "page-backed-finalize-bypass")]
    PageBackedFinalizeBypass,
    #[value(name = "page-backed-finalize-payout")]
    PageBackedFinalizePayout,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
enum TierArg {
    Eco,
    Small,
    Standard,
    Pro,
    Large,
}

struct PatchPlan {
    kind: &'static str,
    before: String,
    after: String,
    instruction: Option<Instruction>,
}

fn flags_from_bits(bits: u64) -> Result<ConfigPolicyV2Flags> {
    ConfigPolicyV2Flags::from_bits(bits).ok_or_else(|| {
        anyhow!(
            "unknown config policy flag bits in {bits:#x} (valid mask: {:#x})",
            ConfigPolicyV2Flags::all().bits()
        )
    })
}

fn validate_patched_policy(policy: &ConfigPolicyV2) -> Result<()> {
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
    let required_layout = policy
        .configured_v2_account_layout_version()
        .unwrap_or(AccountLayoutVersion::V4);
    policy
        .validate(required_layout, MAX_SLOT_HISTORY_ENTRIES)
        .map_err(|err| anyhow!("invalid config policy: {}: {}", err.name(), err.message()))
}

fn api_pubkey_to_solana(pubkey: ApiPubkey) -> Pubkey {
    Pubkey::new_from_array(pubkey.inner())
}

fn flag_from_arg(flag: PolicyFlagArg) -> ConfigPolicyV2Flag {
    match flag {
        PolicyFlagArg::OpenEscrowArgsBypass => ConfigPolicyV2Flag::AllowServiceOpenEscrowArgsBypass,
        PolicyFlagArg::CommitOverride => ConfigPolicyV2Flag::AllowServiceCommitOverride,
        PolicyFlagArg::ResultPostOverride => ConfigPolicyV2Flag::AllowServiceResultPostOverride,
        PolicyFlagArg::FinalizeOverride => ConfigPolicyV2Flag::AllowServiceFinalizeOverride,
        PolicyFlagArg::PageBackedFinalizeBypass => {
            ConfigPolicyV2Flag::AllowServicePageBackedFinalizeBypass
        }
        PolicyFlagArg::PageBackedFinalizePayout => {
            ConfigPolicyV2Flag::AllowServicePageBackedFinalizePayout
        }
    }
}

fn request_tier_from_arg(tier: TierArg) -> RequestTier {
    match tier {
        TierArg::Eco => RequestTier::Eco,
        TierArg::Small => RequestTier::Small,
        TierArg::Standard => RequestTier::Standard,
        TierArg::Pro => RequestTier::Pro,
        TierArg::Large => RequestTier::Large,
    }
}

fn request_tier_config_index(tier: RequestTier) -> usize {
    match tier {
        RequestTier::Eco => 0,
        RequestTier::Small => 1,
        RequestTier::Standard => 2,
        RequestTier::Pro => 3,
        RequestTier::Large => 4,
    }
}

fn is_admin(policy: &ConfigPolicyV2, authority: Pubkey) -> bool {
    policy
        .admin_authorities
        .iter()
        .any(|admin| admin.inner() == authority.to_bytes())
}

fn ensure_admin(policy: &ConfigPolicyV2, authority: Pubkey) -> Result<()> {
    if is_admin(policy, authority) {
        Ok(())
    } else {
        bail!("{authority} is not in config policy admin_authorities")
    }
}

fn desired_flags(args: &FlagsArgs, current: ConfigPolicyV2Flags) -> Result<ConfigPolicyV2Flags> {
    if let Some(bits) = args.set_bits {
        return flags_from_bits(bits);
    }
    if args.enable.is_empty() && args.disable.is_empty() {
        bail!("pass --set-bits or at least one --enable/--disable flag");
    }
    if args
        .enable
        .iter()
        .any(|enabled| args.disable.contains(enabled))
    {
        bail!("the same flag cannot be both enabled and disabled");
    }

    let mut flags = current;
    for flag in &args.enable {
        flags.insert(ConfigPolicyV2Flags::from_flag(flag_from_arg(*flag)));
    }
    for flag in &args.disable {
        flags.remove(ConfigPolicyV2Flags::from_flag(flag_from_arg(*flag)));
    }
    Ok(flags)
}

fn apply_tier_overrides(
    mut config: RequestTierConfigV2,
    args: &TierConfigArgs,
) -> RequestTierConfigV2 {
    if let Some(value) = args.bid_reveal_duration {
        config.bid_reveal_duration = value;
    }
    if let Some(value) = args.active_auction_duration {
        config.active_auction_duration = value;
    }
    if let Some(value) = args.bundle_duration {
        config.bundle_duration = value;
    }
    if let Some(value) = args.requests_per_bundle {
        config.requests_per_bundle = value;
    }
    if let Some(value) = args.max_context_length_tokens {
        config.max_context_length_tokens = value;
    }
    if let Some(value) = args.job_submission_duration_slots {
        config.job_submission_duration_slots = value;
    }
    if let Some(value) = args.bid_commitment_amount_multiplier {
        config.bid_commitment_amount_multiplier = value;
    }
    if let Some(value) = args.auction_credits_multiplier {
        config.auction_credits_multiplier = value;
    }
    if let Some(value) = args.settlement_window_slots {
        config.settlement_window_slots = value;
    }
    if let Some(value) = args.result_window_slots {
        config.result_window_slots = value;
    }
    if let Some(value) = args.verification_window_slots {
        config.verification_window_slots = value;
    }
    if let Some(value) = args.claim_window_slots {
        config.claim_window_slots = value;
    }
    config
}

fn tier_config_summary(config: &RequestTierConfigV2) -> String {
    format!(
        "bid_reveal_duration={} active_auction_duration={} bundle_duration={} requests_per_bundle={} max_context_length_tokens={} job_submission_duration_slots={} bid_commitment_amount_multiplier={} auction_credits_multiplier={} settlement_window_slots={} result_window_slots={} verification_window_slots={} claim_window_slots={}",
        config.bid_reveal_duration,
        config.active_auction_duration,
        config.bundle_duration,
        config.requests_per_bundle,
        config.max_context_length_tokens,
        config.job_submission_duration_slots,
        config.bid_commitment_amount_multiplier,
        config.auction_credits_multiplier,
        config.settlement_window_slots,
        config.result_window_slots,
        config.verification_window_slots,
        config.claim_window_slots,
    )
}

fn build_patch_plan(
    command: &Command,
    policy: &ConfigPolicyV2,
    authority: Pubkey,
) -> Result<PatchPlan> {
    let program_id = ambient_auction_client::ID;
    let mut updated = *policy;
    match command {
        Command::Flags(args) => {
            let before = policy.policy_flags;
            let after = desired_flags(args, before)?;
            updated.policy_flags = after;
            validate_patched_policy(&updated)?;
            Ok(PatchPlan {
                kind: "flags",
                before: format!("policy_flags={}", before.bits()),
                after: format!("policy_flags={}", after.bits()),
                instruction: (before != after).then(|| {
                    ambient_auction_client::sdk::set_config_policy_v2_flags(
                        program_id, authority, after,
                    )
                }),
            })
        }
        Command::AdminAuthority(args) => {
            let slot = usize::from(args.index);
            let before = api_pubkey_to_solana(policy.admin_authorities[slot]);
            updated.admin_authorities[slot] = args.pubkey.to_bytes().into();
            validate_patched_policy(&updated)?;
            Ok(PatchPlan {
                kind: "admin-authority",
                before: format!("admin_authorities[{}]={before}", args.index),
                after: format!("admin_authorities[{}]={}", args.index, args.pubkey),
                instruction: (before != args.pubkey).then(|| {
                    ambient_auction_client::sdk::set_config_policy_v2_admin_authority(
                        program_id,
                        authority,
                        args.index,
                        args.pubkey,
                    )
                }),
            })
        }
        Command::ServiceAuthority(args) => {
            let slot = usize::from(args.index);
            let before = api_pubkey_to_solana(policy.service_authorities[slot]);
            updated.service_authorities[slot] = args.pubkey.to_bytes().into();
            validate_patched_policy(&updated)?;
            Ok(PatchPlan {
                kind: "service-authority",
                before: format!("service_authorities[{}]={before}", args.index),
                after: format!("service_authorities[{}]={}", args.index, args.pubkey),
                instruction: (before != args.pubkey).then(|| {
                    ambient_auction_client::sdk::set_config_policy_v2_service_authority(
                        program_id,
                        authority,
                        args.index,
                        args.pubkey,
                    )
                }),
            })
        }
        Command::VerifierSettings(args) => {
            updated.v2_verifiers_per_auction = args.v2_verifiers_per_auction;
            updated.v2_verifier_quorum = args.v2_verifier_quorum;
            validate_patched_policy(&updated)?;
            let changed = policy.v2_verifiers_per_auction != args.v2_verifiers_per_auction
                || policy.v2_verifier_quorum != args.v2_verifier_quorum;
            Ok(PatchPlan {
                kind: "verifier-settings",
                before: format!(
                    "v2_verifiers_per_auction={} v2_verifier_quorum={}",
                    policy.v2_verifiers_per_auction, policy.v2_verifier_quorum
                ),
                after: format!(
                    "v2_verifiers_per_auction={} v2_verifier_quorum={}",
                    args.v2_verifiers_per_auction, args.v2_verifier_quorum
                ),
                instruction: changed.then(|| {
                    ambient_auction_client::sdk::set_config_policy_v2_verifier_settings(
                        program_id,
                        authority,
                        args.v2_verifiers_per_auction,
                        args.v2_verifier_quorum,
                    )
                }),
            })
        }
        Command::MaxAuctionCreditsPerUpdate(args) => {
            let before = policy.max_auction_credits_per_update;
            updated.max_auction_credits_per_update = args.value;
            validate_patched_policy(&updated)?;
            Ok(PatchPlan {
                kind: "max-auction-credits-per-update",
                before: format!("max_auction_credits_per_update={before}"),
                after: format!("max_auction_credits_per_update={}", args.value),
                instruction: (before != args.value).then(|| {
                    ambient_auction_client::sdk::set_config_policy_v2_max_auction_credits_per_update(
                        program_id,
                        authority,
                        args.value,
                    )
                }),
            })
        }
        Command::DisputeSettings(args) => {
            updated.missed_verification_dispute_window_slots =
                args.missed_verification_dispute_window_slots;
            updated.dispute_verification_window_slots = args.dispute_verification_window_slots;
            updated.paid_verification_dispute_window_slots =
                args.paid_verification_dispute_window_slots;
            updated.paid_verification_dispute_bond_lamports =
                args.paid_verification_dispute_bond_lamports;
            validate_patched_policy(&updated)?;
            let changed = policy.missed_verification_dispute_window_slots
                != args.missed_verification_dispute_window_slots
                || policy.dispute_verification_window_slots
                    != args.dispute_verification_window_slots
                || policy.paid_verification_dispute_window_slots
                    != args.paid_verification_dispute_window_slots
                || policy.paid_verification_dispute_bond_lamports
                    != args.paid_verification_dispute_bond_lamports;
            Ok(PatchPlan {
                kind: "dispute-settings",
                before: format!(
                    "missed_verification_dispute_window_slots={} dispute_verification_window_slots={} paid_verification_dispute_window_slots={} paid_verification_dispute_bond_lamports={}",
                    policy.missed_verification_dispute_window_slots,
                    policy.dispute_verification_window_slots,
                    policy.paid_verification_dispute_window_slots,
                    policy.paid_verification_dispute_bond_lamports
                ),
                after: format!(
                    "missed_verification_dispute_window_slots={} dispute_verification_window_slots={} paid_verification_dispute_window_slots={} paid_verification_dispute_bond_lamports={}",
                    args.missed_verification_dispute_window_slots,
                    args.dispute_verification_window_slots,
                    args.paid_verification_dispute_window_slots,
                    args.paid_verification_dispute_bond_lamports
                ),
                instruction: changed.then(|| {
                    ambient_auction_client::sdk::set_config_policy_v2_dispute_settings(
                        program_id,
                        authority,
                        args.missed_verification_dispute_window_slots,
                        args.dispute_verification_window_slots,
                        args.paid_verification_dispute_window_slots,
                        args.paid_verification_dispute_bond_lamports,
                    )
                }),
            })
        }
        Command::TierConfig(args) => {
            let tier = request_tier_from_arg(args.tier);
            let tier_index = request_tier_config_index(tier);
            let before = policy.tier_configs[tier_index];
            let after = apply_tier_overrides(before, args);
            updated.tier_configs[tier_index] = after;
            validate_patched_policy(&updated)?;
            Ok(PatchPlan {
                kind: "tier-config",
                before: tier_config_summary(&before),
                after: tier_config_summary(&after),
                instruction: (before != after).then(|| {
                    ambient_auction_client::sdk::set_config_policy_v2_tier_config(
                        program_id, authority, tier, after,
                    )
                }),
            })
        }
    }
}

async fn fetch_config_policy(client: &RpcClient, policy_pda: Pubkey) -> Result<ConfigPolicyV2> {
    let account = client
        .get_account(&policy_pda)
        .await
        .map_err(|err| anyhow!("failed to fetch config policy {policy_pda}: {err}"))?;
    if account.owner != ambient_auction_client::ID {
        bail!(
            "config policy owner mismatch: expected {}, got {}",
            ambient_auction_client::ID,
            account.owner
        );
    }
    if account.data.len() != ConfigPolicyV2::LEN {
        bail!(
            "config policy size mismatch: expected {}, got {}",
            ConfigPolicyV2::LEN,
            account.data.len()
        );
    }
    bytemuck::try_pod_read_unaligned::<ConfigPolicyV2>(&account.data)
        .map_err(|err| anyhow!("failed to decode ConfigPolicyV2: {err}"))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let authority = read_keypair_file(&cli.authority_keypair)
        .map_err(|err| anyhow!("failed to read authority keypair: {err}"))?;
    let authority_pubkey = authority.pubkey();
    let policy_pda = ambient_auction_client::sdk::find_config_policy_v2(ambient_auction_client::ID);
    let client = v2_tx::new_rpc_client(&cli.cluster_rpc);
    let policy = fetch_config_policy(&client, policy_pda).await?;

    ensure_admin(&policy, authority_pubkey)?;
    let patch = build_patch_plan(&cli.command, &policy, authority_pubkey)?;

    println!("Config policy PDA: {policy_pda}");
    println!("Authority: {authority_pubkey}");
    println!("Patch: {}", patch.kind);
    println!("Before: {}", patch.before);
    println!("After: {}", patch.after);

    if let Some(ix) = patch.instruction {
        let sig = v2_tx::send_and_confirm_v2_instructions(
            client,
            &authority,
            std::slice::from_ref(&ix),
            &cli.tx_options,
        )
        .await?;
        eprintln!("Signature: {sig}");
    } else {
        println!("No-op: requested value already matches current policy");
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use ambient_auction_api::{ConfigPolicyV2PatchKind, SetConfigPolicyV2Args};

    fn args_for(command: Command) -> Cli {
        Cli {
            cluster_rpc: CLIENT_URL.to_string(),
            authority_keypair: "authority.json".into(),
            tx_options: V2TxOptions::default(),
            command,
        }
    }

    #[test]
    fn set_config_policy_v2_flags_enable_disable_preserves_unrelated_bits() {
        let current = ConfigPolicyV2Flag::AllowServiceCommitOverride.mask()
            | ConfigPolicyV2Flag::AllowServiceFinalizeOverride.mask();
        let args = FlagsArgs {
            set_bits: None,
            enable: vec![PolicyFlagArg::PageBackedFinalizePayout],
            disable: vec![PolicyFlagArg::FinalizeOverride],
        };
        let flags = desired_flags(&args, current).unwrap();

        assert!(flags.contains(ConfigPolicyV2Flag::AllowServiceCommitOverride));
        assert!(flags.contains(ConfigPolicyV2Flag::AllowServicePageBackedFinalizePayout));
        assert!(!flags.contains(ConfigPolicyV2Flag::AllowServiceFinalizeOverride));
    }

    #[test]
    fn set_config_policy_v2_flags_set_bits_replaces_flags() {
        let args = FlagsArgs {
            set_bits: Some(48),
            enable: Vec::new(),
            disable: Vec::new(),
        };

        assert_eq!(
            desired_flags(&args, ConfigPolicyV2Flags::empty())
                .unwrap()
                .bits(),
            48
        );
    }

    #[test]
    fn set_config_policy_v2_tier_overrides_preserve_unspecified_fields() {
        let current = RequestTierConfigV2::production_default_for_tier(RequestTier::Standard);
        let args = TierConfigArgs {
            tier: TierArg::Standard,
            bid_reveal_duration: None,
            active_auction_duration: None,
            bundle_duration: None,
            requests_per_bundle: None,
            max_context_length_tokens: None,
            job_submission_duration_slots: None,
            bid_commitment_amount_multiplier: None,
            auction_credits_multiplier: None,
            settlement_window_slots: Some(40),
            result_window_slots: None,
            verification_window_slots: None,
            claim_window_slots: Some(8),
        };
        let patched = apply_tier_overrides(current, &args);

        assert_eq!(patched.settlement_window_slots, 40);
        assert_eq!(patched.claim_window_slots, 8);
        assert_eq!(patched.result_window_slots, current.result_window_slots);
        assert_eq!(
            patched.max_context_length_tokens,
            current.max_context_length_tokens
        );
    }

    #[test]
    fn set_config_policy_v2_invalid_authority_indexes_are_rejected() {
        let replacement = Pubkey::new_unique().to_string();

        assert!(Cli::try_parse_from([
            "set-config-policy-v2",
            "--authority-keypair",
            "authority.json",
            "admin-authority",
            "--index",
            "8",
            "--pubkey",
            &replacement,
        ])
        .is_err());
        assert!(Cli::try_parse_from([
            "set-config-policy-v2",
            "--authority-keypair",
            "authority.json",
            "service-authority",
            "--index",
            "16",
            "--pubkey",
            &replacement,
        ])
        .is_err());
    }

    #[test]
    fn set_config_policy_v2_non_admin_signer_preflight_is_rejected() {
        let policy = ConfigPolicyV2::production_default();

        assert!(ensure_admin(&policy, Pubkey::new_unique()).is_err());
    }

    #[test]
    fn set_config_policy_v2_noop_patch_skips_instruction() {
        let mut policy = ConfigPolicyV2::production_default();
        policy.policy_flags = flags_from_bits(48).unwrap();
        let cli = args_for(Command::Flags(FlagsArgs {
            set_bits: Some(48),
            enable: Vec::new(),
            disable: Vec::new(),
        }));
        let plan = build_patch_plan(&cli.command, &policy, Pubkey::new_unique()).unwrap();

        assert!(plan.instruction.is_none());
    }

    #[test]
    fn set_config_policy_v2_dispute_settings_builds_patch() {
        let policy = ConfigPolicyV2::production_default();
        let cli = args_for(Command::DisputeSettings(DisputeSettingsArgs {
            missed_verification_dispute_window_slots: 5,
            dispute_verification_window_slots: 7,
            paid_verification_dispute_window_slots: 11,
            paid_verification_dispute_bond_lamports: 13,
        }));
        let plan = build_patch_plan(&cli.command, &policy, Pubkey::new_unique()).unwrap();

        assert_eq!(plan.kind, "dispute-settings");
        let instruction = plan.instruction.unwrap();
        let args = SetConfigPolicyV2Args::try_from(&instruction.data[1..]).unwrap();
        assert_eq!(args.patch_kind, ConfigPolicyV2PatchKind::DISPUTE_SETTINGS);
        assert_eq!(args.missed_verification_dispute_window_slots, 5);
        assert_eq!(args.dispute_verification_window_slots, 7);
        assert_eq!(args.paid_verification_dispute_window_slots, 11);
        assert_eq!(args.paid_verification_dispute_bond_lamports, 13);
    }

    #[test]
    fn set_config_policy_v2_accepts_shared_v2_tx_flags() {
        let lookup_table = Pubkey::new_unique().to_string();

        let parsed = Cli::try_parse_from([
            "set-config-policy-v2",
            "--authority-keypair",
            "authority.json",
            "--lookup-table",
            &lookup_table,
            "--compute-unit-limit",
            "200000",
            "--compute-unit-price",
            "1000",
            "flags",
            "--set-bits",
            "48",
        ]);
        assert!(
            parsed.is_ok(),
            "expected shared v2 tx flags to parse: {parsed:?}"
        );
    }

    #[test]
    fn set_config_policy_v2_rejects_unknown_flag_bits_in_set_bits() {
        let unknown_bit = ConfigPolicyV2Flags::all().bits() + 1;
        let args = FlagsArgs {
            set_bits: Some(unknown_bit),
            enable: Vec::new(),
            disable: Vec::new(),
        };
        assert!(
            desired_flags(&args, ConfigPolicyV2Flags::empty()).is_err(),
            "unknown flag bits ({unknown_bit:#x}) must be rejected"
        );

        let all_ones = FlagsArgs {
            set_bits: Some(u64::MAX),
            enable: Vec::new(),
            disable: Vec::new(),
        };
        assert!(
            desired_flags(&all_ones, ConfigPolicyV2Flags::empty()).is_err(),
            "u64::MAX must be rejected by ConfigPolicyV2Flags::from_bits"
        );
    }

    #[test]
    fn set_config_policy_v2_rejects_verifiers_above_max() {
        assert!(
            Cli::try_parse_from([
                "set-config-policy-v2",
                "--authority-keypair",
                "authority.json",
                "verifier-settings",
                "--v2-verifiers-per-auction",
                "4",
                "--v2-verifier-quorum",
                "2",
            ])
            .is_err(),
            "v2_verifiers_per_auction above MAX_VERIFIERS_PER_AUCTION must be rejected by CLI"
        );

        let policy = ConfigPolicyV2::production_default();
        let command = Command::VerifierSettings(VerifierSettingsArgs {
            v2_verifiers_per_auction: 4,
            v2_verifier_quorum: 2,
        });
        assert!(
            build_patch_plan(&command, &policy, Pubkey::new_unique()).is_err(),
            "v2_verifiers_per_auction above MAX_VERIFIERS_PER_AUCTION must be rejected"
        );
    }

    #[test]
    fn set_config_policy_v2_rejects_verifier_quorum_above_verifiers_or_protocol_cap() {
        let policy = ConfigPolicyV2::production_default();
        let quorum_above_count = Command::VerifierSettings(VerifierSettingsArgs {
            v2_verifiers_per_auction: 1,
            v2_verifier_quorum: 2,
        });
        assert!(
            build_patch_plan(&quorum_above_count, &policy, Pubkey::new_unique()).is_err(),
            "v2_verifier_quorum > v2_verifiers_per_auction must be rejected"
        );

        let quorum_above_two = Command::VerifierSettings(VerifierSettingsArgs {
            v2_verifiers_per_auction: 3,
            v2_verifier_quorum: 3,
        });
        assert!(
            build_patch_plan(&quorum_above_two, &policy, Pubkey::new_unique()).is_err(),
            "v2_verifier_quorum > 2 must be rejected by ConfigPolicyV2::validate"
        );
    }

    #[test]
    fn set_config_policy_v2_rejects_cross_field_policy_violations() {
        let mut policy = ConfigPolicyV2::production_default();
        let shared = Pubkey::new_unique();
        policy.service_authorities[0] = shared.to_bytes().into();

        // Admin and service authorities must remain disjoint.
        let overlap = Command::AdminAuthority(AdminAuthorityArgs {
            index: 0,
            pubkey: shared,
        });
        assert!(
            build_patch_plan(&overlap, &policy, Pubkey::new_unique()).is_err(),
            "overlapping admin and service authority must be rejected"
        );

        // Paid dispute window without bond must be rejected by ConfigPolicyV2::validate.
        let invalid_dispute = Command::DisputeSettings(DisputeSettingsArgs {
            missed_verification_dispute_window_slots: 0,
            dispute_verification_window_slots: 5,
            paid_verification_dispute_window_slots: 5,
            paid_verification_dispute_bond_lamports: 0,
        });
        assert!(
            build_patch_plan(&invalid_dispute, &policy, Pubkey::new_unique()).is_err(),
            "paid dispute window with zero bond must be rejected"
        );
    }
}
