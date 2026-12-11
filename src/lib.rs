use solana_sdk::pubkey::Pubkey;

pub mod error;
pub mod run;
pub mod v2_tx;

#[cfg(test)]
pub mod tests;

pub const CLIENT_URL: &str = "http://localhost:8899";
pub const ID: Pubkey = Pubkey::new_from_array(ambient_auction_api::ID);
