//! Snowball 2.2.0's Rust runtime and the stemmers it generates from the algorithms Postgres 17
//! ships (src/backend/snowball, snowball commit 48a67a28).

mod among;
mod snowball_env;

pub mod arabic;
pub mod armenian;
pub mod basque;
pub mod catalan;
pub mod danish;
pub mod dutch;
pub mod english;
pub mod finnish;
pub mod french;
pub mod german;
pub mod greek;
pub mod hindi;
pub mod hungarian;
pub mod indonesian;
pub mod irish;
pub mod italian;
pub mod lithuanian;
pub mod nepali;
pub mod norwegian;
pub mod portuguese;
pub mod romanian;
pub mod russian;
pub mod serbian;
pub mod spanish;
pub mod swedish;
pub mod tamil;
pub mod turkish;
pub mod yiddish;

pub use among::Among;
pub use snowball_env::SnowballEnv;
