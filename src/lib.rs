use postgres::{Client, NoTls};
use std::{
    env,
    time::{SystemTime, UNIX_EPOCH},
};

pub fn connect() -> Result<Client, postgres::Error> {
    let url = env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgresql://postgres:local_only@127.0.0.1:55432/row_lab".into());
    Client::connect(&url, NoTls)
}

pub fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}
