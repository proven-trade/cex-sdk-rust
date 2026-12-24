//! Check the paper app key with a read-only quote. This example sends no orders.
use cex_sdk::{InstrumentId, MarketData, dbsec, ls};

async fn quote(client: impl MarketData) -> Result<(), cex_sdk::Error> {
    let id = InstrumentId::new(client.id(), "005930");
    let price = client.ticker(&id).await?;
    println!("{id} {}", price.last);
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let broker = std::env::args().nth(1).ok_or("expected ls or dbsec")?;
    let prefix = match broker.as_str() {
        "ls" => "LS_PAPER",
        "dbsec" => "DBSEC_PAPER",
        _ => return Err("expected ls or dbsec".into()),
    };
    let key = std::env::var(format!("{prefix}_APP_KEY"))?;
    let secret = std::env::var(format!("{prefix}_APP_SECRET"))?;
    match broker.as_str() {
        "ls" => {
            quote(ls::Ls::new(ls::Config::new(
                ls::Environment::Paper,
                ls::Credentials::new(key, secret),
            ))?)
            .await?
        }
        _ => {
            quote(dbsec::DbSec::new(dbsec::Config::new(
                dbsec::Environment::Paper,
                dbsec::Credentials::new(key, secret),
            ))?)
            .await?
        }
    }
    Ok(())
}
