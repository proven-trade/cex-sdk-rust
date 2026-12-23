//! Balances, positions and settings.

use cex_core::{
    AccountRead, Balance, Error, ErrorKind, InstrumentId, MarginMode, Money, PerpSettings,
    Position, PositionRead, Price,
};
use serde::Deserialize;

use crate::client::Usdm;
use crate::error::decode;
use crate::private::Method;
use cex_runtime::Query;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BalanceWire {
    asset: String,
    balance: Money,
    available_balance: Money,
}

#[derive(Deserialize)]
struct SymbolConfig {
    symbol: String,
    leverage: u32,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PositionWire {
    symbol: String,
    position_amt: Money,
    entry_price: Price,
    #[serde(rename = "unRealizedProfit")]
    unrealized_profit: Money,
}

impl AccountRead for Usdm {
    async fn balances(&self) -> Result<Vec<Balance>, Error> {
        let body = self
            .signed(Method::Get, "/fapi/v3/balance", Query::new(), 5)
            .await?;
        let mut balances: Vec<BalanceWire> = decode(&body)?;
        balances.retain(|b| b.balance != Money::ZERO || b.available_balance != Money::ZERO);
        let balance = |b: BalanceWire| Balance {
            asset: b.asset,
            total: b.balance,
            available: b.available_balance,
        };
        Ok(balances.into_iter().map(balance).collect())
    }

    /// Returns the available margin multiplied by the instrument's leverage.
    async fn buying_power(&self, id: &InstrumentId) -> Result<Money, Error> {
        let symbol = self.symbol(id)?;
        let settle = self.settlement_asset(symbol).await?;
        let query = Query::new().with("symbol", symbol);
        let config = self.signed(Method::Get, "/fapi/v1/symbolConfig", query, 5);
        let (config, balances) = tokio::try_join!(config, self.balances())?;
        let configs: Vec<SymbolConfig> = decode(&config)?;
        let leverage = configs
            .iter()
            .find(|config| config.symbol == symbol)
            .map(|config| config.leverage)
            .ok_or_else(|| Error::new(ErrorKind::Decode, "the leverage is missing"))?;
        let available = balances
            .iter()
            .find(|balance| balance.asset == settle)
            .map_or(Money::ZERO, |balance| balance.available);
        available
            .get()
            .checked_mul(leverage.into())
            .map(Money::new)
            .ok_or_else(|| Error::new(ErrorKind::Decode, "the balance is out of range"))
    }
}

impl PositionRead for Usdm {
    /// In hedge mode, the long and the short position of an instrument are
    /// separate entries.
    async fn positions(&self) -> Result<Vec<Position>, Error> {
        let body = self
            .signed(Method::Get, "/fapi/v3/positionRisk", Query::new(), 5)
            .await?;
        let mut positions: Vec<PositionWire> = decode(&body)?;
        positions.retain(|position| position.position_amt != Money::ZERO);
        let position = |p: PositionWire| Position {
            instrument: InstrumentId::new(self.inner.venue.clone(), p.symbol),
            net: p.position_amt.get(),
            closable: None,
            entry_price: Some(p.entry_price),
            unrealized: Some(p.unrealized_profit),
        };
        Ok(positions.into_iter().map(position).collect())
    }
}

impl PerpSettings for Usdm {
    async fn set_leverage(&self, id: &InstrumentId, leverage: u32) -> Result<(), Error> {
        let query = Query::new()
            .with("symbol", self.symbol(id)?)
            .with("leverage", leverage);
        // Setting the same value again is harmless, so a retry is fine.
        self.signed(Method::Post, "/fapi/v1/leverage", query, 1)
            .await?;
        Ok(())
    }

    async fn set_margin_mode(&self, id: &InstrumentId, mode: MarginMode) -> Result<(), Error> {
        let code = match mode {
            MarginMode::Cross => "CROSSED",
            MarginMode::Isolated => "ISOLATED",
        };
        let query = Query::new()
            .with("symbol", self.symbol(id)?)
            .with("marginType", code);
        let result = self
            .signed(Method::Post, "/fapi/v1/marginType", query, 1)
            .await;
        match result {
            // The mode is already set.
            Err(error) if error.venue_code.as_deref() == Some("-4046") => Ok(()),
            result => result.map(|_| ()),
        }
    }
}
