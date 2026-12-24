use cex_sdk::PerpSettings;
use cex_sdk::binance::Usdm;
use cex_sdk::kis::Kis;

fn needs_leverage<V: PerpSettings>() {}

fn main() {
    needs_leverage::<Usdm>();
    needs_leverage::<Kis>();
}
