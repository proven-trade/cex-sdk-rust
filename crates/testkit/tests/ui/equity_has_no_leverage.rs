use cex_core::PerpSettings;
use cex_testkit::{FakeEquity, FakePerp};

fn needs_leverage<V: PerpSettings>(_venue: &V) {}

fn main() {
    needs_leverage(&FakePerp::new());
    needs_leverage(&FakeEquity::new());
}
