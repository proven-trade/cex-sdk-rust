//! Notices about the user's orders.

use std::collections::HashMap;
use std::fmt;

use aes::cipher::{BlockModeDecrypt, KeyIvInit, block_padding::Pkcs7};
use base64::{Engine, engine::general_purpose::STANDARD};
use cex_core::{Fill, Order, OrderRef, OrderStatus, Price, Qty, Side};
use rust_decimal::Decimal;
use serde::Deserialize;

use crate::client::{Account, Kis};
use crate::time::Date;
use crate::trade::{Exchange, Routing, order_number};

pub(crate) const NOTICES: &str = "H0STCNI0";
pub(crate) const NOTICES_PAPER: &str = "H0STCNI9";

/// Key of the notices of one connection.
#[derive(Deserialize)]
pub(crate) struct Cipher {
    key: String,
    iv: String,
}

impl fmt::Debug for Cipher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Cipher").finish_non_exhaustive()
    }
}

impl Cipher {
    /// Whether the key and the initial value have the right length.
    pub(crate) fn is_usable(&self) -> bool {
        self.key.len() == 32 && self.iv.len() == 16
    }

    pub(crate) fn decrypt(&self, content: &str) -> Option<String> {
        let bytes = STANDARD.decode(content).ok()?;
        let (key, iv) = (self.key.as_bytes(), self.iv.as_bytes());
        let cipher = cbc::Decryptor::<aes::Aes256>::new_from_slices(key, iv).ok()?;
        let plain = cipher.decrypt_padded_vec::<Pkcs7>(&bytes).ok()?;
        String::from_utf8(plain).ok()
    }
}

/// Reads a price or quantity. The connection is not protected, so anything can
/// arrive, and sums of values without a limit could overflow.
fn positive(text: &str) -> Option<Decimal> {
    let value: Decimal = text.parse().ok()?;
    (value > Decimal::ZERO && value < Decimal::from(1_000_000_000_000_i64)).then_some(value)
}

#[derive(Clone)]
struct Execution {
    price: Price,
    qty: Qty,
}

/// What notices have said about the orders of a day.
#[derive(Default)]
pub(crate) struct Known {
    date: Option<Date>,
    orders: HashMap<String, Least>,
}

impl Known {
    /// Forgets an order that the history does not confirm. A repeated or forged
    /// notice must not hold back its later states.
    pub(crate) fn forget(&mut self, number: &str) {
        self.orders.remove(number);
    }

    pub(crate) fn about(&self, number: &str) -> Least {
        self.orders.get(number).copied().unwrap_or_default()
    }
}

/// How far an order has come at least.
#[derive(Clone, Copy)]
pub(crate) struct Least {
    filled: Qty,
    ended: bool,
}

impl Default for Least {
    fn default() -> Self {
        Self {
            filled: Qty::ZERO,
            ended: false,
        }
    }
}

impl Least {
    /// Whether the history has caught up with the notices.
    pub(crate) fn is_met_by(self, order: &Order) -> bool {
        let open = matches!(
            order.status,
            OrderStatus::Accepted | OrderStatus::PartiallyFilled
        );
        order.filled >= self.filled && !(self.ended && open)
    }
}

/// One notice. Which codes mean what is documented only for fills, so
/// everything else merely says which orders to look up.
#[derive(Clone)]
pub(crate) struct Notice {
    date: Date,
    account: String,
    number: String,
    original: Option<String>,
    cancels: bool,
    side: Side,
    code: String,
    time: String,
    routing: Routing,
    execution: Option<Execution>,
    /// Total quantity of the order, if it is known.
    order_qty: Option<Qty>,
    /// The order that is over because of this.
    ended: Option<String>,
}

impl Notice {
    pub(crate) fn read(date: Date, record: &[&str]) -> Option<Self> {
        let field = |index: usize| record.get(index).map(|field| field.trim());
        let execution = if field(13)? == "2" {
            Some(Execution {
                qty: Qty::new(positive(field(9)?)?),
                price: Price::new(positive(field(10)?)?),
            })
        } else {
            None
        };
        let (number, original) = (order_number(field(2)?)?, order_number(field(3)?));
        let changes = matches!(field(5)?, "1" | "2") && field(12)? != "1";
        let ended = match (field(13)?, field(14)?) {
            ("2", _) => None,
            // The rest of an IOC or FOK order.
            (_, "3") => Some(number.clone()),
            (_, "2") if changes => original.clone(),
            _ => None,
        };
        let order_qty = field(16).and_then(positive).map(Qty::new);
        Some(Self {
            date,
            order_qty,
            ended,
            account: field(1)?.to_owned(),
            number,
            original,
            cancels: field(5)? == "2",
            side: match field(4)? {
                "01" => Side::Sell,
                "02" => Side::Buy,
                _ => return None,
            },
            code: field(8)?.to_owned(),
            time: field(11)?.to_owned(),
            routing: Routing {
                date,
                branch: field(15)?.to_owned(),
                exchange: match field(19)? {
                    "1" => Some(Exchange::Krx),
                    "2" => Some(Exchange::Nxt),
                    "3" | "4" => Some(Exchange::Sor),
                    _ => None,
                },
            },
            execution,
        })
    }

    pub(crate) fn concerns(&self, account: &Account) -> bool {
        let product = self.account.get(8..10);
        self.account.starts_with(&account.number)
            && product.is_none_or(|product| product == account.product)
    }

    pub(crate) fn reference(&self, client: &Kis, number: &str) -> OrderRef {
        client.reference(&self.code, number, &self.routing)
    }

    pub(crate) fn fill(&self, client: &Kis) -> Option<Fill> {
        let execution = self.execution.as_ref()?;
        Some(Fill {
            order: self.reference(client, &self.number),
            id: None,
            side: self.side,
            price: execution.price,
            qty: execution.qty,
            cumulative: None,
            time: self.date.time(&self.time).unwrap_or(client.now()),
        })
    }

    /// Adds what this says about the state of orders.
    pub(crate) fn note(&self, known: &mut Known) {
        if known.date != Some(self.date) {
            // Order numbers start again.
            *known = Known {
                date: Some(self.date),
                ..Known::default()
            };
        }
        if let Some(execution) = &self.execution {
            let least = known.orders.entry(self.number.clone()).or_default();
            let sum = Qty::new(least.filled.get() + execution.qty.get());
            // In case the venue repeats a notice.
            least.filled = self.order_qty.map_or(sum, |qty| sum.min(qty));
        }
        if let Some(number) = &self.ended {
            known.orders.entry(number.clone()).or_default().ended = true;
        }
    }

    /// Returns the orders whose state may have changed.
    pub(crate) fn affected(&self) -> Vec<String> {
        // A cancellation has its own number, but is no order.
        let own = (!self.cancels || self.original.is_none()).then(|| self.number.clone());
        // Fills of an amended order do not change the original.
        let original = self.original.clone().filter(|_| self.execution.is_none());
        own.into_iter().chain(original).collect()
    }
}
