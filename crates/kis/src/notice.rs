//! Notices about the user's orders.

use std::fmt;

use aes::cipher::{BlockModeDecrypt, KeyIvInit, block_padding::Pkcs7};
use base64::{Engine, engine::general_purpose::STANDARD};
use cex_core::{Fill, OrderRef, Price, Qty, Side};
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
    pub(crate) fn decrypt(&self, content: &str) -> Option<String> {
        let bytes = STANDARD.decode(content).ok()?;
        let (key, iv) = (self.key.as_bytes(), self.iv.as_bytes());
        let cipher = cbc::Decryptor::<aes::Aes256>::new_from_slices(key, iv).ok()?;
        let plain = cipher.decrypt_padded_vec::<Pkcs7>(&bytes).ok()?;
        String::from_utf8(plain).ok()
    }
}

#[derive(Clone)]
struct Execution {
    price: Price,
    qty: Qty,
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
}

impl Notice {
    pub(crate) fn read(date: Date, record: &[&str]) -> Option<Self> {
        let field = |index: usize| record.get(index).map(|field| field.trim());
        let execution = if field(13)? == "2" {
            Some(Execution {
                qty: Qty::new(field(9)?.parse().ok()?),
                price: Price::new(field(10)?.parse().ok()?),
            })
        } else {
            None
        };
        Some(Self {
            date,
            account: field(1)?.to_owned(),
            number: order_number(field(2)?)?,
            original: order_number(field(3)?),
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
                    "2" => Exchange::Nxt,
                    "3" | "4" => Exchange::Sor,
                    _ => Exchange::Krx,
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

    /// Returns the orders whose state may have changed.
    pub(crate) fn affected(&self) -> Vec<String> {
        // A cancellation has its own number, but is no order.
        let own = (!self.cancels || self.original.is_none()).then(|| self.number.clone());
        // Fills of an amended order do not change the original.
        let original = self.original.clone().filter(|_| self.execution.is_none());
        own.into_iter().chain(original).collect()
    }
}
