//! Inclusive, disjoint time windows. Splitting saturated pages works for both
//! ascending and descending responses, including venues without a trade cursor.
use super::{Protocol, Signed, Trading};
use crate::{Client, auth::validation, wire::*};
use cex_core::*;
use cex_runtime::Query;
use std::collections::HashSet;

const DAY: i64 = 86_400_000;
const PAGE: usize = 1000;

impl<E: Trading> Client<E, Signed> {
    pub(super) async fn read_fills(
        &self,
        id: &InstrumentId,
        since: Timestamp,
    ) -> Result<Vec<Fill>, Error> {
        self.validate(id, 1)?;
        if since.0 < 0 {
            return Err(validation());
        }
        self.sync_time().await?;
        let now = self.inner.now().0;
        if since.0 > now {
            return Ok(vec![]);
        }
        if E::API == Protocol::Mexc && since.0 < now - 30 * DAY {
            return Err(Error::unsupported(
                "MEXC fill history is limited to the past month",
            ));
        }
        if now - since.0 > 180 * DAY {
            return Err(Error::unsupported("request a narrower spot fill range"));
        }
        let mut pending = vec![];
        let mut end = now;
        while end >= since.0 {
            let start = (end - DAY + 1).max(since.0);
            pending.push((start, end));
            end = start - 1;
        }
        let mut result = vec![];
        let mut seen = HashSet::new();
        let mut pages = 0;
        while let Some((start, end)) = pending.pop() {
            pages += 1;
            if pages > 512 {
                return Err(Error::unsupported(
                    "too many fill pages, request a shorter interval",
                ));
            }
            let q = Query::new()
                .with("symbol", &id.code)
                .with("startTime", start)
                .with("endTime", end)
                .with("limit", PAGE);
            let v = self.read("/api/v3/myTrades", q).await?;
            let page = rows(&v)?;
            if page.len() >= PAGE {
                if start == end {
                    return Err(Error::unsupported(
                        "trade history exceeded one page in a millisecond",
                    ));
                }
                let mid = start + (end - start) / 2;
                pending.push((mid + 1, end));
                pending.push((start, mid));
                continue;
            }
            for a in page {
                matches_symbol(&a["symbol"], id)?;
                let time = ms(&a["time"])?;
                let price = num(&a["price"])?;
                let qty = num(&a["qty"])?;
                let side = buyer_taker(&a["isBuyer"]).ok_or_else(invalid)?;
                let order = self.native_ref(id, &a["orderId"])?;
                let trade = scalar(&a["id"])?;
                if !(start..=end).contains(&time.0)
                    || price <= Price::ZERO
                    || qty <= Qty::ZERO
                    || !seen.insert((order.order_id.clone(), trade.clone(), side))
                {
                    return Err(invalid());
                }
                result.push(Fill {
                    order,
                    id: Some(trade),
                    side,
                    price,
                    qty,
                    cumulative: None,
                    time,
                });
            }
        }
        result.sort_by_key(|f| f.time);
        Ok(result)
    }
}
