//! Results of requests that change something.

use cex_core::{Error, OrderTicket, Rejection, SubmitOutcome};

use crate::SendFailure;

/// Why a request that changes something was not confirmed. Adapters classify
/// responses with this.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Failure {
    /// The request certainly never left.
    NotSent(Error),
    /// The venue definitely refused it.
    Rejected(Error),
    /// The venue may have acted on it.
    Unknown(Error),
}

impl From<SendFailure> for Failure {
    fn from(failure: SendFailure) -> Self {
        match failure {
            SendFailure::NotSent(error) => Self::NotSent(error),
            SendFailure::Unknown(error) => Self::Unknown(error),
        }
    }
}

/// Turns the result of an order request into an outcome.
pub fn outcome<T>(result: Result<T, Failure>, ticket: OrderTicket) -> SubmitOutcome<T> {
    match result {
        Ok(value) => SubmitOutcome::Accepted(value),
        Err(Failure::NotSent(error)) => SubmitOutcome::NotSent(error),
        Err(Failure::Rejected(error)) => SubmitOutcome::Rejected(Rejection(error)),
        Err(Failure::Unknown(error)) => {
            tracing::warn!(%error, "the outcome of an order request is unknown");
            SubmitOutcome::Unknown(ticket)
        }
    }
}
