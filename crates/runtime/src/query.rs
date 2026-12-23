//! Query strings.

use std::fmt;

/// Query string under construction. It can hold account data, so it has no
/// `Debug`.
#[derive(Clone, Default)]
pub struct Query(String);

impl Query {
    /// Creates an empty query string.
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends a parameter, escaping its value.
    #[must_use]
    pub fn with(mut self, name: &str, value: impl fmt::Display) -> Self {
        if !self.0.is_empty() {
            self.0.push('&');
        }
        self.0.push_str(name);
        self.0.push('=');
        for byte in value.to_string().bytes() {
            if byte.is_ascii_alphanumeric() || b"-_.~".contains(&byte) {
                self.0.push(char::from(byte));
            } else {
                self.0.push_str(&format!("%{byte:02X}"));
            }
        }
        self
    }

    /// Returns the text without a question mark.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Appends the query string to a URL.
    pub fn url(&self, base: &str, path: &str) -> String {
        if self.0.is_empty() {
            format!("{base}{path}")
        } else {
            format!("{base}{path}?{}", self.0)
        }
    }
}
