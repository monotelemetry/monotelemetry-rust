mod baggage;
pub use self::baggage::Baggage;

#[doc(hidden)]
pub mod __private {
    pub use crate::baggage::StaticFields;
}

mod wire;
