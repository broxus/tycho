pub use config::*;
#[cfg(test)]
pub(crate) use impl_::take_stub_reports;
pub use impl_::*;
pub use journal::batch::RecordBatch;
pub use journal::event::*;
#[cfg(test)]
pub(crate) use journal::item::JournalAction;
pub use journal::point_ref_count::*;
pub use journal::record::*;
pub use journal::record_key::RecordKey;
pub use storage::store::*;

mod ban;
mod config;
mod impl_;
mod journal;
mod storage;

enum DelayedDbTask {
    Delete {
        range: std::ops::Range<crate::models::UnixTime>,
        user_callback: tokio::sync::oneshot::Sender<anyhow::Result<()>>,
    },
    Items {
        items: Vec<journal::item::JournalItemFull>,
        user_callback: Option<tokio::sync::oneshot::Sender<anyhow::Result<()>>>,
    },
}
