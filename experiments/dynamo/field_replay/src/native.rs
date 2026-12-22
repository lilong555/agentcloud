//! Host types needed by the isolated classifier. The core state machine,
//! registration, accounting, progress and capacity types come from Dynamo.
#![allow(dead_code)]
pub mod protocols {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
    pub struct WorkerWithDpRank {
        pub worker_id: u64,
        pub dp_rank: u32,
    }
    impl WorkerWithDpRank {
        pub const fn new(worker_id: u64, dp_rank: u32) -> Self {
            Self { worker_id, dp_rank }
        }
    }
}
pub mod plugins {
    pub mod request_classifier {
        include!(concat!(env!("OUT_DIR"), "/progress.rs"));
        use crate::protocols::WorkerWithDpRank;
        #[non_exhaustive]
        pub enum ClassifyEvent {
            Sent {
                request_id: String,
                worker: WorkerWithDpRank,
            },
            Responding {
                request_id: String,
                worker: WorkerWithDpRank,
            },
            Completed {
                request_id: String,
                worker: WorkerWithDpRank,
                context_tokens: Option<usize>,
            },
            Aborted {
                request_id: String,
                worker: Option<WorkerWithDpRank>,
                error: Option<()>,
            },
        }
    }
}
mod config {
    include!(concat!(env!("OUT_DIR"), "/config.rs"));
}
pub use config::ThunderAgentConfig;
pub mod request_classifier {
    include!(concat!(env!("OUT_DIR"), "/modules.rs"));
    use execution_feedback::ExecutionFeedbackError;
    #[cfg(test)]
    use execution_feedback::SandboxState;

    #[derive(thiserror::Error, Debug)]
    pub enum ThunderAgentError {
        #[error("duplicate request {0}")]
        DuplicateRequestId(String),
        #[error("request limit {limit}")]
        RequestLimitExceeded { limit: usize },
        #[error("program limit {limit}")]
        ProgramLimitExceeded { limit: usize },
    }
    pub mod capacity {
        include!(concat!(env!("OUT_DIR"), "/capacity.rs"));
    }
    #[allow(unreachable_patterns)]
    pub mod scheduler {
        include!(concat!(env!("OUT_DIR"), "/scheduler.rs"));
    }
}
