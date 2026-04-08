#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SqsError {
    NonExistentQueue,
    QueueAlreadyExists,
    InvalidParameterValue(String),
    ReceiptHandleIsInvalid,
    EmptyBatchRequest,
    TooManyEntriesInBatchRequest,
    BatchEntryIdsNotDistinct,
}

impl SqsError {
    pub fn code(&self) -> &str {
        match self {
            Self::NonExistentQueue => "AWS.SimpleQueueService.NonExistentQueue",
            Self::QueueAlreadyExists => "QueueAlreadyExists",
            Self::InvalidParameterValue(_) => "InvalidParameterValue",
            Self::ReceiptHandleIsInvalid => "ReceiptHandleIsInvalid",
            Self::EmptyBatchRequest => "AWS.SimpleQueueService.EmptyBatchRequest",
            Self::TooManyEntriesInBatchRequest => {
                "AWS.SimpleQueueService.TooManyEntriesInBatchRequest"
            }
            Self::BatchEntryIdsNotDistinct => "AWS.SimpleQueueService.BatchEntryIdsNotDistinct",
        }
    }

    pub fn http_status(&self) -> u16 {
        match self {
            Self::ReceiptHandleIsInvalid => 404,
            _ => 400,
        }
    }

    pub fn error_type(&self) -> &str {
        "Sender"
    }
}

impl std::fmt::Display for SqsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NonExistentQueue => write!(f, "The specified queue does not exist."),
            Self::QueueAlreadyExists => write!(
                f,
                "A queue already exists with the same name and different attributes."
            ),
            Self::InvalidParameterValue(msg) => write!(f, "{msg}"),
            Self::ReceiptHandleIsInvalid => {
                write!(f, "The receipt handle provided is not valid.")
            }
            Self::EmptyBatchRequest => {
                write!(f, "The batch request doesn't contain any entries.")
            }
            Self::TooManyEntriesInBatchRequest => write!(
                f,
                "The batch request contains more entries than permissible."
            ),
            Self::BatchEntryIdsNotDistinct => {
                write!(f, "Two or more batch entries have the same Id.")
            }
        }
    }
}

impl std::error::Error for SqsError {}
