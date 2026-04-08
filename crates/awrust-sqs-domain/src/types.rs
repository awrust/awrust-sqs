use std::collections::HashMap;

use crate::error::SqsError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueAttributes {
    pub visibility_timeout: u32,
    pub delay_seconds: u32,
    pub maximum_message_size: u32,
    pub message_retention_period: u32,
    pub receive_message_wait_time_seconds: u32,
}

impl Default for QueueAttributes {
    fn default() -> Self {
        Self {
            visibility_timeout: 30,
            delay_seconds: 0,
            maximum_message_size: 262_144,
            message_retention_period: 345_600,
            receive_message_wait_time_seconds: 0,
        }
    }
}

impl QueueAttributes {
    pub fn apply(&mut self, updates: &HashMap<String, String>) -> Result<(), SqsError> {
        for (key, value) in updates {
            let parsed: u32 = value.parse().map_err(|_| {
                SqsError::InvalidParameterValue(format!(
                    "Value {value} for parameter {key} is invalid."
                ))
            })?;
            let field = match key.as_str() {
                "VisibilityTimeout" => &mut self.visibility_timeout,
                "DelaySeconds" => &mut self.delay_seconds,
                "MaximumMessageSize" => &mut self.maximum_message_size,
                "MessageRetentionPeriod" => &mut self.message_retention_period,
                "ReceiveMessageWaitTimeSeconds" => &mut self.receive_message_wait_time_seconds,
                _ => {
                    return Err(SqsError::InvalidParameterValue(format!(
                        "Unknown attribute: {key}"
                    )))
                }
            };
            *field = parsed;
        }
        Ok(())
    }

    pub fn to_map(&self) -> HashMap<String, String> {
        HashMap::from([
            (
                "VisibilityTimeout".into(),
                self.visibility_timeout.to_string(),
            ),
            ("DelaySeconds".into(), self.delay_seconds.to_string()),
            (
                "MaximumMessageSize".into(),
                self.maximum_message_size.to_string(),
            ),
            (
                "MessageRetentionPeriod".into(),
                self.message_retention_period.to_string(),
            ),
            (
                "ReceiveMessageWaitTimeSeconds".into(),
                self.receive_message_wait_time_seconds.to_string(),
            ),
        ])
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageAttribute {
    pub data_type: String,
    pub string_value: Option<String>,
    pub binary_value: Option<Vec<u8>>,
}

#[derive(Debug, Clone)]
pub struct SendMessageInput {
    pub message_body: String,
    pub delay_seconds: Option<u32>,
    pub message_attributes: HashMap<String, MessageAttribute>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SendMessageOutput {
    pub message_id: String,
    pub md5_of_message_body: String,
    pub md5_of_message_attributes: Option<String>,
}

#[derive(Debug, Clone)]
pub struct SendMessageBatchEntry {
    pub id: String,
    pub message_body: String,
    pub delay_seconds: Option<u32>,
    pub message_attributes: HashMap<String, MessageAttribute>,
}

#[derive(Debug, Clone)]
pub struct SendMessageBatchResultEntry {
    pub id: String,
    pub message_id: String,
    pub md5_of_message_body: String,
    pub md5_of_message_attributes: Option<String>,
}

#[derive(Debug, Clone)]
pub struct BatchErrorEntry {
    pub id: String,
    pub sender_fault: bool,
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SendMessageBatchOutput {
    pub successful: Vec<SendMessageBatchResultEntry>,
    pub failed: Vec<BatchErrorEntry>,
}

impl PartialEq for SendMessageBatchResultEntry {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id && self.message_id == other.message_id
    }
}

impl PartialEq for BatchErrorEntry {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id && self.code == other.code
    }
}

#[derive(Debug, Clone)]
pub struct ReceiveMessageInput {
    pub max_number_of_messages: u32,
    pub visibility_timeout: Option<u32>,
}

impl Default for ReceiveMessageInput {
    fn default() -> Self {
        Self {
            max_number_of_messages: 1,
            visibility_timeout: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ReceivedMessage {
    pub message_id: String,
    pub receipt_handle: String,
    pub body: String,
    pub md5_of_body: String,
    pub attributes: HashMap<String, String>,
    pub message_attributes: HashMap<String, MessageAttribute>,
}

#[derive(Debug, Clone)]
pub struct DeleteMessageBatchEntry {
    pub id: String,
    pub receipt_handle: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DeleteMessageBatchOutput {
    pub successful: Vec<String>,
    pub failed: Vec<BatchErrorEntry>,
}
