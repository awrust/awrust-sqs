use std::collections::HashMap;

use crate::error::SqsError;
use crate::types::{
    DeleteMessageBatchEntry, DeleteMessageBatchOutput, ReceiveMessageInput, ReceivedMessage,
    SendMessageBatchEntry, SendMessageBatchOutput, SendMessageInput, SendMessageOutput,
};
use crate::QueueAttributes;

pub trait Store: Send + Sync {
    fn create_queue(&self, name: &str, attributes: QueueAttributes) -> Result<String, SqsError>;
    fn delete_queue(&self, queue_url: &str) -> Result<(), SqsError>;
    fn list_queues(&self, prefix: Option<&str>) -> Vec<String>;
    fn get_queue_url(&self, name: &str) -> Result<String, SqsError>;
    fn get_queue_attributes(&self, queue_url: &str) -> Result<HashMap<String, String>, SqsError>;
    fn set_queue_attributes(
        &self,
        queue_url: &str,
        attributes: &HashMap<String, String>,
    ) -> Result<(), SqsError>;
    fn purge_queue(&self, queue_url: &str) -> Result<(), SqsError>;

    fn send_message(
        &self,
        queue_url: &str,
        input: SendMessageInput,
    ) -> Result<SendMessageOutput, SqsError>;
    fn send_message_batch(
        &self,
        queue_url: &str,
        entries: Vec<SendMessageBatchEntry>,
    ) -> Result<SendMessageBatchOutput, SqsError>;
    fn receive_message(
        &self,
        queue_url: &str,
        input: ReceiveMessageInput,
    ) -> Result<Vec<ReceivedMessage>, SqsError>;
    fn delete_message(&self, queue_url: &str, receipt_handle: &str) -> Result<(), SqsError>;
    fn delete_message_batch(
        &self,
        queue_url: &str,
        entries: Vec<DeleteMessageBatchEntry>,
    ) -> Result<DeleteMessageBatchOutput, SqsError>;
    fn change_message_visibility(
        &self,
        queue_url: &str,
        receipt_handle: &str,
        timeout: u32,
    ) -> Result<(), SqsError>;
}
