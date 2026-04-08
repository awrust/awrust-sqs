use std::collections::{HashMap, HashSet};
use std::sync::RwLock;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use md5::{Digest, Md5};
use uuid::Uuid;

use crate::error::SqsError;
use crate::store::Store;
use crate::types::*;

pub struct StoreConfig {
    pub host: String,
    pub account_id: String,
    pub region: String,
}

impl Default for StoreConfig {
    fn default() -> Self {
        Self {
            host: "localhost:4567".into(),
            account_id: "000000000000".into(),
            region: "us-east-1".into(),
        }
    }
}

pub struct MemoryStore {
    config: StoreConfig,
    queues: RwLock<HashMap<String, Queue>>,
}

struct Queue {
    attributes: QueueAttributes,
    created_at_secs: u64,
    last_modified_at_secs: u64,
    messages: HashMap<String, Message>,
}

struct Message {
    id: String,
    body: String,
    sent_timestamp_millis: u64,
    first_receive_timestamp_millis: Option<u64>,
    receive_count: u32,
    visible_at: Instant,
    in_flight_until: Option<Instant>,
    receipt_handle: Option<String>,
    attributes: HashMap<String, MessageAttribute>,
}

fn epoch_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time")
        .as_secs()
}

fn epoch_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time")
        .as_millis() as u64
}

fn md5_hex(data: &[u8]) -> String {
    format!("{:x}", Md5::digest(data))
}

fn md5_of_message_attributes(attrs: &HashMap<String, MessageAttribute>) -> String {
    let mut hasher = Md5::new();
    let mut names: Vec<&str> = attrs.keys().map(|s| s.as_str()).collect();
    names.sort();
    for name in names {
        let attr = &attrs[name];
        let name_bytes = name.as_bytes();
        hasher.update((name_bytes.len() as u32).to_be_bytes());
        hasher.update(name_bytes);
        let dt_bytes = attr.data_type.as_bytes();
        hasher.update((dt_bytes.len() as u32).to_be_bytes());
        hasher.update(dt_bytes);
        if let Some(ref val) = attr.string_value {
            hasher.update([1u8]);
            let val_bytes = val.as_bytes();
            hasher.update((val_bytes.len() as u32).to_be_bytes());
            hasher.update(val_bytes);
        } else if let Some(ref val) = attr.binary_value {
            hasher.update([2u8]);
            hasher.update((val.len() as u32).to_be_bytes());
            hasher.update(val);
        }
    }
    format!("{:x}", hasher.finalize())
}

fn validate_batch_ids<'a>(ids: impl Iterator<Item = &'a String>) -> Result<(), SqsError> {
    let ids: Vec<&String> = ids.collect();
    if ids.is_empty() {
        return Err(SqsError::EmptyBatchRequest);
    }
    if ids.len() > 10 {
        return Err(SqsError::TooManyEntriesInBatchRequest);
    }
    let mut seen = HashSet::new();
    for id in ids {
        if !seen.insert(id) {
            return Err(SqsError::BatchEntryIdsNotDistinct);
        }
    }
    Ok(())
}

fn queue_name(queue_url: &str) -> &str {
    queue_url.rsplit('/').next().unwrap_or("")
}

impl Queue {
    fn send(&mut self, input: SendMessageInput) -> SendMessageOutput {
        let delay = input.delay_seconds.unwrap_or(self.attributes.delay_seconds);
        let message_id = Uuid::new_v4().to_string();
        let md5_body = md5_hex(input.message_body.as_bytes());
        let md5_attrs = if input.message_attributes.is_empty() {
            None
        } else {
            Some(md5_of_message_attributes(&input.message_attributes))
        };

        self.messages.insert(
            message_id.clone(),
            Message {
                id: message_id.clone(),
                body: input.message_body,
                sent_timestamp_millis: epoch_millis(),
                first_receive_timestamp_millis: None,
                receive_count: 0,
                visible_at: Instant::now() + Duration::from_secs(u64::from(delay)),
                in_flight_until: None,
                receipt_handle: None,
                attributes: input.message_attributes,
            },
        );

        SendMessageOutput {
            message_id,
            md5_of_message_body: md5_body,
            md5_of_message_attributes: md5_attrs,
        }
    }

    fn receive(&mut self, max: usize, visibility_timeout: u32) -> Vec<ReceivedMessage> {
        let now = Instant::now();
        let now_millis = epoch_millis();

        let visible_ids: Vec<String> = self
            .messages
            .iter()
            .filter(|(_, msg)| {
                msg.visible_at <= now && msg.in_flight_until.is_none_or(|t| t <= now)
            })
            .take(max)
            .map(|(id, _)| id.clone())
            .collect();

        visible_ids
            .into_iter()
            .map(|id| {
                let msg = self.messages.get_mut(&id).expect("message exists");
                let receipt_handle = Uuid::new_v4().to_string();
                msg.receipt_handle = Some(receipt_handle.clone());
                msg.in_flight_until =
                    Some(now + Duration::from_secs(u64::from(visibility_timeout)));
                msg.receive_count += 1;
                if msg.first_receive_timestamp_millis.is_none() {
                    msg.first_receive_timestamp_millis = Some(now_millis);
                }

                let mut attrs = HashMap::new();
                attrs.insert(
                    "SentTimestamp".into(),
                    msg.sent_timestamp_millis.to_string(),
                );
                attrs.insert(
                    "ApproximateReceiveCount".into(),
                    msg.receive_count.to_string(),
                );
                if let Some(ts) = msg.first_receive_timestamp_millis {
                    attrs.insert("ApproximateFirstReceiveTimestamp".into(), ts.to_string());
                }

                ReceivedMessage {
                    message_id: msg.id.clone(),
                    receipt_handle,
                    md5_of_body: md5_hex(msg.body.as_bytes()),
                    body: msg.body.clone(),
                    attributes: attrs,
                    message_attributes: msg.attributes.clone(),
                }
            })
            .collect()
    }

    fn delete(&mut self, receipt_handle: &str) -> Result<(), SqsError> {
        let msg_id = self
            .messages
            .iter()
            .find(|(_, msg)| msg.receipt_handle.as_deref() == Some(receipt_handle))
            .map(|(id, _)| id.clone())
            .ok_or(SqsError::ReceiptHandleIsInvalid)?;
        self.messages.remove(&msg_id);
        Ok(())
    }

    fn change_visibility(&mut self, receipt_handle: &str, timeout: u32) -> Result<(), SqsError> {
        let msg = self
            .messages
            .values_mut()
            .find(|msg| msg.receipt_handle.as_deref() == Some(receipt_handle))
            .ok_or(SqsError::ReceiptHandleIsInvalid)?;
        if timeout == 0 {
            msg.in_flight_until = None;
            msg.receipt_handle = None;
        } else {
            msg.in_flight_until = Some(Instant::now() + Duration::from_secs(u64::from(timeout)));
        }
        Ok(())
    }

    fn get_attributes(&self, arn: &str) -> HashMap<String, String> {
        let now = Instant::now();
        let mut attrs = self.attributes.to_map();
        attrs.insert("QueueArn".into(), arn.into());
        attrs.insert("CreatedTimestamp".into(), self.created_at_secs.to_string());
        attrs.insert(
            "LastModifiedTimestamp".into(),
            self.last_modified_at_secs.to_string(),
        );

        let (visible, not_visible, delayed) =
            self.messages
                .values()
                .fold((0u32, 0u32, 0u32), |(v, nv, d), msg| {
                    if msg.visible_at > now {
                        (v, nv, d + 1)
                    } else if msg.in_flight_until.is_some_and(|t| t > now) {
                        (v, nv + 1, d)
                    } else {
                        (v + 1, nv, d)
                    }
                });
        attrs.insert("ApproximateNumberOfMessages".into(), visible.to_string());
        attrs.insert(
            "ApproximateNumberOfMessagesNotVisible".into(),
            not_visible.to_string(),
        );
        attrs.insert(
            "ApproximateNumberOfMessagesDelayed".into(),
            delayed.to_string(),
        );

        attrs
    }
}

impl MemoryStore {
    pub fn new(config: StoreConfig) -> Self {
        Self {
            config,
            queues: RwLock::new(HashMap::new()),
        }
    }

    fn queue_url(&self, name: &str) -> String {
        format!(
            "http://{}/{}/{}",
            self.config.host, self.config.account_id, name
        )
    }

    fn queue_arn(&self, name: &str) -> String {
        format!(
            "arn:aws:sqs:{}:{}:{}",
            self.config.region, self.config.account_id, name
        )
    }
}

impl Store for MemoryStore {
    fn create_queue(&self, name: &str, attributes: QueueAttributes) -> Result<String, SqsError> {
        let mut queues = self.queues.write().expect("lock");
        if let Some(existing) = queues.get(name) {
            if existing.attributes == attributes {
                return Ok(self.queue_url(name));
            }
            return Err(SqsError::QueueAlreadyExists);
        }
        let now = epoch_secs();
        queues.insert(
            name.to_string(),
            Queue {
                attributes,
                created_at_secs: now,
                last_modified_at_secs: now,
                messages: HashMap::new(),
            },
        );
        Ok(self.queue_url(name))
    }

    fn delete_queue(&self, queue_url: &str) -> Result<(), SqsError> {
        let name = queue_name(queue_url);
        let mut queues = self.queues.write().expect("lock");
        queues.remove(name).ok_or(SqsError::NonExistentQueue)?;
        Ok(())
    }

    fn list_queues(&self, prefix: Option<&str>) -> Vec<String> {
        let queues = self.queues.read().expect("lock");
        queues
            .keys()
            .filter(|name| prefix.is_none_or(|p| name.starts_with(p)))
            .map(|name| self.queue_url(name))
            .collect()
    }

    fn get_queue_url(&self, name: &str) -> Result<String, SqsError> {
        let queues = self.queues.read().expect("lock");
        if queues.contains_key(name) {
            Ok(self.queue_url(name))
        } else {
            Err(SqsError::NonExistentQueue)
        }
    }

    fn get_queue_attributes(&self, queue_url: &str) -> Result<HashMap<String, String>, SqsError> {
        let name = queue_name(queue_url);
        let queues = self.queues.read().expect("lock");
        let queue = queues.get(name).ok_or(SqsError::NonExistentQueue)?;
        Ok(queue.get_attributes(&self.queue_arn(name)))
    }

    fn set_queue_attributes(
        &self,
        queue_url: &str,
        attributes: &HashMap<String, String>,
    ) -> Result<(), SqsError> {
        let name = queue_name(queue_url);
        let mut queues = self.queues.write().expect("lock");
        let queue = queues.get_mut(name).ok_or(SqsError::NonExistentQueue)?;
        queue.attributes.apply(attributes)?;
        queue.last_modified_at_secs = epoch_secs();
        Ok(())
    }

    fn purge_queue(&self, queue_url: &str) -> Result<(), SqsError> {
        let name = queue_name(queue_url);
        let mut queues = self.queues.write().expect("lock");
        let queue = queues.get_mut(name).ok_or(SqsError::NonExistentQueue)?;
        queue.messages.clear();
        Ok(())
    }

    fn send_message(
        &self,
        queue_url: &str,
        input: SendMessageInput,
    ) -> Result<SendMessageOutput, SqsError> {
        let name = queue_name(queue_url);
        let mut queues = self.queues.write().expect("lock");
        let queue = queues.get_mut(name).ok_or(SqsError::NonExistentQueue)?;
        Ok(queue.send(input))
    }

    fn send_message_batch(
        &self,
        queue_url: &str,
        entries: Vec<SendMessageBatchEntry>,
    ) -> Result<SendMessageBatchOutput, SqsError> {
        validate_batch_ids(entries.iter().map(|e| &e.id))?;

        let name = queue_name(queue_url);
        let mut queues = self.queues.write().expect("lock");
        let queue = queues.get_mut(name).ok_or(SqsError::NonExistentQueue)?;

        let successful = entries
            .into_iter()
            .map(|entry| {
                let output = queue.send(SendMessageInput {
                    message_body: entry.message_body,
                    delay_seconds: entry.delay_seconds,
                    message_attributes: entry.message_attributes,
                });
                SendMessageBatchResultEntry {
                    id: entry.id,
                    message_id: output.message_id,
                    md5_of_message_body: output.md5_of_message_body,
                    md5_of_message_attributes: output.md5_of_message_attributes,
                }
            })
            .collect();

        Ok(SendMessageBatchOutput {
            successful,
            failed: Vec::new(),
        })
    }

    fn receive_message(
        &self,
        queue_url: &str,
        input: ReceiveMessageInput,
    ) -> Result<Vec<ReceivedMessage>, SqsError> {
        let name = queue_name(queue_url);
        let mut queues = self.queues.write().expect("lock");
        let queue = queues.get_mut(name).ok_or(SqsError::NonExistentQueue)?;
        let visibility_timeout = input
            .visibility_timeout
            .unwrap_or(queue.attributes.visibility_timeout);
        let max = input.max_number_of_messages.min(10) as usize;
        Ok(queue.receive(max, visibility_timeout))
    }

    fn delete_message(&self, queue_url: &str, receipt_handle: &str) -> Result<(), SqsError> {
        let name = queue_name(queue_url);
        let mut queues = self.queues.write().expect("lock");
        let queue = queues.get_mut(name).ok_or(SqsError::NonExistentQueue)?;
        queue.delete(receipt_handle)
    }

    fn delete_message_batch(
        &self,
        queue_url: &str,
        entries: Vec<DeleteMessageBatchEntry>,
    ) -> Result<DeleteMessageBatchOutput, SqsError> {
        validate_batch_ids(entries.iter().map(|e| &e.id))?;

        let name = queue_name(queue_url);
        let mut queues = self.queues.write().expect("lock");
        let queue = queues.get_mut(name).ok_or(SqsError::NonExistentQueue)?;

        let mut successful = Vec::new();
        let mut failed = Vec::new();

        for entry in entries {
            match queue.delete(&entry.receipt_handle) {
                Ok(()) => successful.push(entry.id),
                Err(e) => failed.push(BatchErrorEntry {
                    id: entry.id,
                    sender_fault: true,
                    code: e.code().into(),
                    message: e.to_string(),
                }),
            }
        }

        Ok(DeleteMessageBatchOutput { successful, failed })
    }

    fn change_message_visibility(
        &self,
        queue_url: &str,
        receipt_handle: &str,
        timeout: u32,
    ) -> Result<(), SqsError> {
        let name = queue_name(queue_url);
        let mut queues = self.queues.write().expect("lock");
        let queue = queues.get_mut(name).ok_or(SqsError::NonExistentQueue)?;
        queue.change_visibility(receipt_handle, timeout)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store() -> MemoryStore {
        MemoryStore::new(StoreConfig::default())
    }

    fn send(body: &str) -> SendMessageInput {
        SendMessageInput {
            message_body: body.into(),
            delay_seconds: None,
            message_attributes: HashMap::new(),
        }
    }

    // ── Queue lifecycle ──

    #[test]
    fn create_queue_returns_url() {
        let s = store();
        let url = s
            .create_queue("test-queue", QueueAttributes::default())
            .unwrap();
        assert_eq!(url, "http://localhost:4567/000000000000/test-queue");
    }

    #[test]
    fn create_queue_idempotent_same_attributes() {
        let s = store();
        let url1 = s.create_queue("q", QueueAttributes::default()).unwrap();
        let url2 = s.create_queue("q", QueueAttributes::default()).unwrap();
        assert_eq!(url1, url2);
    }

    #[test]
    fn create_queue_errors_on_different_attributes() {
        let s = store();
        s.create_queue("q", QueueAttributes::default()).unwrap();
        let mut attrs = QueueAttributes::default();
        attrs.visibility_timeout = 60;
        assert_eq!(
            s.create_queue("q", attrs),
            Err(SqsError::QueueAlreadyExists)
        );
    }

    #[test]
    fn delete_queue_removes_it() {
        let s = store();
        let url = s.create_queue("q", QueueAttributes::default()).unwrap();
        s.delete_queue(&url).unwrap();
        assert_eq!(s.get_queue_url("q"), Err(SqsError::NonExistentQueue));
    }

    #[test]
    fn delete_nonexistent_queue_errors() {
        let s = store();
        assert_eq!(
            s.delete_queue("http://localhost:4567/000000000000/nope"),
            Err(SqsError::NonExistentQueue)
        );
    }

    #[test]
    fn list_queues_returns_all() {
        let s = store();
        s.create_queue("a", QueueAttributes::default()).unwrap();
        s.create_queue("b", QueueAttributes::default()).unwrap();
        let mut urls = s.list_queues(None);
        urls.sort();
        assert_eq!(
            urls,
            vec![
                "http://localhost:4567/000000000000/a",
                "http://localhost:4567/000000000000/b",
            ]
        );
    }

    #[test]
    fn list_queues_filters_by_prefix() {
        let s = store();
        s.create_queue("prod-a", QueueAttributes::default())
            .unwrap();
        s.create_queue("dev-b", QueueAttributes::default()).unwrap();
        let urls = s.list_queues(Some("prod"));
        assert_eq!(urls, vec!["http://localhost:4567/000000000000/prod-a"]);
    }

    #[test]
    fn get_queue_url_returns_url() {
        let s = store();
        s.create_queue("q", QueueAttributes::default()).unwrap();
        assert_eq!(
            s.get_queue_url("q").unwrap(),
            "http://localhost:4567/000000000000/q"
        );
    }

    #[test]
    fn get_queue_url_nonexistent_errors() {
        let s = store();
        assert_eq!(s.get_queue_url("nope"), Err(SqsError::NonExistentQueue));
    }

    // ── Queue attributes ──

    #[test]
    fn get_queue_attributes_returns_all() {
        let s = store();
        let url = s.create_queue("q", QueueAttributes::default()).unwrap();
        let attrs = s.get_queue_attributes(&url).unwrap();
        assert_eq!(attrs["VisibilityTimeout"], "30");
        assert_eq!(attrs["DelaySeconds"], "0");
        assert_eq!(attrs["MaximumMessageSize"], "262144");
        assert_eq!(attrs["MessageRetentionPeriod"], "345600");
        assert_eq!(attrs["ReceiveMessageWaitTimeSeconds"], "0");
        assert_eq!(attrs["QueueArn"], "arn:aws:sqs:us-east-1:000000000000:q");
        assert!(attrs.contains_key("CreatedTimestamp"));
        assert!(attrs.contains_key("LastModifiedTimestamp"));
        assert_eq!(attrs["ApproximateNumberOfMessages"], "0");
    }

    #[test]
    fn set_queue_attributes_updates() {
        let s = store();
        let url = s.create_queue("q", QueueAttributes::default()).unwrap();
        s.set_queue_attributes(
            &url,
            &HashMap::from([("VisibilityTimeout".into(), "60".into())]),
        )
        .unwrap();
        let attrs = s.get_queue_attributes(&url).unwrap();
        assert_eq!(attrs["VisibilityTimeout"], "60");
    }

    #[test]
    fn set_queue_attributes_invalid_value() {
        let s = store();
        let url = s.create_queue("q", QueueAttributes::default()).unwrap();
        assert!(s
            .set_queue_attributes(
                &url,
                &HashMap::from([("VisibilityTimeout".into(), "abc".into())])
            )
            .is_err());
    }

    #[test]
    fn purge_queue_removes_messages() {
        let s = store();
        let url = s.create_queue("q", QueueAttributes::default()).unwrap();
        s.send_message(&url, send("msg")).unwrap();
        s.purge_queue(&url).unwrap();
        let msgs = s
            .receive_message(&url, ReceiveMessageInput::default())
            .unwrap();
        assert!(msgs.is_empty());
    }

    // ── Message send & receive ──

    #[test]
    fn send_and_receive_message() {
        let s = store();
        let url = s.create_queue("q", QueueAttributes::default()).unwrap();
        let sent = s.send_message(&url, send("hello")).unwrap();
        assert!(!sent.message_id.is_empty());

        let msgs = s
            .receive_message(&url, ReceiveMessageInput::default())
            .unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].body, "hello");
        assert_eq!(msgs[0].message_id, sent.message_id);
        assert!(!msgs[0].receipt_handle.is_empty());
    }

    #[test]
    fn send_to_nonexistent_queue_errors() {
        let s = store();
        assert_eq!(
            s.send_message("http://localhost:4567/000000000000/nope", send("hello")),
            Err(SqsError::NonExistentQueue)
        );
    }

    #[test]
    fn receive_from_empty_queue_returns_empty() {
        let s = store();
        let url = s.create_queue("q", QueueAttributes::default()).unwrap();
        let msgs = s
            .receive_message(&url, ReceiveMessageInput::default())
            .unwrap();
        assert!(msgs.is_empty());
    }

    #[test]
    fn md5_of_body_is_correct() {
        let s = store();
        let url = s.create_queue("q", QueueAttributes::default()).unwrap();
        let sent = s.send_message(&url, send("hello")).unwrap();
        assert_eq!(sent.md5_of_message_body, "5d41402abc4b2a76b9719d911017c592");

        let msgs = s
            .receive_message(&url, ReceiveMessageInput::default())
            .unwrap();
        assert_eq!(msgs[0].md5_of_body, "5d41402abc4b2a76b9719d911017c592");
    }

    #[test]
    fn received_message_becomes_invisible() {
        let s = store();
        let url = s.create_queue("q", QueueAttributes::default()).unwrap();
        s.send_message(&url, send("hello")).unwrap();

        let msgs = s
            .receive_message(&url, ReceiveMessageInput::default())
            .unwrap();
        assert_eq!(msgs.len(), 1);

        let msgs = s
            .receive_message(&url, ReceiveMessageInput::default())
            .unwrap();
        assert_eq!(msgs.len(), 0);
    }

    #[test]
    fn receive_respects_max_number() {
        let s = store();
        let url = s.create_queue("q", QueueAttributes::default()).unwrap();
        for i in 0..5 {
            s.send_message(&url, send(&format!("msg-{i}"))).unwrap();
        }
        let msgs = s
            .receive_message(
                &url,
                ReceiveMessageInput {
                    max_number_of_messages: 3,
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(msgs.len(), 3);
    }

    #[test]
    fn message_reappears_after_visibility_timeout() {
        let s = store();
        let url = s.create_queue("q", QueueAttributes::default()).unwrap();
        s.set_queue_attributes(
            &url,
            &HashMap::from([("VisibilityTimeout".into(), "1".into())]),
        )
        .unwrap();
        s.send_message(&url, send("hello")).unwrap();

        let msgs = s
            .receive_message(&url, ReceiveMessageInput::default())
            .unwrap();
        assert_eq!(msgs.len(), 1);

        std::thread::sleep(std::time::Duration::from_millis(1100));

        let msgs = s
            .receive_message(&url, ReceiveMessageInput::default())
            .unwrap();
        assert_eq!(msgs.len(), 1);
    }

    #[test]
    fn receive_with_visibility_override() {
        let s = store();
        let url = s.create_queue("q", QueueAttributes::default()).unwrap();
        s.send_message(&url, send("hello")).unwrap();

        s.receive_message(
            &url,
            ReceiveMessageInput {
                max_number_of_messages: 1,
                visibility_timeout: Some(1),
            },
        )
        .unwrap();

        std::thread::sleep(std::time::Duration::from_millis(1100));

        let msgs = s
            .receive_message(&url, ReceiveMessageInput::default())
            .unwrap();
        assert_eq!(msgs.len(), 1);
    }

    #[test]
    fn receive_increments_count() {
        let s = store();
        let url = s.create_queue("q", QueueAttributes::default()).unwrap();
        s.set_queue_attributes(
            &url,
            &HashMap::from([("VisibilityTimeout".into(), "1".into())]),
        )
        .unwrap();
        s.send_message(&url, send("hello")).unwrap();

        let msgs = s
            .receive_message(&url, ReceiveMessageInput::default())
            .unwrap();
        assert_eq!(msgs[0].attributes["ApproximateReceiveCount"], "1");

        std::thread::sleep(std::time::Duration::from_millis(1100));

        let msgs = s
            .receive_message(&url, ReceiveMessageInput::default())
            .unwrap();
        assert_eq!(msgs[0].attributes["ApproximateReceiveCount"], "2");
    }

    #[test]
    fn send_with_delay() {
        let s = store();
        let url = s.create_queue("q", QueueAttributes::default()).unwrap();
        s.send_message(
            &url,
            SendMessageInput {
                message_body: "delayed".into(),
                delay_seconds: Some(1),
                message_attributes: HashMap::new(),
            },
        )
        .unwrap();

        let msgs = s
            .receive_message(&url, ReceiveMessageInput::default())
            .unwrap();
        assert_eq!(msgs.len(), 0);

        std::thread::sleep(std::time::Duration::from_millis(1100));

        let msgs = s
            .receive_message(&url, ReceiveMessageInput::default())
            .unwrap();
        assert_eq!(msgs.len(), 1);
    }

    #[test]
    fn message_attributes_preserved() {
        let s = store();
        let url = s.create_queue("q", QueueAttributes::default()).unwrap();
        s.send_message(
            &url,
            SendMessageInput {
                message_body: "hello".into(),
                delay_seconds: None,
                message_attributes: HashMap::from([(
                    "env".into(),
                    MessageAttribute {
                        data_type: "String".into(),
                        string_value: Some("staging".into()),
                        binary_value: None,
                    },
                )]),
            },
        )
        .unwrap();

        let msgs = s
            .receive_message(&url, ReceiveMessageInput::default())
            .unwrap();
        assert_eq!(
            msgs[0].message_attributes["env"].string_value,
            Some("staging".into())
        );
    }

    // ── Delete & visibility ──

    #[test]
    fn delete_message_removes_it() {
        let s = store();
        let url = s.create_queue("q", QueueAttributes::default()).unwrap();
        s.set_queue_attributes(
            &url,
            &HashMap::from([("VisibilityTimeout".into(), "1".into())]),
        )
        .unwrap();
        s.send_message(&url, send("hello")).unwrap();
        let msgs = s
            .receive_message(&url, ReceiveMessageInput::default())
            .unwrap();
        s.delete_message(&url, &msgs[0].receipt_handle).unwrap();

        std::thread::sleep(std::time::Duration::from_millis(1100));

        let msgs = s
            .receive_message(&url, ReceiveMessageInput::default())
            .unwrap();
        assert!(msgs.is_empty());
    }

    #[test]
    fn delete_message_invalid_receipt_handle() {
        let s = store();
        let url = s.create_queue("q", QueueAttributes::default()).unwrap();
        assert_eq!(
            s.delete_message(&url, "invalid"),
            Err(SqsError::ReceiptHandleIsInvalid)
        );
    }

    #[test]
    fn change_visibility_extends_timeout() {
        let s = store();
        let url = s.create_queue("q", QueueAttributes::default()).unwrap();
        s.set_queue_attributes(
            &url,
            &HashMap::from([("VisibilityTimeout".into(), "1".into())]),
        )
        .unwrap();
        s.send_message(&url, send("hello")).unwrap();

        let msgs = s
            .receive_message(&url, ReceiveMessageInput::default())
            .unwrap();
        s.change_message_visibility(&url, &msgs[0].receipt_handle, 10)
            .unwrap();

        std::thread::sleep(std::time::Duration::from_millis(1100));

        let msgs = s
            .receive_message(&url, ReceiveMessageInput::default())
            .unwrap();
        assert_eq!(msgs.len(), 0);
    }

    #[test]
    fn change_visibility_to_zero_makes_visible() {
        let s = store();
        let url = s.create_queue("q", QueueAttributes::default()).unwrap();
        s.send_message(&url, send("hello")).unwrap();

        let msgs = s
            .receive_message(&url, ReceiveMessageInput::default())
            .unwrap();
        s.change_message_visibility(&url, &msgs[0].receipt_handle, 0)
            .unwrap();

        let msgs = s
            .receive_message(&url, ReceiveMessageInput::default())
            .unwrap();
        assert_eq!(msgs.len(), 1);
    }

    // ── Approximate counts ──

    #[test]
    fn approximate_message_counts() {
        let s = store();
        let url = s.create_queue("q", QueueAttributes::default()).unwrap();
        s.send_message(&url, send("a")).unwrap();
        s.send_message(&url, send("b")).unwrap();

        let attrs = s.get_queue_attributes(&url).unwrap();
        assert_eq!(attrs["ApproximateNumberOfMessages"], "2");

        s.receive_message(&url, ReceiveMessageInput::default())
            .unwrap();
        let attrs = s.get_queue_attributes(&url).unwrap();
        assert_eq!(attrs["ApproximateNumberOfMessages"], "1");
        assert_eq!(attrs["ApproximateNumberOfMessagesNotVisible"], "1");
    }

    // ── Batch operations ──

    #[test]
    fn send_message_batch_success() {
        let s = store();
        let url = s.create_queue("q", QueueAttributes::default()).unwrap();
        let result = s
            .send_message_batch(
                &url,
                vec![
                    SendMessageBatchEntry {
                        id: "1".into(),
                        message_body: "a".into(),
                        delay_seconds: None,
                        message_attributes: HashMap::new(),
                    },
                    SendMessageBatchEntry {
                        id: "2".into(),
                        message_body: "b".into(),
                        delay_seconds: None,
                        message_attributes: HashMap::new(),
                    },
                ],
            )
            .unwrap();
        assert_eq!(result.successful.len(), 2);
        assert!(result.failed.is_empty());
    }

    #[test]
    fn send_message_batch_empty_errors() {
        let s = store();
        let url = s.create_queue("q", QueueAttributes::default()).unwrap();
        assert_eq!(
            s.send_message_batch(&url, vec![]),
            Err(SqsError::EmptyBatchRequest)
        );
    }

    #[test]
    fn send_message_batch_too_many_errors() {
        let s = store();
        let url = s.create_queue("q", QueueAttributes::default()).unwrap();
        let entries: Vec<_> = (0..11)
            .map(|i| SendMessageBatchEntry {
                id: i.to_string(),
                message_body: "x".into(),
                delay_seconds: None,
                message_attributes: HashMap::new(),
            })
            .collect();
        assert_eq!(
            s.send_message_batch(&url, entries),
            Err(SqsError::TooManyEntriesInBatchRequest)
        );
    }

    #[test]
    fn send_message_batch_duplicate_ids_errors() {
        let s = store();
        let url = s.create_queue("q", QueueAttributes::default()).unwrap();
        assert_eq!(
            s.send_message_batch(
                &url,
                vec![
                    SendMessageBatchEntry {
                        id: "1".into(),
                        message_body: "a".into(),
                        delay_seconds: None,
                        message_attributes: HashMap::new(),
                    },
                    SendMessageBatchEntry {
                        id: "1".into(),
                        message_body: "b".into(),
                        delay_seconds: None,
                        message_attributes: HashMap::new(),
                    },
                ],
            ),
            Err(SqsError::BatchEntryIdsNotDistinct)
        );
    }

    #[test]
    fn delete_message_batch_success() {
        let s = store();
        let url = s.create_queue("q", QueueAttributes::default()).unwrap();
        s.send_message(&url, send("a")).unwrap();
        s.send_message(&url, send("b")).unwrap();
        let msgs = s
            .receive_message(
                &url,
                ReceiveMessageInput {
                    max_number_of_messages: 2,
                    ..Default::default()
                },
            )
            .unwrap();

        let result = s
            .delete_message_batch(
                &url,
                vec![
                    DeleteMessageBatchEntry {
                        id: "1".into(),
                        receipt_handle: msgs[0].receipt_handle.clone(),
                    },
                    DeleteMessageBatchEntry {
                        id: "2".into(),
                        receipt_handle: msgs[1].receipt_handle.clone(),
                    },
                ],
            )
            .unwrap();
        assert_eq!(result.successful.len(), 2);
        assert!(result.failed.is_empty());
    }

    #[test]
    fn delete_message_batch_partial_failure() {
        let s = store();
        let url = s.create_queue("q", QueueAttributes::default()).unwrap();
        s.send_message(&url, send("a")).unwrap();
        let msgs = s
            .receive_message(&url, ReceiveMessageInput::default())
            .unwrap();

        let result = s
            .delete_message_batch(
                &url,
                vec![
                    DeleteMessageBatchEntry {
                        id: "1".into(),
                        receipt_handle: msgs[0].receipt_handle.clone(),
                    },
                    DeleteMessageBatchEntry {
                        id: "2".into(),
                        receipt_handle: "invalid-handle".into(),
                    },
                ],
            )
            .unwrap();
        assert_eq!(result.successful.len(), 1);
        assert_eq!(result.failed.len(), 1);
    }
}
