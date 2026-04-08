# Architecture

awrust-sqs is a minimal SQS-compatible emulator for local development and testing.

## Goals

- Fast startup, deterministic behavior
- Docker-first distribution
- Core SQS operations for local dev workflows
- Drop-in replacement for AWS SQS in integration tests

## Non-goals

- Full AWS SQS parity
- Production message storage
- IAM or access policy evaluation
- FIFO exactly-once semantics at scale
- Cross-region replication
- Server-side encryption
- Event source mappings (Lambda triggers)

## Design

```
Client → :4567 → Axum router → Action dispatch → Store → XML response
```

### Request flow

1. Client sends SQS `POST` with `Action` query parameter or form body
2. Router extracts the action name and queue URL
3. Action handler executes against the in-memory store
4. XML response is serialized and returned

### Crate structure

```
crates/
├── awrust-sqs-domain/     # Queue and message types, Store trait, in-memory impl
└── awrust-sqs-server/     # HTTP server, action dispatch, XML serialization
```

**awrust-sqs-domain** has zero HTTP dependencies. It defines the `Store` trait and core types, making it testable without a running server.

**awrust-sqs-server** wires HTTP to the domain layer via Axum.

## Store trait

The `Store` trait abstracts queue and message storage:

- Queue lifecycle: create, delete, list, get URL, get/set attributes, purge
- Message lifecycle: send, receive, delete, change visibility
- Batch operations: send batch, delete batch

A single `MemoryStore` implementation backs all operations using concurrent data structures.

## Queue model

Each queue holds:

- Queue URL (derived from listen address, account ID, and queue name)
- Attributes (visibility timeout, delay, max message size, retention period)
- Messages indexed by message ID
- Visibility tracking per in-flight message

Queue URLs follow the pattern `http://{host}/{account_id}/{queue_name}` where account ID defaults to `000000000000`.

## Message lifecycle

```
SendMessage → [delay] → visible → ReceiveMessage → in-flight → DeleteMessage
                                        │
                                        └→ visibility timeout expires → visible again
```

1. **Send**: message enters the queue with optional delay
2. **Receive**: message becomes in-flight with a receipt handle and visibility timeout
3. **Delete**: message is permanently removed using the receipt handle
4. **Visibility timeout**: if not deleted within the timeout, message becomes visible again

Each `ReceiveMessage` call generates a unique receipt handle. Only the most recent receipt handle is valid for deletion.

## Attribute model

| Attribute | Default | Description |
|-----------|---------|-------------|
| `VisibilityTimeout` | `30` | Seconds a message stays in-flight after receive |
| `DelaySeconds` | `0` | Seconds before a new message becomes visible |
| `MaximumMessageSize` | `262144` | Max message body size in bytes (256 KiB) |
| `MessageRetentionPeriod` | `345600` | Seconds to retain undeleted messages (4 days) |
| `ReceiveMessageWaitTimeSeconds` | `0` | Long-poll wait time (0 = short poll) |

Attributes are set at queue creation and can be updated via `SetQueueAttributes`.

## XML protocol

SQS uses an XML-based request/response protocol. Actions arrive as `POST` requests with parameters in the query string or form body. Responses are XML documents with an SQS-specific namespace.

Error responses follow the SQS error format:

```xml
<ErrorResponse>
  <Error>
    <Type>Sender</Type>
    <Code>AWS.SimpleQueueService.NonExistentQueue</Code>
    <Message>The specified queue does not exist.</Message>
  </Error>
  <RequestId>...</RequestId>
</ErrorResponse>
```

## Distribution

- Docker images: `ghcr.io/awrust/awrust-sqs` (linux/amd64, linux/arm64)
- Binary: `awrust-sqs-server` (built via `cargo build --release`)
- Facade integration: spawned as a child process by [`awrust`](https://github.com/awrust/awrust)
