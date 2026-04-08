# awrust-sqs

Minimal SQS-compatible emulator in Rust. One binary, zero config, fast startup.

## Quick start

```bash
docker run --rm -p 4567:4567 ghcr.io/awrust/awrust-sqs:latest
```

```python
import boto3

sqs = boto3.client(
    "sqs",
    endpoint_url="http://localhost:4567",
    aws_access_key_id="test",
    aws_secret_access_key="test",
    region_name="us-east-1",
)

sqs.create_queue(QueueName="my-queue")
sqs.send_message(QueueUrl="http://localhost:4567/000000000000/my-queue", MessageBody="hello")
resp = sqs.receive_message(QueueUrl="http://localhost:4567/000000000000/my-queue")
print(resp["Messages"][0]["Body"])
```

## AWS CLI

```bash
export AWS_ENDPOINT_URL=http://localhost:4567

aws sqs create-queue --queue-name my-queue
aws sqs send-message --queue-url http://localhost:4567/000000000000/my-queue --message-body "hello"
aws sqs receive-message --queue-url http://localhost:4567/000000000000/my-queue
aws sqs delete-queue --queue-url http://localhost:4567/000000000000/my-queue
```

## Supported operations

| Operation | Status |
|-----------|--------|
| CreateQueue | Available |
| DeleteQueue | Available |
| ListQueues | Available |
| GetQueueUrl | Available |
| GetQueueAttributes | Available |
| SetQueueAttributes | Available |
| PurgeQueue | Available |
| SendMessage | Available |
| SendMessageBatch | Available |
| ReceiveMessage | Available |
| DeleteMessage | Available |
| DeleteMessageBatch | Available |
| ChangeMessageVisibility | Available |
| TagQueue | Planned |
| UntagQueue | Planned |
| ListQueueTags | Planned |
| ListDeadLetterSourceQueues | Planned |

## Docs

- [Usage guide](docs/USAGE.md)
- [Architecture](docs/ARCHITECTURE.md)

## Build & test

```bash
cargo fmt --all --check
cargo clippy -- -D warnings
cargo test --workspace
```

BDD integration tests:

```bash
cd tests/integration
pip install -r requirements.txt
behave
```

## License

MIT
