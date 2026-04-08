# Usage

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

queue = sqs.create_queue(QueueName="my-queue")
sqs.send_message(QueueUrl=queue["QueueUrl"], MessageBody="hello")
resp = sqs.receive_message(QueueUrl=queue["QueueUrl"])
print(resp["Messages"][0]["Body"])
```

## Configuration

| Variable | Default | Description |
|----------|---------|-------------|
| `AWRUST_SQS_LISTEN_ADDR` | `[::]:4567` | Listen address |
| `AWRUST_SQS_ACCOUNT_ID` | `000000000000` | AWS account ID used in queue URLs |
| `AWRUST_LOG` | `info` | Log level filter (tracing syntax) |

## Health check

```bash
curl http://localhost:4567/health
```

```json
{"status": "ok"}
```

## Queue operations

### CreateQueue

```bash
aws sqs create-queue \
  --endpoint-url http://localhost:4567 \
  --queue-name my-queue
```

With attributes:

```bash
aws sqs create-queue \
  --endpoint-url http://localhost:4567 \
  --queue-name my-queue \
  --attributes VisibilityTimeout=60,DelaySeconds=5
```

Creating an existing queue with the same attributes returns the existing queue URL. Creating with different attributes returns an error.

### DeleteQueue

```bash
aws sqs delete-queue \
  --endpoint-url http://localhost:4567 \
  --queue-url http://localhost:4567/000000000000/my-queue
```

### ListQueues

```bash
aws sqs list-queues \
  --endpoint-url http://localhost:4567
```

With prefix filter:

```bash
aws sqs list-queues \
  --endpoint-url http://localhost:4567 \
  --queue-name-prefix my-
```

### GetQueueUrl

```bash
aws sqs get-queue-url \
  --endpoint-url http://localhost:4567 \
  --queue-name my-queue
```

### GetQueueAttributes

```bash
aws sqs get-queue-attributes \
  --endpoint-url http://localhost:4567 \
  --queue-url http://localhost:4567/000000000000/my-queue \
  --attribute-names All
```

### SetQueueAttributes

```bash
aws sqs set-queue-attributes \
  --endpoint-url http://localhost:4567 \
  --queue-url http://localhost:4567/000000000000/my-queue \
  --attributes VisibilityTimeout=60
```

### PurgeQueue

```bash
aws sqs purge-queue \
  --endpoint-url http://localhost:4567 \
  --queue-url http://localhost:4567/000000000000/my-queue
```

## Message operations

### SendMessage

```bash
aws sqs send-message \
  --endpoint-url http://localhost:4567 \
  --queue-url http://localhost:4567/000000000000/my-queue \
  --message-body "hello world"
```

With delay:

```bash
aws sqs send-message \
  --endpoint-url http://localhost:4567 \
  --queue-url http://localhost:4567/000000000000/my-queue \
  --message-body "delayed" \
  --delay-seconds 10
```

With message attributes:

```bash
aws sqs send-message \
  --endpoint-url http://localhost:4567 \
  --queue-url http://localhost:4567/000000000000/my-queue \
  --message-body "typed" \
  --message-attributes '{"env":{"DataType":"String","StringValue":"staging"}}'
```

### SendMessageBatch

```bash
aws sqs send-message-batch \
  --endpoint-url http://localhost:4567 \
  --queue-url http://localhost:4567/000000000000/my-queue \
  --entries '[{"Id":"1","MessageBody":"first"},{"Id":"2","MessageBody":"second"}]'
```

### ReceiveMessage

```bash
aws sqs receive-message \
  --endpoint-url http://localhost:4567 \
  --queue-url http://localhost:4567/000000000000/my-queue
```

With options:

```bash
aws sqs receive-message \
  --endpoint-url http://localhost:4567 \
  --queue-url http://localhost:4567/000000000000/my-queue \
  --max-number-of-messages 5 \
  --visibility-timeout 60 \
  --wait-time-seconds 10
```

### DeleteMessage

```bash
aws sqs delete-message \
  --endpoint-url http://localhost:4567 \
  --queue-url http://localhost:4567/000000000000/my-queue \
  --receipt-handle "RECEIPT_HANDLE"
```

### DeleteMessageBatch

```bash
aws sqs delete-message-batch \
  --endpoint-url http://localhost:4567 \
  --queue-url http://localhost:4567/000000000000/my-queue \
  --entries '[{"Id":"1","ReceiptHandle":"HANDLE_1"},{"Id":"2","ReceiptHandle":"HANDLE_2"}]'
```

### ChangeMessageVisibility

```bash
aws sqs change-message-visibility \
  --endpoint-url http://localhost:4567 \
  --queue-url http://localhost:4567/000000000000/my-queue \
  --receipt-handle "RECEIPT_HANDLE" \
  --visibility-timeout 120
```

## Error codes

| Code | HTTP | Cause |
|------|------|-------|
| `AWS.SimpleQueueService.NonExistentQueue` | 400 | Queue does not exist |
| `QueueAlreadyExists` | 400 | Queue exists with different attributes |
| `InvalidParameterValue` | 400 | Invalid attribute value |
| `ReceiptHandleIsInvalid` | 404 | Receipt handle not found or expired |
| `EmptyBatchRequest` | 400 | Batch has no entries |
| `TooManyEntriesInBatchRequest` | 400 | Batch exceeds 10 entries |
| `BatchEntryIdsNotDistinct` | 400 | Duplicate IDs in batch |

## Facade integration

When running inside the [awrust](https://github.com/awrust/awrust) facade, SQS is available on the shared port (default `4566`). The facade routes requests by inspecting the SigV4 credential scope:

```bash
aws sqs create-queue \
  --endpoint-url http://localhost:4566 \
  --queue-name my-queue
```
