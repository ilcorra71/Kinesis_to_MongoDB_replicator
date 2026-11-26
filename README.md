# Kinesis to MongoDB Replicator

A Python change data capture pipeline that applies Amazon Kinesis Data Streams events to MongoDB. The included AWS Lambda function publishes changes from DynamoDB Streams to Kinesis. The replicator runs as a separate, long-running process.

```mermaid
flowchart LR
    D["DynamoDB Streams"] --> L["AWS Lambda"]
    L --> K["Kinesis Data Streams"]
    K --> R["Python replicator"]
    R --> M["MongoDB"]
    R --> C["Local checkpoints"]
```

The replicator starts one reader thread for each Kinesis shard that is open at startup. Readers feed a bounded queue, and a configurable pool of writers groups operations by MongoDB collection and submits unordered bulk writes. The pipeline processes changes as they arrive. Loading items that already exist in DynamoDB requires a separate backfill.

## Repository files

| File | Purpose |
| --- | --- |
| [`dynamodb_stream_logger.py`](dynamodb_stream_logger.py) | Lambda handler that converts DynamoDB Streams records to JSON and publishes them to Kinesis. |
| [`kinesis_replica_to_mongodb.py`](kinesis_replica_to_mongodb.py) | Kinesis consumer, MongoDB bulk writer, and checkpoint manager. |
| [`kinesis_replica_to_mongodb_config.json`](kinesis_replica_to_mongodb_config.json) | Consumer configuration for AWS, MongoDB, event fields, and runtime settings. |
| [`LICENSE`](LICENSE) | Apache License 2.0. |

## Quick start

### 1. Create the stream and deploy the Lambda function

1. Create a Kinesis data stream named `dynamodb_stream_logger` in the Lambda function's AWS Region. To use another name, change `STREAM_NAME` in the Lambda source and `aws.kinesis_stream_name` in the consumer configuration.
2. Enable DynamoDB Streams on each source table with `NEW_IMAGE` or `NEW_AND_OLD_IMAGES`. The handler reads `NewImage` for inserts and updates. [DynamoDB stream view types](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_StreamSpecification.html)
3. Deploy `dynamodb_stream_logger.py` to a supported AWS Lambda Python runtime and set the handler to `dynamodb_stream_logger.lambda_handler`. The function uses Boto3 and its execution role.
4. Grant the execution role permission to read the source DynamoDB streams, write CloudWatch Logs, and call `kinesis:PutRecords` on the destination stream. The AWS-managed `AWSLambdaDynamoDBExecutionRole` provides the stream-read and logging permissions. [AWS managed policy](https://docs.aws.amazon.com/aws-managed-policy/latest/reference/AWSLambdaDynamoDBExecutionRole.html)
5. Add a DynamoDB Streams event source mapping for each source table. Use `TRIM_HORIZON` to start with records still retained in DynamoDB Streams. Start with a batch size of 100 and keep it at or below 500 because the handler makes one `PutRecords` request per invocation. [Event source mapping settings](https://docs.aws.amazon.com/lambda/latest/dg/services-ddb-params.html) · [Kinesis PutRecords](https://docs.aws.amazon.com/kinesis/latest/APIReference/API_PutRecords.html)

### 2. Install the consumer dependencies

On a host that can reach the Kinesis endpoint and MongoDB, use a supported Python 3 release such as Python 3.12.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install boto3 pymongo
```

Grant the consumer's AWS identity `kinesis:DescribeStream`, `kinesis:GetShardIterator`, and `kinesis:GetRecords` on the configured stream. Use a MongoDB user with write access to the target database. [Kinesis IAM actions](https://docs.aws.amazon.com/service-authorization/latest/reference/list_kinesis.html)

### 3. Configure and run the consumer

Keep your runtime configuration private. Use placeholders for credentials and private connection details in any configuration committed to GitHub.

The following example assumes a DynamoDB table named `inventory` with a composite key consisting of `deploymentId` and `antibodyId`. Change the table name and key fields to match your source.

```json
{
  "aws": {
    "region_name": "us-east-1",
    "access_key_id": null,
    "secret_access_key": null,
    "kinesis_stream_name": "dynamodb_stream_logger",
    "initial_iterator_type": "TRIM_HORIZON"
  },
  "mongodb": {
    "uri": "mongodb://localhost:27017",
    "database": "replica",
    "writer_threads": 4,
    "bulk_batch_size": 100,
    "bulk_flush_interval_seconds": 1.0
  },
  "replication": {
    "collection_field": "table",
    "operation_field": "op",
    "document_field": "doc",
    "primary_keys": {
      "inventory": ["deploymentId", "antibodyId"]
    }
  },
  "runtime": {
    "checkpoint_dir": "./kinesis_mongodb_checkpoints",
    "queue_max_size": 10000,
    "log_level": "INFO"
  }
}
```

Keep both AWS credential fields set to JSON `null` to use Boto3's default credential chain, such as a workload role or a local AWS profile. When supplying explicit temporary credentials in a private configuration file, include `aws.session_token`. Replace the MongoDB URI with the connection string for your deployment. [Boto3 credentials](https://docs.aws.amazon.com/boto3/latest/guide/credentials.html)

| Setting | Behavior |
| --- | --- |
| `replication.primary_keys` | Maps each target collection to one field name or an array of field names. The consumer uses these fields to build the match filter for both upserts and deletes. |
| `replication.collection_mappings` | The current consumer ignores this setting. With the included Lambda, DynamoDB table names become MongoDB collection names directly. Key the `primary_keys` configuration by those names. |
| `replication.allow_payload_as_document` | Uses the whole event as the document when no document field contains an object. Leave this off for the included Lambda's event format. |
| `aws.initial_iterator_type` | `TRIM_HORIZON` starts with the oldest retained record in each open shard. `LATEST` waits for newly arriving records. A saved checkpoint takes precedence. |
| `aws.get_records_limit`, `aws.polling_interval_seconds` | Control the maximum records requested per read and the pause after an empty read. |
| `mongodb.writer_threads`, `mongodb.bulk_batch_size`, `mongodb.bulk_flush_interval_seconds` | Control writer concurrency and when each writer flushes its pending operations. |
| `runtime.checkpoint_dir`, `runtime.queue_max_size`, `runtime.log_level` | Control checkpoint storage, the queue capacity between readers and writers, and logging verbosity. |

Create an index on the configured key fields in each target collection. Use a unique index where compatible with the target collection's sharding configuration to enforce one document per source key. The consumer leaves index creation to the database operator.

Save the private configuration as `config.local.json` and start the replicator.

```bash
python kinesis_replica_to_mongodb.py --config config.local.json
```

With no `--config` argument, the script reads `kinesis_replica_to_mongodb_config.json` from the working directory. The consumer pings MongoDB before starting the Kinesis readers. To verify the pipeline, insert a test item into the configured DynamoDB table, check for the corresponding MongoDB document, then update a field and verify that the replacement arrives.

## Event format and MongoDB writes

The Lambda extracts the table name from the source ARN and publishes one JSON object per change. It uses `table#<id>` as the Kinesis partition key. The top-level `_id` is a scalar for a single-field DynamoDB key and an object for a composite key. The Lambda also includes the DynamoDB sequence number (`seq`) and approximate creation time (`ts`). The consumer uses Kinesis sequence numbers for checkpoints.

Example record published by the Lambda for an insert:

```json
{
  "table": "inventory",
  "_id": {"deploymentId": 7, "antibodyId": 42},
  "seq": "100001",
  "ts": 1760000000,
  "op": "INSERT",
  "doc": {"deploymentId": 7, "antibodyId": 42, "status": "active"}
}
```

| Event operation | MongoDB action |
| --- | --- |
| `INSERT`, `MODIFY`, `UPDATE`, `UPSERT`, `I`, `U` | Replace the entire matching document with `doc`, or insert it if the key filter finds no match. |
| `REMOVE`, `DELETE`, `D` | Delete one document matching the key fields in `doc`. |
| Operation omitted | Apply an upsert. |

For inserts and updates, the consumer builds the match filter from fields inside `doc`. The top-level event `_id` is separate from MongoDB's document `_id`. A custom Kinesis producer can also use the consumer's default field names, `collection`, `operation`, and `document`, by omitting the three field overrides from the configuration.

### Enable deletes from DynamoDB Streams

The bundled Lambda emits `REMOVE` with a top-level `_id` and no `doc`. With the configuration above, the consumer logs and skips that event. To enable deletes, add the already decoded DynamoDB `Keys` as `doc` in the `REMOVE` branch of `build_payload()` before deploying the Lambda:

```python
elif event_name == "REMOVE":
    return {**base, "op": "REMOVE", "doc": keys}
```

With this change, the matching delete payload looks like this:

```json
{
  "table": "inventory",
  "op": "REMOVE",
  "doc": {"deploymentId": 7, "antibodyId": 42}
}
```

After deploying the change, delete the test item in DynamoDB and verify that its MongoDB document disappears.

## Checkpoints and delivery limitations

- Each writer updates one local JSON checkpoint per stream and shard after its batch's MongoDB writes succeed. On restart, the consumer requests records after the stored Kinesis sequence number. Keep the checkpoint directory on writable, persistent storage.
- Delivery is best effort. Concurrent writers and unordered bulk writes can apply changes out of order, including changes to the same item. Writers can also advance a checkpoint past unfinished work or overwrite it with an older position. A restart can therefore skip or replay records. [PyMongo bulk writes](https://www.mongodb.com/docs/languages/python/pymongo-driver/current/crud/bulk-write/) · [Kinesis PutRecords](https://docs.aws.amazon.com/kinesis/latest/APIReference/API_PutRecords.html)
- A MongoDB bulk-write error can leave some writes applied. The error exits the writer, and the queue may block shutdown. The process attempts to drain the queue on `SIGINT` or `SIGTERM`.
- Shard discovery runs once at startup and includes only open shards. The consumer does not follow shard splits or merges while running. Unread data in closed shards is outside the startup scan.
- The Lambda logs per-record Kinesis publish failures and returns normally, so those failed records are not retried by the handler. The consumer logs and skips invalid events, including malformed JSON, missing key fields, and unknown operations.
- The Lambda converts integral DynamoDB numbers to Python integers and fractional numbers to floats, which can lose precision. DynamoDB set and binary attributes require additional conversion before JSON serialization. The Lambda logs complete incoming events, which may contain item data.

## License

Licensed under the [Apache License 2.0](LICENSE).
