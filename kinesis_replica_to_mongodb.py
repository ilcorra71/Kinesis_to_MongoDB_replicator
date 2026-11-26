#!/usr/bin/env python3
"""
kinesis_replica_to_mongodb.py

Replicates AWS Kinesis events to a MongoDB cluster.

Features:
- One read thread for every Kinesis shard.
- Configurable Pool of threads for writing on MongoDB.
- Persistent Checkpoint file per shard, based on Kinesis sequence_number.
- Upsert for INSERT/MODIFY/UPDATE.
- Delete for REMOVE/DELETE based on the primary key configured for the collection.
- Graceful shutdown with SIGINT/SIGTERM.

Expected Kinesis event format, example:
{
  "collection": "customers",
  "operation": "INSERT",
  "document": {
    "customer_id": 123,
    "name": "Mario Rossi"
  }
}

For REMOVE:
{
  "collection": "customers",
  "operation": "REMOVE",
  "document": {
    "customer_id": 123
  }
}

"""

from __future__ import annotations

import argparse
import base64
import concurrent.futures
import dataclasses
import json
import logging
import os
import queue
import signal
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional

import boto3
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError, BotoCoreError
from pymongo import MongoClient, ReplaceOne, DeleteOne
from pymongo.errors import BulkWriteError, PyMongoError


@dataclasses.dataclass(frozen=True)
class KinesisRecord:
    shard_id: str
    sequence_number: str
    partition_key: str
    approximate_arrival_timestamp: Any
    payload: Dict[str, Any]


class CheckpointStore:
    def __init__(self, directory: str):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self._locks: Dict[str, threading.Lock] = {}
        self._global_lock = threading.Lock()

    def _path(self, stream_name: str, shard_id: str) -> Path:
        safe_stream = stream_name.replace("/", "_").replace("\\", "_")
        safe_shard = shard_id.replace("/", "_").replace("\\", "_")
        return self.directory / f"{safe_stream}_{safe_shard}.json"

    def _lock_for(self, shard_id: str) -> threading.Lock:
        with self._global_lock:
            if shard_id not in self._locks:
                self._locks[shard_id] = threading.Lock()
            return self._locks[shard_id]

    def read(self, stream_name: str, shard_id: str) -> Optional[str]:
        path = self._path(stream_name, shard_id)
        if not path.exists():
            return None
        with self._lock_for(shard_id):
            try:
                with path.open("r", encoding="utf-8") as f:
                    data = json.load(f)
                return data.get("sequence_number")
            except Exception:
                logging.exception("Impossible reading checkpoint %s", path)
                return None

    def write(self, stream_name: str, shard_id: str, sequence_number: str) -> None:
        path = self._path(stream_name, shard_id)
        tmp_fd, tmp_name = tempfile.mkstemp(
            prefix=path.name + ".",
            suffix=".tmp",
            dir=str(self.directory),
            text=True,
        )
        payload = {
            "stream_name": stream_name,
            "shard_id": shard_id,
            "sequence_number": sequence_number,
            "updated_at_epoch": time.time(),
        }

        with self._lock_for(shard_id):
            try:
                with os.fdopen(tmp_fd, "w", encoding="utf-8") as f:
                    json.dump(payload, f, indent=2, sort_keys=True)
                    f.write("\n")
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(tmp_name, path)
            finally:
                if os.path.exists(tmp_name):
                    os.unlink(tmp_name)


class Replica:
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.stop_event = threading.Event()
        self.record_queue: queue.Queue[KinesisRecord] = queue.Queue(
            maxsize=int(config["runtime"].get("queue_max_size", 10000))
        )

        self.stream_name = config["aws"]["kinesis_stream_name"]
        self.checkpoints = CheckpointStore(config["runtime"]["checkpoint_dir"])

        aws_cfg = config["aws"]
        session = boto3.Session(
            aws_access_key_id=aws_cfg["access_key_id"],
            aws_secret_access_key=aws_cfg["secret_access_key"],
            aws_session_token=aws_cfg.get("session_token") or None,
            region_name=aws_cfg["region_name"],
        )
        self.kinesis = session.client(
            "kinesis",
            config=BotoConfig(
                retries={
                    "max_attempts": int(aws_cfg.get("max_retry_attempts", 10)),
                    "mode": aws_cfg.get("retry_mode", "standard"),
                }
            ),
        )

        mongo_cfg = config["mongodb"]
        self.mongo = MongoClient(
            mongo_cfg["uri"],
            appname=mongo_cfg.get("appname", "kinesis-replica-to-mongodb"),
            serverSelectionTimeoutMS=int(mongo_cfg.get("server_selection_timeout_ms", 10000)),
            connectTimeoutMS=int(mongo_cfg.get("connect_timeout_ms", 10000)),
            socketTimeoutMS=int(mongo_cfg.get("socket_timeout_ms", 30000)),
            retryWrites=bool(mongo_cfg.get("retry_writes", True)),
        )
        self.db = self.mongo[mongo_cfg["database"]]

        self.primary_keys = config["replication"]["primary_keys"]
        self.collection_field = config["replication"].get("collection_field", "collection")
        self.operation_field = config["replication"].get("operation_field", "operation")
        self.document_field = config["replication"].get("document_field", "document")

        self.batch_size = int(config["mongodb"].get("bulk_batch_size", 100))
        self.flush_interval_seconds = float(config["mongodb"].get("bulk_flush_interval_seconds", 1.0))

    def list_open_shards(self) -> List[str]:
        shard_ids: List[str] = []
        kwargs = {"StreamName": self.stream_name}

        while True:
            response = self.kinesis.describe_stream(**kwargs)
            for shard in response["StreamDescription"]["Shards"]:
                # Closed Shards have EndingSequenceNumber; usually they are not needed for live replication.
                if "EndingSequenceNumber" not in shard.get("SequenceNumberRange", {}):
                    shard_ids.append(shard["ShardId"])

            if not response["StreamDescription"].get("HasMoreShards"):
                break
            kwargs["ExclusiveStartShardId"] = response["StreamDescription"]["Shards"][-1]["ShardId"]

        return shard_ids

    def get_iterator_for_shard(self, shard_id: str) -> str:
        last_sequence = self.checkpoints.read(self.stream_name, shard_id)
        if last_sequence:
            logging.info(
                "Shard %s: starting from sequence_number %s",
                shard_id,
                last_sequence,
            )
            response = self.kinesis.get_shard_iterator(
                StreamName=self.stream_name,
                ShardId=shard_id,
                ShardIteratorType="AFTER_SEQUENCE_NUMBER",
                StartingSequenceNumber=last_sequence,
            )
        else:
            iterator_type = self.config["aws"].get("initial_iterator_type", "TRIM_HORIZON")
            logging.info("Shard %s: nessun checkpoint, iterator type %s", shard_id, iterator_type)
            response = self.kinesis.get_shard_iterator(
                StreamName=self.stream_name,
                ShardId=shard_id,
                ShardIteratorType=iterator_type,
            )
        return response["ShardIterator"]

    def decode_record(self, raw_record: Dict[str, Any], shard_id: str) -> KinesisRecord:
        data = raw_record["Data"]
        if isinstance(data, bytes):
            raw_payload = data.decode("utf-8")
        else:
            raw_payload = base64.b64decode(data).decode("utf-8")

        payload = json.loads(raw_payload)
        if not isinstance(payload, dict):
            raise ValueError("Payload Kinesis non JSON object")

        return KinesisRecord(
            shard_id=shard_id,
            sequence_number=raw_record["SequenceNumber"],
            partition_key=raw_record.get("PartitionKey", ""),
            approximate_arrival_timestamp=raw_record.get("ApproximateArrivalTimestamp"),
            payload=payload,
        )

    def read_shard_loop(self, shard_id: str) -> None:
        iterator = self.get_iterator_for_shard(shard_id)
        polling_seconds = float(self.config["aws"].get("polling_interval_seconds", 0.2))
        get_limit = int(self.config["aws"].get("get_records_limit", 1000))

        while not self.stop_event.is_set():
            try:
                response = self.kinesis.get_records(
                    ShardIterator=iterator,
                    Limit=get_limit,
                )
                iterator = response.get("NextShardIterator")
                if not iterator:
                    logging.warning("Shard %s: iterator finished", shard_id)
                    return

                records = response.get("Records", [])
                for raw_record in records:
                    if self.stop_event.is_set():
                        break
                    try:
                        record = self.decode_record(raw_record, shard_id)
                    except Exception:
                        logging.exception("Shard %s: record cannot be decoded, skipped", shard_id)
                        continue
                    self.record_queue.put(record)

                if not records:
                    time.sleep(polling_seconds)

            except ClientError as exc:
                code = exc.response.get("Error", {}).get("Code")
                logging.warning("Shard %s: error AWS %s, retry", shard_id, code)
                time.sleep(2.0)
                if code in {"ExpiredIteratorException", "ResourceNotFoundException"}:
                    iterator = self.get_iterator_for_shard(shard_id)
            except (BotoCoreError, Exception):
                logging.exception("Shard %s: read error, retry", shard_id)
                time.sleep(2.0)

    def extract_collection(self, payload: Dict[str, Any]) -> str:
        for key in [self.collection_field, "collection_name", "table", "table_name"]:
            value = payload.get(key)
            if value:
                return str(value)
        raise ValueError("Collection not found in the payload")

    def extract_operation(self, payload: Dict[str, Any]) -> str:
        for key in [self.operation_field, "op", "eventName"]:
            value = payload.get(key)
            if value:
                return str(value).upper()
        return "UPSERT"

    def extract_document(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        for key in [self.document_field, "image", "data", "fullDocument"]:
            value = payload.get(key)
            if isinstance(value, dict):
                return value
        # If the event is already the document, do explicit fallback.
        if self.config["replication"].get("allow_payload_as_document", False):
            return payload
        raise ValueError("Document not found in the payload")

    def build_pk_filter(self, collection_name: str, document: Dict[str, Any]) -> Dict[str, Any]:
        pk_fields = self.primary_keys.get(collection_name)
        if not pk_fields:
            raise ValueError(f"Primary key not configured for collection {collection_name!r}")
        if isinstance(pk_fields, str):
            pk_fields = [pk_fields]

        missing = [field for field in pk_fields if field not in document]
        if missing:
            raise ValueError(
                f"Collection {collection_name!r}: primary key missing in document: {missing}"
            )
        return {field: document[field] for field in pk_fields}

    def record_to_mongo_op(self, record: KinesisRecord):
        payload = record.payload
        collection_name = self.extract_collection(payload)
        operation = self.extract_operation(payload)
        document = self.extract_document(payload)
        pk_filter = self.build_pk_filter(collection_name, document)

        if operation in {"REMOVE", "DELETE", "D"}:
            mongo_op = DeleteOne(pk_filter)
        elif operation in {"INSERT", "MODIFY", "UPDATE", "UPSERT", "I", "U"}:
            # replace_one qith upsert overwrites the entire image of the document.
            mongo_op = ReplaceOne(pk_filter, document, upsert=True)
        else:
            raise ValueError(f"Operation not supported: {operation!r}")

        return collection_name, mongo_op

    def writer_loop(self, writer_id: int) -> None:
        pending_by_collection: Dict[str, List[Any]] = {}
        pending_records: List[KinesisRecord] = []
        last_flush = time.monotonic()

        while not self.stop_event.is_set() or not self.record_queue.empty():
            timeout = max(0.1, self.flush_interval_seconds)
            try:
                record = self.record_queue.get(timeout=timeout)
            except queue.Empty:
                record = None

            if record is not None:
                try:
                    collection_name, mongo_op = self.record_to_mongo_op(record)
                    pending_by_collection.setdefault(collection_name, []).append(mongo_op)
                    pending_records.append(record)
                except Exception:
                    logging.exception(
                        "Writer %s: record cannot be applied, shard=%s sequence=%s",
                        writer_id,
                        record.shard_id,
                        record.sequence_number,
                    )
                    self.record_queue.task_done()
                    continue

            should_flush = (
                sum(len(v) for v in pending_by_collection.values()) >= self.batch_size
                or (pending_by_collection and time.monotonic() - last_flush >= self.flush_interval_seconds)
                or (record is None and pending_by_collection)
            )

            if should_flush:
                self.flush_batch(writer_id, pending_by_collection, pending_records)
                for _ in pending_records:
                    self.record_queue.task_done()
                pending_by_collection = {}
                pending_records = []
                last_flush = time.monotonic()

        if pending_by_collection:
            self.flush_batch(writer_id, pending_by_collection, pending_records)
            for _ in pending_records:
                self.record_queue.task_done()

    def flush_batch(
        self,
        writer_id: int,
        pending_by_collection: Dict[str, List[Any]],
        pending_records: List[KinesisRecord],
    ) -> None:
        # First apply on MongoDB. Then update checkpoint on success.
        try:
            for collection_name, operations in pending_by_collection.items():
                if not operations:
                    continue
                self.db[collection_name].bulk_write(operations, ordered=False)
        except BulkWriteError:
            logging.exception("Writer %s: BulkWriteError, batch will be retried", writer_id)
            time.sleep(1.0)
            raise
        except PyMongoError:
            logging.exception("Writer %s: error MongoDB, batch will be retried", writer_id)
            time.sleep(1.0)
            raise

        latest_by_shard: Dict[str, str] = {}
        for record in pending_records:
            latest_by_shard[record.shard_id] = record.sequence_number

        for shard_id, sequence_number in latest_by_shard.items():
            self.checkpoints.write(self.stream_name, shard_id, sequence_number)

        logging.info(
            "Writer %s: applied %s events on %s collection",
            writer_id,
            len(pending_records),
            len(pending_by_collection),
        )

    def install_signal_handlers(self) -> None:
        def handler(signum, frame):
            logging.warning("Received signal %s: shutdown in progress", signum)
            self.stop_event.set()

        signal.signal(signal.SIGINT, handler)
        signal.signal(signal.SIGTERM, handler)

    def run(self) -> None:
        self.install_signal_handlers()

        # Check MongoDB connectivity.
        self.mongo.admin.command("ping")

        shards = self.list_open_shards()
        if not shards:
            raise RuntimeError(f"No open shard found on stream {self.stream_name}")

        logging.info("Found %s open shards: %s", len(shards), ", ".join(shards))

        writer_threads = int(self.config["mongodb"].get("writer_threads", 4))

        with concurrent.futures.ThreadPoolExecutor(max_workers=len(shards) + writer_threads) as executor:
            futures = []

            for shard_id in shards:
                futures.append(executor.submit(self.read_shard_loop, shard_id))

            for writer_id in range(writer_threads):
                futures.append(executor.submit(self.writer_loop, writer_id))

            while not self.stop_event.is_set():
                for fut in futures:
                    if fut.done():
                        exc = fut.exception()
                        if exc:
                            logging.exception("Thread terminated with error: %s", exc)
                            self.stop_event.set()
                            break
                time.sleep(1.0)

            self.record_queue.join()

        self.mongo.close()


def load_config(path: str) -> Dict[str, Any]:
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def setup_logging(config: Dict[str, Any]) -> None:
    level_name = config.get("runtime", {}).get("log_level", "INFO").upper()
    logging.basicConfig(
        level=getattr(logging, level_name, logging.INFO),
        format="%(asctime)s %(levelname)s %(threadName)s %(message)s",
    )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--config",
        default="kinesis_replica_to_mongodb_config.json",
        help="Configuration JSON file path",
    )
    args = parser.parse_args()

    config = load_config(args.config)
    setup_logging(config)

    replica = Replica(config)
    replica.run()
    return 0


if __name__ == "__main__":
    sys.exit(main())

