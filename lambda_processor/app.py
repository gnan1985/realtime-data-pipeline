import base64
import datetime as dt
import json
import os
import re
import uuid
from typing import Any

import boto3

TABLE_NAME = os.environ["TABLE_NAME"]
dynamodb = boto3.resource("dynamodb")
table = dynamodb.Table(TABLE_NAME)

POSITIVE_TERMS = {
    "awesome",
    "great",
    "happy",
    "love",
    "excellent",
    "amazing",
    "fun",
    "win",
    "success",
    "cool",
}

NEGATIVE_TERMS = {
    "bad",
    "sad",
    "hate",
    "terrible",
    "awful",
    "angry",
    "bug",
    "down",
    "fail",
    "broken",
}


def _extract_words(text: str) -> list[str]:
    return re.findall(r"[a-zA-Z']+", text.lower())


def _score_sentiment(text: str) -> tuple[str, int]:
    words = _extract_words(text)
    score = sum(1 for w in words if w in POSITIVE_TERMS) - sum(1 for w in words if w in NEGATIVE_TERMS)
    if score > 0:
        return "positive", score
    if score < 0:
        return "negative", score
    return "neutral", 0


def _decode_record(raw_record: dict[str, Any]) -> dict[str, Any]:
    payload_b64 = raw_record["kinesis"]["data"]
    payload = base64.b64decode(payload_b64).decode("utf-8")
    return json.loads(payload)


def _normalize_event(event: dict[str, Any], source_record: dict[str, Any]) -> dict[str, Any]:
    post_id = str(event.get("post_id") or uuid.uuid4())
    text = str(event.get("text", "")).strip()
    user_id = str(event.get("user_id", "anonymous"))
    source = str(event.get("source", "simulator"))
    event_ts = str(event.get("timestamp") or dt.datetime.now(dt.UTC).isoformat())

    label, score = _score_sentiment(text)

    return {
        "post_id": post_id,
        "user_id": user_id,
        "source": source,
        "text": text,
        "sentiment": label,
        "sentiment_score": score,
        "event_timestamp": event_ts,
        "ingested_at": dt.datetime.now(dt.UTC).isoformat(),
        "kinesis_partition_key": source_record["kinesis"].get("partitionKey", "unknown"),
        "kinesis_sequence_number": source_record["kinesis"].get("sequenceNumber", "unknown"),
    }


def lambda_handler(event: dict[str, Any], _context: Any) -> dict[str, Any]:
    failures: list[dict[str, str]] = []
    processed = 0

    for record in event.get("Records", []):
        try:
            decoded = _decode_record(record)
            item = _normalize_event(decoded, record)
            table.put_item(Item=item)
            processed += 1
        except Exception:
            # Partial batch response tells Lambda exactly which records should be retried.
            failures.append({"itemIdentifier": record.get("eventID", "unknown")})

    return {
        "statusCode": 200,
        "processed": processed,
        "batchItemFailures": failures,
    }
