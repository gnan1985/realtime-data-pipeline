import base64
import datetime as dt
import json
import os
import re
import time
import uuid
from typing import Any

import boto3

WORKGROUP_NAME = os.environ["REDSHIFT_WORKGROUP_NAME"]
DATABASE = os.environ["REDSHIFT_DATABASE"]
TABLE_NAME = os.environ["REDSHIFT_TABLE"]

redshift_data = boto3.client("redshift-data")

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


def _sql_str(value: str) -> str:
    """Escape a string value for safe inclusion in a SQL literal."""
    return str(value).replace("'", "''")


def _wait_for_statement(statement_id: str, timeout: int = 25) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        resp = redshift_data.describe_statement(Id=statement_id)
        status = resp["Status"]
        if status == "FINISHED":
            return
        if status in ("FAILED", "ABORTED"):
            raise RuntimeError(f"Redshift statement {statement_id} {status}: {resp.get('Error')}")
        time.sleep(0.5)
    raise TimeoutError(f"Redshift statement {statement_id} did not finish in {timeout}s")


def _ensure_table() -> None:
    sql = f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
        post_id                 VARCHAR(36)  NOT NULL,
        user_id                 VARCHAR(64),
        source                  VARCHAR(32),
        text                    VARCHAR(1024),
        sentiment               VARCHAR(16),
        sentiment_score         INT,
        event_timestamp         VARCHAR(64),
        ingested_at             VARCHAR(64),
        kinesis_partition_key   VARCHAR(256),
        kinesis_sequence_number VARCHAR(256)
    )
    """
    resp = redshift_data.execute_statement(
        WorkgroupName=WORKGROUP_NAME,
        Database=DATABASE,
        Sql=sql,
    )
    _wait_for_statement(resp["Id"])


# Create the destination table once per cold start (idempotent)
_ensure_table()


def lambda_handler(event: dict[str, Any], _context: Any) -> dict[str, Any]:
    failures: list[dict[str, str]] = []
    items: list[dict[str, Any]] = []

    for record in event.get("Records", []):
        try:
            decoded = _decode_record(record)
            items.append(_normalize_event(decoded, record))
        except Exception:
            # Partial batch response tells Lambda exactly which records should be retried.
            failures.append({"itemIdentifier": record.get("eventID", "unknown")})

    if items:
        rows = ", ".join(
            f"('{_sql_str(i['post_id'])}', '{_sql_str(i['user_id'])}', "
            f"'{_sql_str(i['source'])}', '{_sql_str(i['text'])}', "
            f"'{_sql_str(i['sentiment'])}', {int(i['sentiment_score'])}, "
            f"'{_sql_str(i['event_timestamp'])}', '{_sql_str(i['ingested_at'])}', "
            f"'{_sql_str(i['kinesis_partition_key'])}', "
            f"'{_sql_str(i['kinesis_sequence_number'])}')"
            for i in items
        )
        sql = (
            f"INSERT INTO {TABLE_NAME} "
            "(post_id, user_id, source, text, sentiment, sentiment_score, "
            "event_timestamp, ingested_at, kinesis_partition_key, kinesis_sequence_number) "
            f"VALUES {rows}"
        )
        resp = redshift_data.execute_statement(
            WorkgroupName=WORKGROUP_NAME,
            Database=DATABASE,
            Sql=sql,
        )
        _wait_for_statement(resp["Id"])

    return {
        "statusCode": 200,
        "processed": len(items),
        "batchItemFailures": failures,
    }
