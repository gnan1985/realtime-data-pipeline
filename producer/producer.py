import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone

import boto3

SOURCES = ["web", "mobile", "api"]
SENTENCES = [
    "Loving the new release, this is awesome and fun!",
    "The app feels broken and terrible today.",
    "Just another regular update from my day.",
    "Great performance improvements, excellent work team!",
    "I hate this bug, it keeps failing in production.",
    "Cool feature drop, amazing UX so far.",
]


def build_event() -> dict:
    return {
        "post_id": str(uuid.uuid4()),
        "user_id": f"user-{random.randint(1000, 9999)}",
        "source": random.choice(SOURCES),
        "text": random.choice(SENTENCES),
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Send simulated social events to Amazon Kinesis")
    parser.add_argument("--stream-name", required=True, help="Target Kinesis stream name")
    parser.add_argument("--region", default="us-east-2", help="AWS region")
    parser.add_argument("--events", type=int, default=100, help="Total events to publish")
    parser.add_argument("--delay", type=float, default=0.2, help="Delay in seconds between events")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    client = boto3.client("kinesis", region_name=args.region)

    print(f"Publishing {args.events} events to stream '{args.stream_name}' in {args.region}")

    for i in range(args.events):
        event = build_event()
        payload = json.dumps(event).encode("utf-8")
        partition_key = event["user_id"]

        client.put_record(StreamName=args.stream_name, Data=payload, PartitionKey=partition_key)

        print(f"[{i + 1}/{args.events}] sent post_id={event['post_id']} partition_key={partition_key}")
        time.sleep(args.delay)

    print("Done.")


if __name__ == "__main__":
    main()
