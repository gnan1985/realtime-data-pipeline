# Real-Time Data Pipeline on AWS

This project implements a tier-one event-driven architecture:

- Producer script simulates a social media feed and pushes JSON events to Kinesis.
- Amazon Kinesis Data Streams ingests high-velocity events.
- AWS Lambda consumes Kinesis records in near real time, performs lightweight sentiment analysis, and normalizes payloads.
- Amazon DynamoDB stores processed records for low-latency querying by applications or dashboards.

## Architecture

`Producer -> Kinesis Data Stream -> Lambda Stream Processor -> DynamoDB`

## Project Structure

```text
.
├── lambda_processor/
│   ├── app.py
│   └── requirements.txt
├── producer/
│   ├── producer.py
│   └── requirements.txt
├── template.yaml
└── README.md
```

## Prerequisites

- AWS account with permissions for Kinesis, Lambda, DynamoDB, IAM, and CloudFormation.
- AWS CLI configured (`aws configure`).
- An S3 bucket for CloudFormation packaging artifacts.
- Python 3.11+ for local producer execution.

## Deploy Infrastructure (AWS CLI Only)

Use this flow if you do not have SAM CLI installed.

From project root:

```bash
export STACK_NAME=realtime-feed-pipeline
export REGION=us-east-2
export ARTIFACT_BUCKET=<your-artifact-bucket-name>

aws cloudformation package \
  --template-file template.yaml \
  --s3-bucket "$ARTIFACT_BUCKET" \
  --output-template-file packaged.yaml \
  --region "$REGION"

aws cloudformation deploy \
  --template-file packaged.yaml \
  --stack-name "$STACK_NAME" \
  --capabilities CAPABILITY_IAM \
  --parameter-overrides ProjectName=realtime-feed \
  --region "$REGION"
```

After deployment, capture outputs:

```bash
aws cloudformation describe-stacks \
  --stack-name "$STACK_NAME" \
  --query "Stacks[0].Outputs" \
  --region "$REGION" \
  --output table
```

## Optional: Deploy with SAM CLI

If you install SAM CLI later, this also works:

```bash
sam build
sam deploy --guided
```

## Run the Producer

Create and activate a virtual environment, then install dependencies:

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r producer/requirements.txt
```

Run the event producer:

```bash
python producer/producer.py \
  --stream-name <KinesisStreamName-from-stack-output> \
  --region us-east-1 \
  --events 200 \
  --delay 0.1
```

## Verify Data in DynamoDB

Fetch sample records:

```bash
aws dynamodb scan \
  --table-name <DynamoDBTableName-from-stack-output> \
  --max-items 10
```

Expected item fields:

- `post_id`
- `user_id`
- `source`
- `text`
- `sentiment`
- `sentiment_score`
- `event_timestamp`
- `ingested_at`
- `kinesis_partition_key`
- `kinesis_sequence_number`

## Extend the Pipeline

- Add Amazon OpenSearch Service for full-text search and analytics.
- Push metrics to Amazon CloudWatch dashboards.
- Replace simple sentiment scoring with Amazon Comprehend.
- Add DLQ handling (SQS) for poison-pill records.
