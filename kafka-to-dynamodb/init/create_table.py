"""Create the DynamoDB Local `events` table if it does not already exist.

Retries until DynamoDB Local is reachable, then creates the table with
`event_id` (String) as the partition key.
"""
import os
import time

import boto3
from botocore.exceptions import ClientError, EndpointConnectionError

ENDPOINT = os.getenv("DYNAMODB_ENDPOINT", "http://dynamodb-local:8000")
REGION = os.getenv("AWS_REGION", "us-east-1")
TABLE_NAME = os.getenv("TABLE_NAME", "events")


def get_client():
    return boto3.client("dynamodb", endpoint_url=ENDPOINT, region_name=REGION)


def wait_for_dynamodb(client, retries: int = 30) -> None:
    for attempt in range(retries):
        try:
            client.list_tables()
            print(f"Connected to DynamoDB Local at {ENDPOINT}", flush=True)
            return
        except (EndpointConnectionError, ClientError) as exc:
            print(f"DynamoDB not ready ({attempt + 1}/{retries}): {exc}", flush=True)
            time.sleep(3)
    raise RuntimeError("DynamoDB Local did not become available in time")


def create_table(client) -> None:
    existing = client.list_tables().get("TableNames", [])
    if TABLE_NAME in existing:
        print(f"Table '{TABLE_NAME}' already exists, skipping.", flush=True)
        return

    print(f"Creating table '{TABLE_NAME}'...", flush=True)
    client.create_table(
        TableName=TABLE_NAME,
        AttributeDefinitions=[{"AttributeName": "event_id", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "event_id", "KeyType": "HASH"}],
        BillingMode="PAY_PER_REQUEST",
    )
    client.get_waiter("table_exists").wait(TableName=TABLE_NAME)
    print(f"Table '{TABLE_NAME}' is ready.", flush=True)


def main() -> None:
    client = get_client()
    wait_for_dynamodb(client)
    create_table(client)


if __name__ == "__main__":
    main()
