"""Create MongoDB credentials and metadata entries for an IngestIQ AWS job."""

import argparse
import json
import os


def parse_args():
    parser = argparse.ArgumentParser(description="Configure MongoDB source for IngestIQ")
    parser.add_argument("--region", default="ap-south-1")
    parser.add_argument("--database-name", required=True)
    parser.add_argument("--source-database", required=True)
    parser.add_argument("--collection", required=True)
    parser.add_argument("--secret-name", default="mongodb-credentials")
    parser.add_argument("--frequency", default="daily")
    parser.add_argument("--load-type", choices=["full_load", "cdc_load"], default="full_load")
    parser.add_argument("--incremental-field")
    parser.add_argument("--incremental-offset-days", type=int, default=0)
    parser.add_argument("--prefix")
    parser.add_argument("--mongo-uri-env", default="MONGO_URI")
    parser.add_argument("--mongo-host")
    parser.add_argument("--mongo-port", type=int, default=27017)
    parser.add_argument("--mongo-username-env", default="MONGO_USERNAME")
    parser.add_argument("--mongo-password-env", default="MONGO_PASSWORD")
    parser.add_argument("--auth-source", default="admin")
    return parser.parse_args()


def build_secret_payload(args):
    mongo_uri = os.getenv(args.mongo_uri_env)
    if mongo_uri:
        return {"uri": mongo_uri}

    if not args.mongo_host:
        raise ValueError(
            f"Set {args.mongo_uri_env} or provide --mongo-host"
        )

    username = os.getenv(args.mongo_username_env)
    password = os.getenv(args.mongo_password_env)
    if not username or not password:
        raise ValueError(
            f"Set {args.mongo_username_env} and {args.mongo_password_env}"
        )

    return {
        "host": args.mongo_host,
        "port": args.mongo_port,
        "username": username,
        "password": password,
        "auth_source": args.auth_source,
    }


def create_or_update_secret(secrets_client, secret_name, payload):
    try:
        secrets_client.describe_secret(SecretId=secret_name)
        response = secrets_client.put_secret_value(
            SecretId=secret_name,
            SecretString=json.dumps(payload),
        )
        action = "updated"
    except secrets_client.exceptions.ResourceNotFoundException:
        response = secrets_client.create_secret(
            Name=secret_name,
            SecretString=json.dumps(payload),
        )
        action = "created"

    print(f"AWS secret {secret_name} {action}: {response['ARN']}")


def configure_metadata(dynamodb, args):
    load_type_table = dynamodb.Table("TABLE_LOAD_TYPE")
    runtime_table = dynamodb.Table("TABLE_RUN_TIME_METADATA")

    item = {
        "database_name": args.database_name,
        "table_name": args.collection,
        "source_database": args.source_database,
        "source_collection": args.collection,
        "load_type": args.load_type,
        "frequency": args.frequency.lower(),
        "is_partitioned": False,
    }

    if args.incremental_field:
        item["incremental_field"] = args.incremental_field
        item["incremental_col1"] = args.incremental_field
        item["offset_days1"] = args.incremental_offset_days

    if args.prefix:
        item["prefix"] = args.prefix

    load_type_table.put_item(Item=item)
    print(
        f"MongoDB metadata added: {args.database_name}.{args.collection} "
        f"({args.load_type})"
    )

    runtime_table.put_item(
        Item={
            "database_name": args.database_name,
            "table_name": args.collection,
            "rows_fetched": 0,
            "total_rows": 0,
        }
    )
    print(
        f"Runtime metadata initialized: {args.database_name}.{args.collection}"
    )


def main():
    args = parse_args()

    try:
        import boto3
    except ImportError as exc:
        raise RuntimeError(
            "boto3 is required. Install dependencies with: pip install -r IngestIQ/requirements.txt"
        ) from exc

    payload = build_secret_payload(args)
    secrets_client = boto3.client("secretsmanager", region_name=args.region)
    create_or_update_secret(secrets_client, args.secret_name, payload)

    dynamodb = boto3.resource("dynamodb", region_name=args.region)
    configure_metadata(dynamodb, args)


if __name__ == "__main__":
    main()
