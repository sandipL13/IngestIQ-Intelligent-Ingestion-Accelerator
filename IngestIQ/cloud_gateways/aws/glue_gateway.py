"""
IngestIQ AWS Glue Gateway
"""

import sys
from awsglue.utils import getResolvedOptions
from IngestIQ.gateway import IngestIQGateway


def main():

    required_args = [
        "JOB_NAME",
        "JOB_RUN_ID",       # auto-injected by Glue — no job parameter needed
        "database_name",
        "source_type",
        "frequency"
    ]

    optional_args = [
        "jdbc_url",
        "base_url",
        "auth_type",
        "secret_name",
        "mongo_secret_name",
        "mongo_database",
        "sf_database",
        "sf_schema",
        "sf_warehouse",
        "sf_role",
        "bucket_name",
        "thread_count",
        "region",
        # Redshift audit
        "redshift_host",
        "redshift_database",
        "redshift_secret_name",
        "redshift_port"
    ]

    args = getResolvedOptions(
        sys.argv,
        required_args + optional_args
    )

    config = {

        # Common
        "cloud_provider": "aws",
        "database_name": args["database_name"],
        "source_type": (args.get("source_type") or "").lower(),
        "frequency": (args.get("frequency") or "").lower(),

        # Glue run ID — auto-injected by Glue, not a job parameter
        "job_run_id": args["JOB_RUN_ID"],
        # JDBC
        "jdbc_url": args.get("jdbc_url"),

        # API
        "base_url": args.get("base_url"),
        "auth_type": args.get("auth_type"),
        "secret_name": args.get("secret_name"),

        # MongoDB
        "mongo_secret_name": args.get("mongo_secret_name"),
        "mongo_database": args.get("mongo_database"),

        # Storage
        "bucket_name": args.get(
            "bucket_name",
            "default-bucket"
        ),

        # Snowflake
        "sf_database": args.get(
            "sf_database",
            "RAW"
        ),

        "sf_schema": args.get(
            "sf_schema",
            "PUBLIC"
        ),

        "sf_warehouse": args.get(
            "sf_warehouse",
            "PRD_INGESTION_WH"
        ),

        "sf_role": args.get(
            "sf_role",
            "PRD_ETL_DEVOPS"
        ),

        # Runtime
        "thread_count": int(
            args.get(
                "thread_count",
                "4"
            )
        ),

        "region": args.get(
            "region",
            "ap-south-1"
        ),

        # Redshift audit
        "redshift_host": args.get("redshift_host"),
        "redshift_database": args.get("redshift_database"),
        "redshift_secret_name": args.get(
            "redshift_secret_name",
            "redshift-credentials"
        ),
        "redshift_port": int(
            args.get("redshift_port", "5439")
        )
    }

    gateway = IngestIQGateway(config)

    gateway.execute()


if __name__ == "__main__":
    main()