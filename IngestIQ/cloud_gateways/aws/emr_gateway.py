"""
IngestIQ AWS EMR Gateway
"""
import sys
import argparse
from gateway import IngestIQGateway

def parse_args():
    parser = argparse.ArgumentParser(description="IngestIQ EMR Job")
    parser.add_argument("--database_name", required=True)
    parser.add_argument("--source_type", required=True)
    parser.add_argument("--jdbc_url", required=False)
    parser.add_argument("--sf_schema", required=False)
    parser.add_argument("--secret_name", required=False)
    parser.add_argument("--mongo_secret_name", required=False)
    parser.add_argument("--mongo_database", required=False)
    parser.add_argument("--thread_count", default="4")
    parser.add_argument("--bucket_name", default="default-bucket")
    parser.add_argument("--region", default="ap-south-1")
    return parser.parse_args()

def main():
    args = parse_args()
    
    config = {
        "cloud_provider": "aws",
        "database_name": args.database_name,
        "source_type": args.source_type,
        "jdbc_url": args.jdbc_url,
        "sf_schema": args.sf_schema,
        "secret_name": args.secret_name,
        "mongo_secret_name": args.mongo_secret_name,
        "mongo_database": args.mongo_database,
        "thread_count": int(args.thread_count),
        "bucket_name": args.bucket_name,
        "region": args.region
    }
    
    gateway = IngestIQGateway(config)
    gateway.execute()

if __name__ == "__main__":
    main()