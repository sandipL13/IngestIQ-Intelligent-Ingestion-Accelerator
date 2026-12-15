"""
IngestIQ Data Loader - Multi-Cloud
"""
from datetime import datetime
import pytz
from IngestIQ.utils.secrets import SecretsManager

class DataLoader:
    def __init__(self, config):
        self.config = config
        self.cloud_provider = config.get("cloud_provider", "aws")
        self.secrets = SecretsManager(self.cloud_provider, config.get("region", "ap-south-1"))
        # self.sf_credentials = self.secrets.get_secret("snowflake")

    def archive_existing_data(self, table_name, load_type="full_load"):
        """
        Move all existing S3 objects for a table to the archive/ or raw/ prefix.
        Called before ingestion to prevent redundant data.
        - If load_type is full_load -> moves to archive/
        - If load_type is cdc_load  -> moves to raw/
        Skips silently if no data exists.
        """
        if self.cloud_provider != "aws":
            return

        original_db = self.config["database_name"]
        mapped_db = original_db
        if original_db.upper() == "LP":
            mapped_db = "LP-IL"

        import boto3

        bucket = self.config["bucket_name"]
        source_type = self.config["source_type"]

        # Route dynamically based on load_type
        dest_folder = "raw" if load_type == "cdc_load" else "archive"

        # Table-level prefix — captures ALL date/hour subfolders
        if original_db.upper() in ["LP", "LP-IL"]:
            table_prefix = f"{source_type}/{mapped_db}/{table_name}/{original_db}/"
            archive_prefix = f"{dest_folder}/{source_type}/{mapped_db}/{table_name}/{original_db}/"
        else:
            table_prefix = f"{source_type}/{mapped_db}/{table_name}/"
            archive_prefix = f"{dest_folder}/{source_type}/{mapped_db}/{table_name}/"

        s3 = boto3.client("s3")

        # Step 1: List all objects under the table prefix
        paginator = s3.get_paginator("list_objects_v2")
        pages = paginator.paginate(Bucket=bucket, Prefix=table_prefix)

        all_keys = []
        for page in pages:
            for obj in page.get("Contents", []):
                all_keys.append(obj["Key"])

        # Edge case: No data exists (first-time full_load)
        if not all_keys:
            print(f"No existing data for {table_name} — skipping archive (first-time load)")
            return

        print(f"Archiving {len(all_keys)} objects for {table_name}...")

        # Step 2: Copy all objects to archive location first
        for key in all_keys:
            archive_key = key.replace(table_prefix, archive_prefix, 1)
            s3.copy_object(
                Bucket=bucket,
                CopySource={"Bucket": bucket, "Key": key},
                Key=archive_key
            )

        # Step 3: Batch delete originals (after ALL copies succeed)
        # S3 delete_objects supports up to 1000 keys per call
        for i in range(0, len(all_keys), 1000):
            batch = all_keys[i:i + 1000]
            s3.delete_objects(
                Bucket=bucket,
                Delete={
                    "Objects": [{"Key": k} for k in batch],
                    "Quiet": True
                }
            )

        print(f"Archived {len(all_keys)} objects for {table_name} to archive/ prefix")

    def archive_existing_archived_col_data(self, table_name):
        """
        Move all existing S3 objects under archived_col/ for a table
        to archive/archived_col/ prefix. Called before full_load for
        tables with column exclusions.
        """
        if self.cloud_provider != "aws":
            return

        original_db = self.config["database_name"]
        mapped_db = original_db
        if original_db.upper() == "LP":
            mapped_db = "LP-IL"

        import boto3

        bucket = self.config["bucket_name"]
        source_type = self.config["source_type"]

        # archived_col prefix — captures ALL date/hour subfolders
        if original_db.upper() in ["LP", "LP-IL"]:
            table_prefix = f"archived_col/{source_type}/{mapped_db}/{table_name}/{original_db}/"
            archive_prefix = f"archive/archived_col/{source_type}/{mapped_db}/{table_name}/{original_db}/"
        else:
            table_prefix = f"archived_col/{source_type}/{mapped_db}/{table_name}/"
            archive_prefix = f"archive/archived_col/{source_type}/{mapped_db}/{table_name}/"

        s3 = boto3.client("s3")

        # Step 1: List all objects under the archived_col prefix
        paginator = s3.get_paginator("list_objects_v2")
        pages = paginator.paginate(Bucket=bucket, Prefix=table_prefix)

        all_keys = []
        for page in pages:
            for obj in page.get("Contents", []):
                all_keys.append(obj["Key"])

        if not all_keys:
            print(f"No existing archived_col data for {table_name} — skipping archive (first-time load)")
            return

        print(f"Archiving {len(all_keys)} archived_col objects for {table_name}...")

        # Step 2: Copy all objects to archive/archived_col/ location
        for key in all_keys:
            archive_key = key.replace(table_prefix, archive_prefix, 1)
            s3.copy_object(
                Bucket=bucket,
                CopySource={"Bucket": bucket, "Key": key},
                Key=archive_key
            )

        # Step 3: Batch delete originals
        for i in range(0, len(all_keys), 1000):
            batch = all_keys[i:i + 1000]
            s3.delete_objects(
                Bucket=bucket,
                Delete={
                    "Objects": [{"Key": k} for k in batch],
                    "Quiet": True
                }
            )

        print(f"Archived {len(all_keys)} archived_col objects for {table_name} to archive/archived_col/ prefix")

    def delete_query_path_data(self, table_name):
        """
        Delete all existing S3 objects under query_path/ prefix for a table.
        Called before writing new data for OGL database so the query_path folder
        always holds only the latest data batch.
        """
        if self.cloud_provider != "aws":
            return

        original_db = self.config["database_name"]
        mapped_db = "LP-IL" if original_db.upper() == "LP" else original_db

        import boto3

        bucket = self.config["bucket_name"]
        source_type = self.config["source_type"]

        if original_db.upper() in ["LP", "LP-IL"]:
            table_prefix = f"query_path/{source_type}/{mapped_db}/{table_name}/{original_db}/"
        else:
            table_prefix = f"query_path/{source_type}/{mapped_db}/{table_name}/"

        s3 = boto3.client("s3")

        paginator = s3.get_paginator("list_objects_v2")
        pages = paginator.paginate(Bucket=bucket, Prefix=table_prefix)

        all_keys = []
        for page in pages:
            for obj in page.get("Contents", []):
                all_keys.append(obj["Key"])

        if not all_keys:
            print(f"No existing query_path data for {table_name} — skipping delete")
            return

        print(f"Deleting {len(all_keys)} old query_path objects for {table_name}...")
        for i in range(0, len(all_keys), 1000):
            batch = all_keys[i:i + 1000]
            s3.delete_objects(
                Bucket=bucket,
                Delete={
                    "Objects": [{"Key": k} for k in batch],
                    "Quiet": True
                }
            )

        print(f"Deleted old query_path objects for {table_name}")

    def load_to_query_path(self, df, table_name, load_type):
        """
        Write DataFrame to the query_path/ prefix.
        Used for OGL database to maintain a secondary copy under query_path/.
        """
        if self.cloud_provider != "aws":
            return

        target_path = self._get_query_path_storage_path("s3", table_name)
        write_mode = "overwrite" if load_type == "full_load" else "append"

        print(f"Writing data to query_path S3 path: {target_path} (mode: {write_mode})")

        df.write \
            .mode(write_mode) \
            .option("compression", "snappy") \
            .option("maxRecordsPerFile", "1000000") \
            .parquet(target_path)

        print(f"Completed writing to query_path for table: {table_name}")

    def _get_query_path_storage_path(self, storage_type, table_name):
        """Get query_path/ prefixed storage path."""
        ist = pytz.timezone("Asia/Kolkata")
        current_time = datetime.now(ist)

        source_type = self.config["source_type"]
        original_db = self.config["database_name"]
        mapped_db = "LP-IL" if original_db.upper() == "LP" else original_db

        if original_db.upper() in ["LP", "LP-IL"]:
            path_db_part = f"{mapped_db}/{table_name}/{original_db}"
        else:
            path_db_part = f"{mapped_db}/{table_name}"

        bucket = self.config["bucket_name"]
        return f"s3://{bucket}/query_path/{source_type}/{path_db_part}/{current_time.strftime('%Y-%m-%d')}/{current_time.strftime('%H')}/"

    def load_to_archived_col(self, df, table_name, load_type):
        """
        Write the full DataFrame (all columns) to the archived_col/ path.
        Called for tables with column exclusions before writing slim data to main target.
        """
        if self.cloud_provider == "aws":
            target_path = self._get_archived_col_path("s3", table_name)
        elif self.cloud_provider == "azure":
            target_path = self._get_archived_col_path("adls", table_name)
        elif self.cloud_provider == "gcp":
            target_path = self._get_archived_col_path("gcs", table_name)
        else:
            print(f"Unsupported cloud provider for archived_col: {self.cloud_provider}")
            return

        write_mode = "overwrite" if load_type == "full_load" else "append"

        print(f"Writing FULL data to archived_col path: {target_path} with mode: {write_mode}")

        df.write \
            .mode(write_mode) \
            .option("compression", "snappy") \
            .option("maxRecordsPerFile", "1000000") \
            .parquet(target_path)

        print(f"Completed writing full data to archived_col for table: {table_name}")
    

<<<<<<< HEAD
    def load_to_storage(self, df, table_name, load_type,prefix):
        """Load data to cloud storage"""
        if self.cloud_provider == "aws":
            self._load_to_s3(df, table_name, load_type,prefix)
=======
    def load_to_storage(self, df, table_name, load_type):
        """Load data to cloud storage"""
        if self.cloud_provider == "aws":
            self._load_to_s3(df, table_name, load_type)
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0
        elif self.cloud_provider == "azure":
            self._load_to_adls(df, table_name, load_type)
        elif self.cloud_provider == "gcp":
            self._load_to_gcs(df, table_name, load_type)
    
<<<<<<< HEAD
    def _load_to_s3(self, df, table_name, load_type,prefix):
        """Load data to S3"""
        target_path = self._get_storage_path("s3", table_name,prefix)
=======
    def _load_to_s3(self, df, table_name, load_type):
        """Load data to S3"""
        target_path = self._get_storage_path("s3", table_name)
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0
        write_mode = "overwrite" if load_type == "full_load" else "append"

        print(f"Writing to S3 path: {target_path} with load type: {load_type} and mode: {write_mode}")
        
        df.write \
            .mode(write_mode) \
            .option("compression", "snappy") \
            .option("maxRecordsPerFile", "1000000") \
            .parquet(target_path)
    
    def _load_to_adls(self, df, table_name, load_type):
        """Load data to Azure Data Lake Storage"""
        target_path = self._get_storage_path("adls", table_name)
        write_mode = "overwrite" if load_type == "full_load" else "append"
        
        df.write \
            .mode(write_mode) \
            .option("compression", "snappy") \
            .option("maxRecordsPerFile", "1000000") \
            .parquet(target_path)
    
    def _load_to_gcs(self, df, table_name, load_type):
        """Load data to Google Cloud Storage"""
        target_path = self._get_storage_path("gcs", table_name)
        write_mode = "overwrite" if load_type == "full_load" else "append"
        
        df.write \
            .mode(write_mode) \
            .option("compression", "snappy") \
            .option("maxRecordsPerFile", "1000000") \
            .parquet(target_path)
    
<<<<<<< HEAD
    def _get_storage_path(self, storage_type, table_name,prefix):
=======
    def _get_storage_path(self, storage_type, table_name):
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0
        """Get cloud storage path"""
        ist = pytz.timezone("Asia/Kolkata")
        current_time = datetime.now(ist)
        
        source_type = self.config["source_type"]
        original_db = self.config["database_name"]
        mapped_db = original_db
        if original_db.upper() == "LP":
            mapped_db = "LP-IL"

        if original_db.upper() in ["LP", "LP-IL"]:
            path_db_part = f"{mapped_db}/{table_name}/{original_db}"
        else:
<<<<<<< HEAD
            path_db_part = f"{table_name}"
        
        if storage_type == "s3":
            bucket = self.config["bucket_name"]
            return f"s3://{bucket}/{prefix}/{path_db_part}/{current_time.strftime('%Y-%m-%d')}/{current_time.strftime('%H')}/"
=======
            path_db_part = f"{mapped_db}/{table_name}"
        
        if storage_type == "s3":
            bucket = self.config["bucket_name"]
            return f"s3://{bucket}/{source_type}/{path_db_part}/{current_time.strftime('%Y-%m-%d')}/{current_time.strftime('%H')}/"
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0
        
        elif storage_type == "adls":
            storage_account = self.config["storage_account"]
            return f"abfss://data@{storage_account}.dfs.core.windows.net/{source_type}/{path_db_part}/{current_time.strftime('%Y-%m-%d')}/{current_time.strftime('%H')}/"
        
        elif storage_type == "gcs":
            bucket = self.config["gcs_bucket"]
            return f"gs://{bucket}/{source_type}/{path_db_part}/{current_time.strftime('%Y-%m-%d')}/{current_time.strftime('%H')}/"

    def _get_archived_col_path(self, storage_type, table_name):
        """Get archived_col/ prefixed storage path for full-column data."""
        ist = pytz.timezone("Asia/Kolkata")
        current_time = datetime.now(ist)

        source_type = self.config["source_type"]
        original_db = self.config["database_name"]
        mapped_db = original_db
        if original_db.upper() == "LP":
            mapped_db = "LP-IL"

        if original_db.upper() in ["LP", "LP-IL"]:
            path_db_part = f"{mapped_db}/{table_name}/{original_db}"
        else:
            path_db_part = f"{mapped_db}/{table_name}"

        if storage_type == "s3":
            bucket = self.config["bucket_name"]
            return f"s3://{bucket}/archived_col/{source_type}/{path_db_part}/{current_time.strftime('%Y-%m-%d')}/{current_time.strftime('%H')}/"

        elif storage_type == "adls":
            storage_account = self.config["storage_account"]
            return f"abfss://data@{storage_account}.dfs.core.windows.net/archived_col/{source_type}/{path_db_part}/{current_time.strftime('%Y-%m-%d')}/{current_time.strftime('%H')}/"

        elif storage_type == "gcs":
            bucket = self.config["gcs_bucket"]
            return f"gs://{bucket}/archived_col/{source_type}/{path_db_part}/{current_time.strftime('%Y-%m-%d')}/{current_time.strftime('%H')}/"
    

    def load_to_snowflake(self, df, table_name, load_type):
        """Load data to Snowflake"""
        sf_options = {
            "sfURL": "vdqiiha-zc94797.snowflakecomputing.com",
            "sfDatabase": "RAW",
            "sfSchema": self.config["sf_schema"],
            "sfWarehouse": "PRD_INGESTION_WH",
            "sfRole": "PRD_ETL_DEVOPS",
            "sfUser": self.sf_credentials["USERNAME"],
            "sfPassword": self.sf_credentials["PASSWORD"]
        }
        
        write_mode = "overwrite" if load_type == "full_load" else "append"
        
        df.write \
            .format("net.snowflake.spark.snowflake") \
            .options(**sf_options) \
            .option("dbtable", table_name.upper()) \
            .mode(write_mode) \
            .save()