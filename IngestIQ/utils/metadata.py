"""
IngestIQ Metadata Manager - Multi-Cloud
"""
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from pyspark.sql.functions import max as sp_max, col
from boto3.dynamodb.conditions import Attr

class MetadataManager:
    def __init__(self, config):
        self.config = config
        self.cloud_provider = config.get("cloud_provider", "aws")
        self._init_metadata_client()

    def update_load_type(self, processed_tables, load_type="cdc_load"):
        """
        Update load_type for successfully processed tables.
        #example:
        processed_tables:
        [
            {
                "database_name": "sales_db",
                "table_name": "customer_master"
            },
            {
                "database_name": "finance_db",
                "table_name": "transactions"
            }
        ]
        """

        if self.cloud_provider != "aws":
            raise NotImplementedError(
                "update_load_type currently supports AWS only."
            )

        updated = 0
        failed = []

        for item in processed_tables:

            try:

                self.load_type_table.update_item(
                    Key={
                        "database_name": item["database_name"],
                        "table_name": item["table_name"]
                    },
                    UpdateExpression="SET load_type = :lt",
                    ExpressionAttributeValues={
                        ":lt": load_type
                    }
                )

                updated += 1

                print(
                    f"Updated {item['database_name']}.{item['table_name']} -> {load_type}"
                )

            except Exception as e:

                failed.append({
                    "database_name": item["database_name"],
                    "table_name": item["table_name"],
                    "error": str(e)
                })

        print(f"Successfully updated {updated} table(s).")

        if failed:
            print("Failed Updates:")
            for item in failed:
                print(item)

        return failed
    
    def _init_metadata_client(self):
        """Initialize cloud-specific metadata client"""
        if self.cloud_provider == "aws":
            import boto3
            self.client = boto3.resource("dynamodb", region_name=self.config.get("region", "ap-south-1"))
            self.run_time_table = self.client.Table("TABLE_RUN_TIME_METADATA")
            self.load_type_table = self.client.Table("TABLE_LOAD_TYPE")

    def _runtime_key(self, database_name, table_name, table_id=None):
        """Build a runtime metadata key, preferring table_name."""
        if table_id:
            try:
                response = self.run_time_table.get_item(
                    Key={"database_name": database_name, "table_name": table_name}
                )
                if "Item" in response:
                    return {"database_name": database_name, "table_name": table_name}
            except Exception:
                pass

        return {"database_name": database_name, "table_name": table_name}

    def _runtime_key_for_update(self, database_name, table_name, table_id=None):
        """Use table_name for new records and table_id for legacy records."""
        try:
            response = self.run_time_table.get_item(
                Key={"database_name": database_name, "table_name": table_name}
            )
            if "Item" in response:
                return {"database_name": database_name, "table_name": table_name}
        except Exception:
            pass

        if table_id:
            try:
                response = self.run_time_table.get_item(
                    Key={"database_name": database_name, "table_id": table_id}
                )
                if "Item" in response:
                    return {"database_name": database_name, "table_id": table_id}
            except Exception:
                pass

        return {"database_name": database_name, "table_name": table_name}
        
    
    def get_tables_to_process(self):
        """Get list of tables with their metadata"""
        database_name = self.config.get("database_name", "")
        frequency = (self.config.get("frequency") or "").lower()

        if self.cloud_provider == "aws":
            tables = self._get_tables_aws(database_name)


        return [
            table
            for table in tables
            if (table.get("frequency") or "").lower() == frequency
        ]
        
    
    def _get_tables_aws(self, database_name):
        """Get tables from DynamoDB"""
        import boto3
        response = self.load_type_table.query(
            KeyConditionExpression=boto3.dynamodb.conditions.Key('database_name').eq(database_name)
        )
        
        tables = []
        print(response["Items"])
        for item in response["Items"]:
            table_info = {
                "table_id": item.get("table_id"),
                "table_name": item["table_name"],
                "load_type": item.get("load_type", "full_load"),
                "partition_col": item.get("partition_col"),
                "is_partitioned": item.get("is_partitioned"),
                "frequency": item.get("frequency"),
                "incremental_cols": self._get_incremental_cols(item),
                "incremental_field": item.get("incremental_field"),
                "incremental_field_type": item.get("incremental_field_type"),
                "offset_days": self._get_offset_days(item),
                "prefix": item.get("prefix"),
                "query_path": item.get("QUERY_PATH"),
                "filter": item.get("filter"),
                "mongo_filter": item.get("mongo_filter"),
                "source_database": item.get("source_database"),
                "source_collection": item.get("source_collection"),
                "projection": item.get("projection"),
                "database_name": database_name
            }
            
            if (
                table_info["load_type"] == "cdc_load"
                or (
                    table_info.get("filter")
                    and "#LUD#" in table_info["filter"]
                )
            ):
                table_info["last_timestamp"] = self._get_last_timestamp_aws(
                    database_name,
                    item["table_name"],
                    item.get("table_id"),
                )
            
            tables.append(table_info)
        
        return tables
    

    
    def _get_incremental_cols(self, item):
        """Extract incremental columns from metadata"""
        cols = []
        for i in range(1, 10):
            col_name = item.get(f"incremental_col{i}")
            if col_name and str(col_name).strip():
                cols.append(str(col_name).strip())
        return cols
    
    def _get_offset_days(self, item):
        """Extract offset days corresponding to incremental columns"""
        offsets = []

        for i in range(1, 10):
            offset = item.get(f"offset_days{i}")

            if offset is not None and str(offset).strip() != "":
                offsets.append(int(offset))

        return offsets

    def _get_last_timestamp_aws(self, database_name, table_name, table_id=None):
        """Get last timestamp from DynamoDB."""
        print(f"Fetching last timestamp for {database_name}.{table_name} from DynamoDB")
        try:
            response = {}
            try:
                response = self.run_time_table.get_item(
                    Key={"database_name": database_name, "table_name": table_name}
                )
            except Exception:
                if table_id:
                    response = self.run_time_table.get_item(
                        Key={"database_name": database_name, "table_id": table_id}
                    )

            if "Item" not in response and table_id:
                response = self.run_time_table.get_item(
                    Key={"database_name": database_name, "table_id": table_id}
                )
            if "Item" in response:
                timestamp = response["Item"]["last_updated_on"]
                # Try all formats: with microseconds, without, and date-only
                for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
                    try:
                        dt = datetime.strptime(timestamp, fmt)
                        return (dt - timedelta(minutes=10)).strftime("%Y-%m-%d %H:%M:%S")
                    except ValueError:
                        continue
                # If neither format worked, log and return None
                print(f"WARNING: Could not parse timestamp '{timestamp}' for {table_name}")
        except Exception as e:
            print(f"WARNING: Error fetching last timestamp for {table_name}: {str(e)}")
        return None
    
 
    
    def update_timestamp(self, table_name, df,table_info):
        """Update last run timestamp after successful load"""
        database_name = self.config["database_name"]
        
        # Get max timestamp from incremental columns
        incremental_cols = self._get_table_incremental_cols(table_name,table_info.get('table_id'))
        if not incremental_cols:
            refresh_ts = datetime.now(
                ZoneInfo("Asia/Kolkata")
            ).strftime("%Y-%m-%d %H:%M:%S.%f")

            runtime_key = self._runtime_key_for_update(
                database_name,
                table_name,
                table_info.get("table_id"),
            )
            self.run_time_table.update_item(
                Key=runtime_key,
                UpdateExpression="SET refresh_timestamp = :refresh_ts",
                ExpressionAttributeValues={
                    ":refresh_ts": refresh_ts
                }
            )

            print(f"timestamp updated in DynamoDB for table: {table_name}")

            return refresh_ts
                    

        print(f"Incremental columns for {table_name}: {incremental_cols}")     
        agg_exprs = [sp_max(col(c)).alias(c) for c in incremental_cols]
        max_vals = df.agg(*agg_exprs).collect()[0].asDict()
        
        # Find the latest timestamp
        timestamps = [v for v in max_vals.values() if v is not None]
        if timestamps:
            max_timestamp = str(max(timestamps))
            print(f"Latest timestamp for {database_name}.{table_name}: {max_timestamp}")
            if self.cloud_provider == "aws":
                return self._update_timestamp_aws(database_name, table_name, max_timestamp,table_info.get('table_id'))
                
            elif self.cloud_provider == "azure":
                return self._update_timestamp_azure(database_name, table_name, max_timestamp)
            elif self.cloud_provider == "gcp":
                return self._update_timestamp_gcp(database_name, table_name, max_timestamp)
    
    def _update_timestamp_aws(self, database_name, table_name, timestamp,table_id):
        """Update timestamp in DynamoDB"""
        refresh_ts = datetime.now(
            ZoneInfo("Asia/Kolkata")
        ).strftime("%Y-%m-%d %H:%M:%S.%f")

        runtime_key = self._runtime_key_for_update(
            database_name,
            table_name,
            table_id,
        )
        self.run_time_table.update_item(
            Key=runtime_key,
            UpdateExpression="""
                SET last_updated_on = :timestamp,
                    refresh_timestamp = :refresh_ts
            """,
            ExpressionAttributeValues={
                ":timestamp": timestamp,
                ":refresh_ts": refresh_ts
            }
        )

        print(f"refresh_timestamp and last_updated_on updated in DynamoDB for table: {table_name}")

        return refresh_ts


    

    
    
    def _get_table_incremental_cols(self, table_name,table_id):
        """Get incremental columns for specific table"""
        database_name = self.config["database_name"]
        
        if self.cloud_provider == "aws":
            try:
                response = self.load_type_table.get_item(
                    Key={"database_name": database_name, "table_name": table_name}
                )
            except Exception:
                response = {}

            if "Item" not in response and table_id:
                try:
                    response = self.load_type_table.get_item(
                        Key={"database_name": database_name, "table_id": table_id}
                    )
                except Exception:
                    response = {}
            if "Item" in response:
                item = response["Item"]
                incremental_cols = self._get_incremental_cols(item)
                if incremental_cols:
                    return incremental_cols
                incremental_field = item.get("incremental_field")
                if incremental_field:
                    return [incremental_field]
        
        elif self.cloud_provider == "azure":
            try:
                item = self.load_type_container.read_item(
                    item=f"{database_name}_{table_name}",
                    partition_key=database_name
                )
                return self._get_incremental_cols(item)
            except:
                pass
        
        elif self.cloud_provider == "gcp":
            doc = self.load_type_collection.document(f"{database_name}_{table_name}").get()
            if doc.exists:
                return self._get_incremental_cols(doc.to_dict())
        
        return []

    def update_row_counts(self, table_name, row_count, load_type,table_info):
        """
        Update rows_fetched and total_rows in TABLE_RUN_TIME_METADATA.

        full_load  → total_rows resets to row_count  (old data archived)
        cdc_load   → total_rows += row_count         (incremental append)
        """
        database_name = self.config["database_name"]

        if self.cloud_provider == "aws":
            self._update_row_counts_aws(
                database_name, table_name, row_count, load_type,table_info.get('table_id')
            )

    def _update_row_counts_aws(self, database_name, table_name, row_count, load_type,table_id):
        """Update row counts in DynamoDB TABLE_RUN_TIME_METADATA"""
        refresh_ts = datetime.now(
            ZoneInfo("Asia/Kolkata")
        ).strftime("%Y-%m-%d %H:%M:%S.%f")

        if load_type == "full_load":
            # RESET — total = only what we just wrote (old data is archived)
            runtime_key = self._runtime_key_for_update(
                database_name,
                table_name,
                table_id,
            )
            self.run_time_table.update_item(
                Key=runtime_key,
                UpdateExpression="SET rows_fetched = :rf, total_rows = :rf, refresh_timestamp = :refresh_ts",
                ExpressionAttributeValues={
                    ":rf": row_count,
                    ":refresh_ts": refresh_ts
                }
            )
        else:
            # CDC ACCUMULATE — atomically add new rows to running total
            # ADD treats a missing attribute as 0, so first-time CDC works too
            runtime_key = self._runtime_key_for_update(
                database_name,
                table_name,
                table_id,
            )
            self.run_time_table.update_item(
                Key=runtime_key,
                UpdateExpression="SET rows_fetched = :rf, refresh_timestamp = :refresh_ts , total_rows =:rf",
                ExpressionAttributeValues={
                    ":rf": row_count,
                    ":refresh_ts": refresh_ts
                }
            )

        print(
            f"Row counts updated for {table_name}: "
            f"rows_fetched={row_count}, load_type={load_type}"
        )

    def get_redshift_load_strategy(self, table_name):
        """
        Look up TABLE_BRONZE_TO_REDSHIFT_MAPPING for the given table.
        Match is case-insensitive on the bronze_table column.
        Returns the load_strategy string, or None if not found.
        """
        try:
            mapping_table = self.client.Table("TABLE_BRONZE_TO_REDSHIFT_MAPPING")

            # DynamoDB does not support native case-insensitive filtering,
            # so we scan and do the comparison in Python.
            response = mapping_table.scan(
                FilterExpression=Attr("bronze_table").exists()
            )
            items = response.get("Items", [])

            # Handle pagination
            while "LastEvaluatedKey" in response:
                response = mapping_table.scan(
                    FilterExpression=Attr("bronze_table").exists(),
                    ExclusiveStartKey=response["LastEvaluatedKey"]
                )
                items.extend(response.get("Items", []))

            # Case-insensitive match
            table_name_lower = table_name.lower()
            for item in items:
                if item.get("bronze_table", "").lower() == table_name_lower:
                    strategy = item.get("load_strategy")
                    print(
                        f"Found Redshift load_strategy for {table_name}: '{strategy}'"
                    )
                    return strategy

            print(
                f"WARNING: {table_name} not found in TABLE_BRONZE_TO_REDSHIFT_MAPPING. "
                f"Archiving will be skipped for cdc_load."
            )

        except Exception as e:
            print(
                f"WARNING: Could not fetch Redshift load_strategy for "
                f"{table_name}: {str(e)}"
            )

        return None