"""
IngestIQ Data Extractor
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, current_date, date_sub, lit, from_utc_timestamp, to_date
from IngestIQ.utils.secrets import SecretsManager
import boto3
import re

class DataExtractor:
    def __init__(self, config):
        self.config = config
        
        # Proactively fix MySQL zero date behavior
        if config.get("source_type", "").lower() == "mysql" and "jdbc_url" in config:
            url = config["jdbc_url"]
            if "zerodatetimebehavior" not in url.lower():
                separator = "&" if "?" in url else "?"
                config["jdbc_url"] = f"{url}{separator}zeroDateTimeBehavior=convertToNull"

        self.spark = (
            SparkSession.builder
            .config("spark.sql.parquet.int96RebaseModeInWrite", "LEGACY")
            .config("spark.sql.parquet.datetimeRebaseModeInWrite", "LEGACY")
            .config("spark.sql.parquet.int96RebaseModeInRead", "LEGACY")
            .config("spark.sql.parquet.datetimeRebaseModeInRead", "LEGACY")
            .getOrCreate()
        )
        self.secrets = SecretsManager(config.get("cloud_provider", "aws"), config.get("region", "ap-south-1"))
        
        self.credentials = self._get_credentials()
    
    def _get_credentials(self):
        source_type = (self.config.get("source_type") or "").lower()
        if source_type == "db2":
            secret_name = "db2-dms-ods-secrets"
        else:
<<<<<<< HEAD
            # db_name = (self.config.get("database_name") or "").lower()
            secret_name = (self.config.get("secret_name") or "").lower()
=======
            db_name = (self.config.get("database_name") or "").lower()
            secret_name = f"glue_{db_name}_creds"
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0
        print(f"Retrieving credentials from Secrets Manager for secret: {secret_name}")
        return self.secrets.get_secret(secret_name)
    
    def extract_table(self, table_name, load_type, table_info):
        """Extract data from source table"""

        print("building the query")
        query = self._build_query(table_name, load_type, table_info)
        print("completed building the query")

        if not query:
            return None

        # Read with partitioning if configured
<<<<<<< HEAD
        if table_info.get("is_partitioned") == True:
=======
        if table_info.get("is_partitioned") == "TRUE":
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0
            df = self._read_partitioned(query, table_info, table_name)
        else:
            df = self._read_simple(query, table_name)

        ist_now = from_utc_timestamp(current_timestamp(), "Asia/Kolkata")
        df = (
<<<<<<< HEAD
            df.withColumn("inserted_date_time", ist_now)
                .withColumn("modified_date_time", date_sub(to_date(ist_now), 1))
=======
            df.withColumn("insert_timestamp", ist_now)
              .withColumn("business_date", date_sub(to_date(ist_now), 1))
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0
        )

        db_name = self.config.get("database_name", "")
        if db_name.upper() in ["LP", "LP-IL"]:
            df = df.withColumn("server_name", lit(db_name))

        return df

    def get_source_count(self, table_name, load_type, table_info):
        """
        Run COUNT(*) against the source DB using the same filter logic as
        extract_table(). Returns an int — no Spark DataFrame is kept.
        """
        count_query = self._build_count_query(
            table_name, load_type, table_info
        )
<<<<<<< HEAD
        print(count_query)
=======
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0

        if not count_query:
            print(f"No count query for {table_name} — returning 0")
            return 0

        print(f"Running source COUNT for {table_name}")

        source_type = (self.config.get("source_type") or "").lower()

        # Oracle does not allow AS alias for subquery
        if source_type == "oracle":
            dbtable = f"({count_query}) tmp"
        else:
            dbtable = f"({count_query}) AS tmp"

<<<<<<< HEAD
        JDBC_DRIVERS = {
            "sqlserver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
            "mysql": "com.mysql.cj.jdbc.Driver",
            "postgresql": "org.postgresql.Driver",
            "postgres": "org.postgresql.Driver",
            "oracle": "oracle.jdbc.OracleDriver",
        }
        driver = JDBC_DRIVERS.get(source_type)

        reader = (
=======
        count_df = (
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0
            self.spark.read
            .format("jdbc")
            .option("url", self.config["jdbc_url"])
            .option("dbtable", dbtable)
            .option("user", self.credentials["username"])
            .option("password", self.credentials["password"])
<<<<<<< HEAD
        )
        if driver:
            reader = reader.option("driver", driver)
        print(driver)
        print("=" * 100)
        print("SOURCE TYPE:", source_type)
        print("JDBC URL:", self.config["jdbc_url"])
        print("DRIVER:", driver)
        print("DBTABLE:")
        print(dbtable)
        print("=" * 100)
        count_df = reader.load()
=======
            .load()
        )
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0

        result = count_df.collect()[0][0]
        print(f"Source count for {table_name}: {result}")
        return int(result)
<<<<<<< HEAD
    
    def _get_incremental_condition(self, col, offset):
        """Generate engine-specific date condition for CDC"""
        source_type = self.config.get("source_type", "").lower()
        
        if source_type in ["postgres", "postgresql"]:
            # Returns a native DATE/TIMESTAMP, which PostgreSQL can compare against
            return f"{col} > (CURRENT_DATE - INTERVAL '{offset} days')"
        elif source_type == "mysql":
            # Returns a native DATE
            return f"{col} > DATE_SUB(CURDATE(), INTERVAL {offset} DAY)"   
        elif source_type == "oracle":
            # TRUNC(SYSDATE) returns a native DATE
            return f"{col} > (TRUNC(SYSDATE) - {offset})"
        else:
            # SQL Server (Original logic, implicit string-to-datetime cast works here)
            return f"{col} > CONVERT(VARCHAR(10), DATEADD(day, -{offset}, GETDATE()), 120)"
=======
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0

    def _build_count_query(self, table_name, load_type, table_info):
        """
        Build a COUNT(*) query using the same filter logic as _build_query().
        For query_path tables the custom SQL is wrapped as a subquery.
        """
        query_path = table_info.get("query_path")
        filter_condition = table_info.get("filter")
        database_name = table_info.get("database_name")
        last_timestamp = table_info.get("last_timestamp")

        if filter_condition and "#LUD#" in filter_condition:
            if last_timestamp:
                filter_condition = filter_condition.replace("#LUD#", str(last_timestamp))
            else:
                print(f"WARNING: #LUD# found in filter for {table_name}, but last_timestamp is missing!")

        # Normalize Oracle function syntax: remove any space between function name and '('
        # e.g. TO_TIMESTAMP ('...') -> TO_TIMESTAMP('...')  — safe no-op if already correct
        if filter_condition:
            filter_condition = re.sub(r'\b(TO_TIMESTAMP|TO_DATE|TO_CHAR)\s+\(', r'\1(', filter_condition)
<<<<<<< HEAD
        print(filter_condition)
=======

>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0
        # 1. Custom SQL from S3 — wrap the whole query as a subquery
        if query_path:
            custom_sql = self._read_query_from_s3(query_path, database_name)
            if load_type == "cdc_load":
<<<<<<< HEAD
                print(1)
=======
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0
                if filter_condition:
                    filter_str = filter_condition.strip()
                    if filter_str.upper().startswith("WHERE"):
                        filter_str = filter_str[5:].strip()
                    return f"SELECT COUNT(*) AS CNT FROM ({custom_sql}) src WHERE {filter_str}"
                
                incremental_cols = table_info.get("incremental_cols", [])
                offset_days = table_info.get("offset_days", [])
<<<<<<< HEAD
                partition_col=[table_info.get("partition_col")]
                if incremental_cols:
                    conditions = [
                        self._get_incremental_condition(col, offset)
                        for col, offset in zip(partition_col, offset_days)
=======
                if incremental_cols:
                    conditions = [
                        f"{col} > SYSDATE - {offset}"
                        for col, offset in zip(incremental_cols, offset_days)
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0
                    ]
                    return f"SELECT COUNT(*) AS CNT FROM ({custom_sql}) src WHERE {' OR '.join(conditions)}"
            return f"SELECT COUNT(*) AS CNT FROM ({custom_sql}) src"  # no AS — Oracle compatible

        # 2. Full load — count everything
        if load_type == "full_load":
            return f"SELECT COUNT(*) AS CNT FROM {table_name}"

        # 3. CDC with explicit filter
<<<<<<< HEAD
        if load_type == "cdc_load" and filter_condition!='':
            print(2)
=======
        if load_type == "cdc_load" and filter_condition:
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0
            return (
                f"SELECT COUNT(*) AS CNT FROM {table_name} "
                f"WHERE {filter_condition}"
            )

        # 4. Standard CDC with incremental columns
        if load_type == "cdc_load":
<<<<<<< HEAD
            print(3)
            partition_col=[table_info.get("partition_col")]
=======
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0
            incremental_cols = table_info.get("incremental_cols", [])
            offset_days = table_info.get("offset_days", [])

            if not incremental_cols:
                return None

            conditions = [
<<<<<<< HEAD
                self._get_incremental_condition(col, offset)
                for col, offset in zip(partition_col, offset_days)
=======
                f"{col} > SYSDATE - {offset}"
                for col, offset in zip(incremental_cols, offset_days)
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0
            ]

            return (
                f"SELECT COUNT(*) AS CNT FROM {table_name} "
                f"WHERE {' OR '.join(conditions)}"
            )

        return None
    
    def _build_query(self, table_name, load_type, table_info):

        query_path = table_info.get("query_path")
        filter_condition = table_info.get("filter")
        database_name = table_info.get("database_name")
        last_timestamp = table_info.get("last_timestamp")

        if filter_condition and "#LUD#" in filter_condition:
            if last_timestamp:
                filter_condition = filter_condition.replace("#LUD#", str(last_timestamp))
            else:
                print(f"WARNING: #LUD# found in filter for {table_name}, but last_timestamp is missing!")

        # Normalize Oracle function syntax: remove any space between function name and '('
        # e.g. TO_TIMESTAMP ('...') -> TO_TIMESTAMP('...')  — safe no-op if already correct
        if filter_condition:
            filter_condition = re.sub(r'\b(TO_TIMESTAMP|TO_DATE|TO_CHAR)\s+\(', r'\1(', filter_condition)

        # 1. Custom SQL from S3
        if query_path:
            custom_sql = self._read_query_from_s3(query_path, database_name)
            if load_type == "cdc_load":
                if filter_condition:
                    filter_str = filter_condition.strip()
                    if filter_str.upper().startswith("WHERE"):
                        filter_str = filter_str[5:].strip()
                    return f"SELECT * FROM ({custom_sql}) src WHERE {filter_str}"
                
                incremental_cols = table_info.get("incremental_cols", [])
                offset_days = table_info.get("offset_days", [])
<<<<<<< HEAD
                partition_col=[table_info.get("partition_col")]
                if incremental_cols:
                    conditions = []
                    for col, offset in zip(partition_col, offset_days):
                        conditions.append(
                            self._get_incremental_condition(col, offset)
=======
                if incremental_cols:
                    conditions = []
                    for col, offset in zip(incremental_cols, offset_days):
                        conditions.append(
                            f"{col} > SYSDATE - {offset}"
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0
                        )
                    return f"SELECT * FROM ({custom_sql}) src WHERE {' OR '.join(conditions)}"
            return custom_sql

        # 2. Check full_load first (to ignore filter on first load)
        if load_type == "full_load":
            return f"SELECT * FROM {table_name}"

        # 3. Check filter for cdc_load
        if load_type == "cdc_load" and filter_condition:
            return f"""
            SELECT *
            FROM {table_name}
            WHERE {filter_condition}
            """

        # 4. Standard CDC (if cdc_load and no filter)
        if load_type == "cdc_load":

            incremental_cols = table_info.get("incremental_cols", [])
            offset_days = table_info.get("offset_days", [])
<<<<<<< HEAD
            partition_col=[table_info.get("partition_col")]
=======

>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0
            if not incremental_cols:
                return None

            conditions = []
<<<<<<< HEAD
            for col, offset in zip(partition_col, offset_days):
                conditions.append(
                    self._get_incremental_condition(col, offset)
=======

            for col, offset in zip(incremental_cols, offset_days):
                conditions.append(
                    f"{col} > SYSDATE - {offset}"
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0
                )

            return f"""
            SELECT *
            FROM {table_name}
            WHERE {" OR ".join(conditions)}
            """

    def _read_query_from_s3(self, query_path, database_name):

        bucket = self.config["bucket_name"]

        s3 = boto3.client("s3")

        final_query_path =  (
                                f"metadata_related_files/"
                                f"{database_name}/"
                                f"{query_path}"
                            )
        response = s3.get_object(
            Bucket=bucket,
            Key=final_query_path
        )

        query = response["Body"].read().decode("utf-8").strip()
        
        # Clean outer double quotes or single quotes
        if (query.startswith('"') and query.endswith('"')) or (query.startswith("'") and query.endswith("'")):
            query = query[1:-1].strip()
            
        # Clean trailing periods or semicolons
        query = query.rstrip(".").rstrip(";").strip()
        
        return query

    def _read_partitioned(self, query, table_info, table_name=""):

<<<<<<< HEAD
        partition_col = table_info.get('partition_col')
=======
        partition_col = table_info["partition_column"]
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0
        source_type = self.config.get("source_type", "").lower()

        if source_type == "oracle":
            bounds_query = f"SELECT MIN({partition_col}), MAX({partition_col}) FROM ({query})"
            db_query = f"({query}) tmp"
        else:
<<<<<<< HEAD
            bounds_query = f"SELECT MIN({partition_col}) as min_val, MAX({partition_col}) as max_val FROM ({query}) AS tmp"
=======
            bounds_query = f"SELECT MIN({partition_col}), MAX({partition_col}) FROM ({query}) AS tmp"
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0
            db_query = f"({query}) AS tmp"

        bounds_df = self._read_simple(bounds_query, table_name)
        min_val, max_val = bounds_df.first()
        
        jdbc_url = self.config["jdbc_url"]

        reader = self.spark.read \
            .format("jdbc") \
            .option("url", jdbc_url) \
            .option("dbtable", db_query) \
            .option("user", self.credentials["username"]) \
            .option("password", self.credentials["password"]) \
            .option("partitionColumn", partition_col) \
            .option("lowerBound", int(min_val or 0)) \
            .option("upperBound", int(max_val or 1)) \
            .option("numPartitions", 10) \
            .option("fetchsize", "5000")

        if source_type == "mysql":
            reader = reader.option("useCursorFetch", "true")

        df = reader.load()
        print("JDBC READ SUCCESSFUL")

        return df
    
    # def _read_simple(self, query):

    #     # try:

    #         # print("===== JDBC DEBUG =====")
    #     print("STARTING SIMPLE JDBC READ")
    #     print(f"URL: {self.config['jdbc_url']}")
    #     print(f"USER: {self.credentials['username']}")
    #     print(f"QUERY: {query}")
        


    #     df = self.spark.read \
    #         .format("jdbc") \
    #         .option("url", self.config["jdbc_url"]) \
    #         .option("dbtable", f"({query}) AS tmp") \
    #         .option("user", self.credentials["username"]) \
    #         .option("password", self.credentials["password"]) \
    #         .load()

    #     print("JDBC READ SUCCESSFUL")

    #     return df

    #     # except Exception as e:
    #         # print("JDBC READ FAILED")
    #         # print(str(e))
    #         # import traceback
    #         # traceback.print_exc()
    #         # raise



    def _read_simple(self, query, table_name=""):
        try:
            print("STARTING SIMPLE JDBC READ")
            print(f"URL: {self.config['jdbc_url']}")
            print(f"USER: {self.credentials['username']}")
            print(f"QUERY: {query}")

            source_type = self.config["source_type"].lower()
 
            if source_type == "oracle":
                db_query = f"({query}) tmp"
            else:
                db_query = f"({query}) AS tmp"
            print(f"final query : {db_query}")
<<<<<<< HEAD
            JDBC_DRIVERS = {
                "sqlserver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
                "mysql": "com.mysql.cj.jdbc.Driver",
                "postgresql": "org.postgresql.Driver",
                "postgres": "org.postgresql.Driver",
                "oracle": "oracle.jdbc.OracleDriver",
            }
            driver = JDBC_DRIVERS.get(source_type)
=======

>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0
            reader = (
                self.spark.read
                .format("jdbc")
                .option("url", self.config["jdbc_url"])
                .option("dbtable", db_query)
                .option("user", self.credentials["username"])
                .option("password", self.credentials["password"])
                .option("fetchsize", "5000")  # Fetch 5000 rows/round-trip — maximum performance
            )
<<<<<<< HEAD
            if driver:
                reader = reader.option("driver", driver)
=======
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0

            if source_type == "mysql":
                reader = reader.option("useCursorFetch", "true")

            df = reader.load()

            print("JDBC READ SUCCESSFUL")

            return df

        except Exception as e:
            print("JDBC READ FAILED")
            print(type(e))
            print(str(e))

            import traceback
            traceback.print_exc()

            raise