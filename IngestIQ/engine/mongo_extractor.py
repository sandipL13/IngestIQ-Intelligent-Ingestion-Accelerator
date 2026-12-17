""" MongoDB source extractor for IngestIQ."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote_plus

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from IngestIQ.utils.secrets import SecretsManager

logger = logging.getLogger(__name__)


class MongoExtractor:
    """
    Metadata-driven MongoDB extractor supporting:
      - Full loads, incremental CDC loads (Date, Epoch, ObjectId), and bounded backfills
      - Server-side predicate & projection pushdown via MongoDB aggregation pipelines
      - Configurable Spark connector partitioners & read preferences (secondaryPreferred)
      - Schema stabilization, BSON ObjectId normalization, and nested JSON serialization
    """

    VALID_LOAD_TYPES = {"full_load", "cdc_load", "incremental_load", "date_range_load"}

    def __init__(self, config: Dict[str, Any], spark: Optional[SparkSession] = None):
        self.config = config
        self.spark = spark or (
            SparkSession.builder
            .config("spark.sql.parquet.int96RebaseModeInWrite", "LEGACY")
            .config("spark.sql.parquet.datetimeRebaseModeInWrite", "LEGACY")
            .config("spark.sql.parquet.int96RebaseModeInRead", "LEGACY")
            .config("spark.sql.parquet.datetimeRebaseModeInRead", "LEGACY")
            .getOrCreate()
        )
        self.secrets = SecretsManager(
            config.get("cloud_provider", "aws"),
            config.get("region", "ap-south-1"),
        )
        self.credentials = self._get_credentials()
        self._mongo_uri = self._build_mongo_uri()

    # -------------------------------------------------------------------------
    # Connection & Credential Management
    # -------------------------------------------------------------------------

    def _get_credentials(self) -> Dict[str, Any]:
        secret_name = (
            self.config.get("mongo_secret_name")
            or self.config.get("secret_name")
            or "mongodb-credentials"
        )
        logger.info("Retrieving MongoDB credentials from Secrets Manager: %s", secret_name)
        return self.secrets.get_secret(secret_name)

    def _build_mongo_uri(self) -> str:
        uri = (
            self.credentials.get("uri")
            or self.credentials.get("mongodb_uri")
            or self.credentials.get("connection_string")
        )
        if not uri:
            host = self.credentials["host"]
            port = self.credentials.get("port", 27017)
            username = quote_plus(str(self.credentials["username"]))
            password = quote_plus(str(self.credentials["password"]))
            auth_source = quote_plus(str(self.credentials.get("auth_source", "admin")))
            protocol = "mongodb+srv" if self.credentials.get("srv", False) else "mongodb"
            port_part = "" if protocol == "mongodb+srv" else f":{port}"
            uri = f"{protocol}://{username}:{password}@{host}{port_part}/?authSource={auth_source}"

        # Append readPreference (default: secondaryPreferred to protect OLTP primary)
        read_pref = self.config.get("read_preference", "secondaryPreferred")
        if read_pref and "readPreference=" not in uri:
            separator = "&" if "?" in uri else "?"
            uri = f"{uri}{separator}readPreference={read_pref}"

        return uri

    def _get_source_database(self, table_info: Dict[str, Any]) -> str:
        return (
            table_info.get("source_database")
            or self.config.get("mongo_database")
            or self.config["database_name"]
        )

    def _get_collection_name(self, table_name: str, table_info: Dict[str, Any]) -> str:
        return table_info.get("source_collection") or table_name

    # -------------------------------------------------------------------------
    # Filter & Timestamp Parsing (PyMongo + Spark Extended JSON)
    # -------------------------------------------------------------------------

    def _parse_filter(self, configured_filter: Any) -> Dict[str, Any]:
        if not configured_filter:
            return {}
        if isinstance(configured_filter, dict):
            return configured_filter
        try:
            parsed = json.loads(configured_filter)
            if isinstance(parsed, dict):
                return parsed
        except json.JSONDecodeError as exc:
            raise ValueError("MongoDB filter must be a valid JSON object") from exc
        raise ValueError("MongoDB filter must be a JSON object")

    def _parse_timestamp(self, timestamp: Any) -> datetime:
        if isinstance(timestamp, datetime):
            return timestamp if timestamp.tzinfo else timestamp.replace(tzinfo=timezone.utc)
        if isinstance(timestamp, (int, float)):
            # Handle seconds vs. milliseconds epoch
            ts_seconds = timestamp / 1000.0 if timestamp > 1e11 else float(timestamp)
            return datetime.fromtimestamp(ts_seconds, tz=timezone.utc)
        if not isinstance(timestamp, str):
            raise ValueError(f"Unsupported timestamp value: {timestamp!r}")

        value = timestamp.strip().replace("Z", "+00:00")
        try:
            parsed = datetime.fromisoformat(value)
            return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
        except ValueError:
            pass

        for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
            try:
                return datetime.strptime(value, fmt).replace(tzinfo=timezone.utc)
            except ValueError:
                continue

        raise ValueError(f"Unable to parse timestamp format: {timestamp!r}")

    def _build_incremental_condition(
        self,
        load_type: str,
        table_info: Dict[str, Any],
    ) -> Tuple[Dict[str, Any], Dict[str, Any]]:
        """
        Builds matching filter dicts for both:
          1. PyMongo (`count_documents` using native Python `datetime` / `ObjectId`)
          2. Spark MongoDB Connector (`aggregation.pipeline` using Mongo Extended JSON)
        """
        if load_type == "full_load":
            return {}, {}

        inc_field = (
            table_info.get("incremental_field")
            or table_info.get("partition_col")
        )
        inc_type = (table_info.get("incremental_field_type") or "datetime").lower()
        last_ts = table_info.get("last_timestamp")
        end_ts = table_info.get("end_timestamp")
        inclusive = bool(table_info.get("inclusive_boundary", True))
        lower_op = "$gte" if inclusive else "$gt"

        if not inc_field:
            if load_type in {"cdc_load", "incremental_load", "date_range_load"}:
                raise ValueError(
                    f"incremental_field is required when load_type='{load_type}'"
                )
            return {}, {}

        if load_type == "date_range_load" and (not last_ts or not end_ts):
            raise ValueError("date_range_load requires both 'last_timestamp' and 'end_timestamp'")

        if not last_ts and not end_ts:
            return {}, {}

        pymongo_range: Dict[str, Any] = {}
        ext_json_range: Dict[str, Any] = {}

        if inc_type == "objectid" or inc_field == "_id":
            from bson import ObjectId

            if last_ts:
                oid_start = (
                    ObjectId(last_ts)
                    if isinstance(last_ts, str) and len(last_ts) == 24
                    else ObjectId.from_datetime(self._parse_timestamp(last_ts))
                )
                pymongo_range[lower_op] = oid_start
                ext_json_range[lower_op] = {"$oid": str(oid_start)}
            if end_ts:
                oid_end = (
                    ObjectId(end_ts)
                    if isinstance(end_ts, str) and len(end_ts) == 24
                    else ObjectId.from_datetime(self._parse_timestamp(end_ts))
                )
                pymongo_range["$lte"] = oid_end
                ext_json_range["$lte"] = {"$oid": str(oid_end)}

        elif inc_type in {"epoch_sec", "epoch_ms"}:
            if last_ts is not None:
                dt_start = self._parse_timestamp(last_ts)
                val_start = int(dt_start.timestamp() * (1000 if inc_type == "epoch_ms" else 1))
                pymongo_range[lower_op] = val_start
                ext_json_range[lower_op] = val_start
            if end_ts is not None:
                dt_end = self._parse_timestamp(end_ts)
                val_end = int(dt_end.timestamp() * (1000 if inc_type == "epoch_ms" else 1))
                pymongo_range["$lte"] = val_end
                ext_json_range["$lte"] = val_end

        else:  # Default: BSON Date / UTC datetime
            if last_ts:
                dt_start = self._parse_timestamp(last_ts)
                pymongo_range[lower_op] = dt_start
                ext_json_range[lower_op] = {
                    "$date": dt_start.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
                }
            if end_ts:
                dt_end = self._parse_timestamp(end_ts)
                pymongo_range["$lte"] = dt_end
                ext_json_range["$lte"] = {
                    "$date": dt_end.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
                }

        return {inc_field: pymongo_range}, {inc_field: ext_json_range}

    def _merge_filters(self, left: Dict[str, Any], right: Dict[str, Any]) -> Dict[str, Any]:
        if not left:
            return right
        if not right:
            return left
        return {"$and": [left, right]}

    def _build_filters(
        self,
        load_type: str,
        table_info: Dict[str, Any],
    ) -> Tuple[Dict[str, Any], Dict[str, Any]]:
        if load_type not in self.VALID_LOAD_TYPES:
            raise ValueError(
                f"Unsupported load_type '{load_type}'. Expected one of {self.VALID_LOAD_TYPES}"
            )
        base_filter = self._parse_filter(
            table_info.get("mongo_filter") or table_info.get("filter")
        )
        pymongo_inc, ext_json_inc = self._build_incremental_condition(load_type, table_info)
        return (
            self._merge_filters(base_filter, pymongo_inc),
            self._merge_filters(base_filter, ext_json_inc),
        )

    def _build_projection_stage(self, projection: Any) -> Optional[Dict[str, Any]]:
        """Normalizes list ['a', 'b'] or dict {'a': 1, '_id': 0} into a $project stage."""
        if not projection:
            return None
        if isinstance(projection, str):
            try:
                projection = json.loads(projection)
            except json.JSONDecodeError:
                projection = [c.strip() for c in projection.split(",") if c.strip()]
        if isinstance(projection, list):
            proj_dict = {col: 1 for col in projection}
            return {"$project": proj_dict}
        if isinstance(projection, dict):
            return {"$project": projection}
        raise ValueError("projection must be a list of field names, comma-separated string, or dict")

    # -------------------------------------------------------------------------
    # Source Row Count
    # -------------------------------------------------------------------------

    def get_source_count(
        self,
        table_name: str,
        load_type: str,
        table_info: Dict[str, Any],
    ) -> int:
        try:
            from pymongo import MongoClient
        except ImportError as exc:
            raise RuntimeError("pymongo is required for MongoDB source counting") from exc

        pymongo_filter, _ = self._build_filters(load_type, table_info)
        source_database = self._get_source_database(table_info)
        collection_name = self._get_collection_name(table_name, table_info)

        logger.info(
            "Running MongoDB count for %s.%s | filter=%s",
            source_database,
            collection_name,
            json.dumps(pymongo_filter, default=str),
        )

        client = MongoClient(
            self._mongo_uri,
            serverSelectionTimeoutMS=int(self.config.get("server_selection_timeout_ms", 30000)),
            socketTimeoutMS=int(self.config.get("socket_timeout_ms", 120000)),
        )
        try:
            collection = client[source_database][collection_name]
            # Use fast metadata count when there is no filter (avoids full collection scan)
            if not pymongo_filter and table_info.get("allow_estimated_count", False):
                count = collection.estimated_document_count()
            else:
                count = collection.count_documents(pymongo_filter)
            logger.info("Source count for %s: %d", table_name, count)
            return int(count)
        finally:
            client.close()

    # -------------------------------------------------------------------------
    # Extraction & Post-Processing
    # -------------------------------------------------------------------------

    def _configure_reader_options(
        self,
        reader,
        source_database: str,
        collection_name: str,
        ext_json_filter: Dict[str, Any],
        table_info: Dict[str, Any],
    ):
        reader = (
            reader.format("mongodb")
            .option("spark.mongodb.read.connection.uri", self._mongo_uri)
            .option("spark.mongodb.read.database", source_database)
            .option("spark.mongodb.read.collection", collection_name)
        )

        # Partitioner tuning (e.g., SamplePartitioner, ShardedPartitioner, PaginateBySizePartitioner)
        partitioner = table_info.get(
            "partitioner",
            "com.mongodb.spark.sql.connector.read.partitioner.SamplePartitioner",
        )
        reader = reader.option("spark.mongodb.read.partitioner", partitioner)

        partition_key = table_info.get("partition_key")
        if partition_key:
            reader = reader.option(
                "spark.mongodb.read.partitionerOptions.partitionKey",
                partition_key,
            )

        partition_size_mb = table_info.get("partition_size_mb", 64)
        reader = reader.option(
            "spark.mongodb.read.partitionerOptions.partitionSizeMB",
            str(partition_size_mb),
        )

        # Schema inference tuning for polymorphic MongoDB documents
        sample_size = table_info.get("sample_size", 5000)
        reader = reader.option("spark.mongodb.read.sampleSize", str(sample_size))
        reader = reader.option(
            "spark.mongodb.read.outputExtendedJson",
            str(table_info.get("output_extended_json", False)).lower(),
        )

        # Optional explicit Spark schema (DDL string or StructType)
        explicit_schema = table_info.get("schema")
        if explicit_schema:
            if isinstance(explicit_schema, str):
                explicit_schema = StructType.fromDDL(explicit_schema)
            reader = reader.schema(explicit_schema)

        # Build server-side aggregation pipeline ($match + optional custom stages + $project)
        pipeline: List[Dict[str, Any]] = []
        if ext_json_filter:
            pipeline.append({"$match": ext_json_filter})

        extra_stages = table_info.get("aggregation_stages")
        if extra_stages:
            if isinstance(extra_stages, str):
                extra_stages = json.loads(extra_stages)
            pipeline.extend(extra_stages)

        project_stage = self._build_projection_stage(table_info.get("projection"))
        if project_stage:
            pipeline.append(project_stage)

        if pipeline:
            pipeline_json = json.dumps(pipeline)
            logger.info("Applying MongoDB aggregation.pipeline: %s", pipeline_json)
            reader = reader.option("aggregation.pipeline", pipeline_json)

        return reader

    def _post_process_dataframe(self, df: DataFrame, table_info: Dict[str, Any]) -> DataFrame:
        # 1. Normalize BSON _id struct ({oid: "..."}) to flat string if requested
        if "_id" in df.columns and table_info.get("flatten_object_id", True):
            id_dtype = dict(df.dtypes).get("_id", "")
            if id_dtype.startswith("struct<oid:"):
                df = df.withColumn("_id", F.col("_id.oid"))

        # 2. Optionally serialize complex array/struct columns to JSON strings for safe Bronze landing
        if table_info.get("stringify_complex_types", False):
            for field in df.schema.fields:
                if field.dataType.typeName() in {"struct", "array", "map"}:
                    df = df.withColumn(field.name, F.to_json(F.col(field.name)))

        # 3. Optional deduplication on business/primary key(s)
        dedup_cols = table_info.get("dedup_columns")
        if dedup_cols:
            if isinstance(dedup_cols, str):
                dedup_cols = [c.strip() for c in dedup_cols.split(",") if c.strip()]
            df = df.dropDuplicates(dedup_cols)

        # 4. Standard IngestIQ audit columns (IST)
        ist_now = F.from_utc_timestamp(F.current_timestamp(), "Asia/Kolkata")
        df = df.withColumn("inserted_date_time", ist_now).withColumn(
            "modified_date_time",
            F.date_sub(F.to_date(ist_now), 1),
        )

        if self.config.get("database_name", "").upper() in {"LP", "LP-IL"}:
            df = df.withColumn("server_name", F.lit(self.config["database_name"]))

        return df

    def extract_table(
        self,
        table_name: str,
        load_type: str,
        table_info: Dict[str, Any],
    ) -> DataFrame:
        source_database = self._get_source_database(table_info)
        collection_name = self._get_collection_name(table_name, table_info)
        _, ext_json_filter = self._build_filters(load_type, table_info)

        logger.info(
            "Reading MongoDB collection %s.%s | load_type=%s | filter=%s",
            source_database,
            collection_name,
            load_type,
            json.dumps(ext_json_filter),
        )

        reader = self._configure_reader_options(
            self.spark.read,
            source_database,
            collection_name,
            ext_json_filter,
            table_info,
        )

        df = reader.load()
        return self._post_process_dataframe(df, table_info)