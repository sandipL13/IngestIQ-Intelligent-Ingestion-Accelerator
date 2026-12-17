"""Standalone local test runner for IngestIQ's MongoDB extraction path.

This file intentionally has no IngestIQ or AWS imports. The read/filter logic
mirrors IngestIQ.engine.mongo_extractor; only credential retrieval is local.
"""
python .\scripts\local_mongo_extractor.py `
  --database sample_mflix `
  --collection comments `
  --load-type full_load `
  --output .\mongo-local-output

from __future__ import annotations

import argparse
import json
import logging
from datetime import datetime, timezone
from typing import Any


# Replace this entire value with the MongoDB Atlas connection string.
# Do not commit a URI containing real credentials.
MONGODB_ATLAS_URI = (
    "mongodb+srv://sandip131299_db_user:lWpirBTQoBW65RMn@ingestiq.3elgemu.mongodb.net/"
)

DEFAULT_CONNECTOR = "org.mongodb.spark:mongo-spark-connector_2.12:10.4.1"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger("local_mongo_extractor")


def fetch_secret() -> dict[str, str]:
    """Local-only replacement for AWS Secrets Manager lookup."""
    return {"uri": MONGODB_ATLAS_URI}


class LocalMongoExtractor:
    """Standalone equivalent of the production MongoDB source extractor."""

    VALID_LOAD_TYPES = {"full_load", "cdc_load", "incremental_load", "date_range_load"}

    def __init__(self, spark: Any, config: dict[str, Any]):
        self.spark = spark
        self.config = config
        self.mongo_uri = self._build_mongo_uri(fetch_secret()["uri"])
        if "<username>" in self.mongo_uri or "<password>" in self.mongo_uri:
            raise ValueError("Set MONGODB_ATLAS_URI to your Atlas connection string")

    def _build_mongo_uri(self, uri: str) -> str:
        read_preference = self.config.get("read_preference", "secondaryPreferred")
        if read_preference and "readPreference=" not in uri:
            separator = "&" if "?" in uri else "?"
            uri = f"{uri}{separator}readPreference={read_preference}"
        return uri

    def _parse_filter(self, value: Any) -> dict[str, Any]:
        if not value:
            return {}
        if isinstance(value, dict):
            return value
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError as exc:
            raise ValueError("MongoDB filter must be valid JSON") from exc
        if not isinstance(parsed, dict):
            raise ValueError("MongoDB filter must be a JSON object")
        return parsed

    @staticmethod
    def _parse_timestamp(value: Any) -> datetime:
        if isinstance(value, datetime):
            return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        if isinstance(value, (int, float)):
            seconds = value / 1000 if value > 1e11 else value
            return datetime.fromtimestamp(seconds, tz=timezone.utc)
        if not isinstance(value, str):
            raise ValueError(f"Unsupported timestamp value: {value!r}")

        normalized = value.strip().replace("Z", "+00:00")
        try:
            parsed = datetime.fromisoformat(normalized)
            return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
        except ValueError:
            for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
                try:
                    return datetime.strptime(value, fmt).replace(tzinfo=timezone.utc)
                except ValueError:
                    continue
        raise ValueError(f"Unable to parse timestamp: {value!r}")

    def _incremental_filter(self, load_type: str, table_info: dict[str, Any]):
        if load_type == "full_load":
            return {}, {}

        field = table_info.get("incremental_field") or table_info.get("partition_col")
        field_type = (table_info.get("incremental_field_type") or "datetime").lower()
        start = table_info.get("last_timestamp")
        end = table_info.get("end_timestamp")
        if not field:
            raise ValueError(f"incremental_field is required for {load_type}")
        if load_type == "date_range_load" and (not start or not end):
            raise ValueError("date_range_load requires --last-timestamp and --end-timestamp")
        if not start and not end:
            return {}, {}

        lower_operator = "$gte" if table_info.get("inclusive_boundary", True) else "$gt"
        native_range: dict[str, Any] = {}
        extended_range: dict[str, Any] = {}

        if field_type == "objectid" or field == "_id":
            from bson import ObjectId

            for value, operator in ((start, lower_operator), (end, "$lte")):
                if value is None:
                    continue
                object_id = (
                    ObjectId(value)
                    if isinstance(value, str) and len(value) == 24
                    else ObjectId.from_datetime(self._parse_timestamp(value))
                )
                native_range[operator] = object_id
                extended_range[operator] = {"$oid": str(object_id)}
        elif field_type in {"epoch_sec", "epoch_ms"}:
            multiplier = 1000 if field_type == "epoch_ms" else 1
            for value, operator in ((start, lower_operator), (end, "$lte")):
                if value is not None:
                    epoch = int(self._parse_timestamp(value).timestamp() * multiplier)
                    native_range[operator] = epoch
                    extended_range[operator] = epoch
        else:
            for value, operator in ((start, lower_operator), (end, "$lte")):
                if value is not None:
                    parsed = self._parse_timestamp(value)
                    native_range[operator] = parsed
                    extended_range[operator] = {
                        "$date": parsed.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
                    }

        return {field: native_range}, {field: extended_range}

    @staticmethod
    def _merge_filters(left: dict[str, Any], right: dict[str, Any]):
        if not left:
            return right
        if not right:
            return left
        return {"$and": [left, right]}

    def _build_filters(self, load_type: str, table_info: dict[str, Any]):
        if load_type not in self.VALID_LOAD_TYPES:
            raise ValueError(f"Unsupported load type: {load_type}")
        base_filter = self._parse_filter(
            table_info.get("mongo_filter") or table_info.get("filter")
        )
        native_incremental, extended_incremental = self._incremental_filter(
            load_type, table_info
        )
        return (
            self._merge_filters(base_filter, native_incremental),
            self._merge_filters(base_filter, extended_incremental),
        )

    @staticmethod
    def _projection_stage(projection: Any):
        if not projection:
            return None
        if isinstance(projection, str):
            try:
                projection = json.loads(projection)
            except json.JSONDecodeError:
                projection = [item.strip() for item in projection.split(",") if item.strip()]
        if isinstance(projection, list):
            return {"$project": {field: 1 for field in projection}}
        if isinstance(projection, dict):
            return {"$project": projection}
        raise ValueError("projection must be JSON, a list, or comma-separated field names")

    def get_source_count(self, database: str, collection_name: str, load_type: str, table_info: dict[str, Any]):
        try:
            from pymongo import MongoClient
        except ImportError as exc:
            raise RuntimeError("Install pymongo: pip install pymongo") from exc

        native_filter, _ = self._build_filters(load_type, table_info)
        client = MongoClient(
            self.mongo_uri,
            serverSelectionTimeoutMS=int(self.config.get("server_selection_timeout_ms", 30000)),
        )
        try:
            return client[database][collection_name].count_documents(native_filter)
        finally:
            client.close()

    def extract_table(self, database: str, collection_name: str, load_type: str, table_info: dict[str, Any]):
        from pyspark.sql import functions as F

        _, extended_filter = self._build_filters(load_type, table_info)
        reader = (
            self.spark.read.format("mongodb")
            .option("spark.mongodb.read.connection.uri", self.mongo_uri)
            .option("spark.mongodb.read.database", database)
            .option("spark.mongodb.read.collection", collection_name)
            .option(
                "spark.mongodb.read.partitioner",
                table_info.get(
                    "partitioner",
                    "com.mongodb.spark.sql.connector.read.partitioner.SamplePartitioner",
                ),
            )
            .option(
                "spark.mongodb.read.sampleSize",
                str(table_info.get("sample_size", 5000)),
            )
            .option(
                "spark.mongodb.read.partitionerOptions.partitionSizeMB",
                str(table_info.get("partition_size_mb", 64)),
            )
            .option(
                "spark.mongodb.read.outputExtendedJson",
                str(table_info.get("output_extended_json", False)).lower(),
            )
        )

        if table_info.get("partition_key"):
            reader = reader.option(
                "spark.mongodb.read.partitionerOptions.partitionKey",
                table_info["partition_key"],
            )

        explicit_schema = table_info.get("schema")
        if explicit_schema:
            from pyspark.sql.types import StructType

            reader = reader.schema(StructType.fromDDL(explicit_schema))

        pipeline = []
        if extended_filter:
            pipeline.append({"$match": extended_filter})

        extra_stages = table_info.get("aggregation_stages") or []
        if isinstance(extra_stages, str):
            extra_stages = json.loads(extra_stages)
        pipeline.extend(extra_stages)

        project_stage = self._projection_stage(table_info.get("projection"))
        if project_stage:
            pipeline.append(project_stage)
        if pipeline:
            reader = reader.option("aggregation.pipeline", json.dumps(pipeline))

        logger.info(
            "Reading %s.%s (%s); pipeline=%s",
            database,
            collection_name,
            load_type,
            json.dumps(pipeline),
        )
        df = reader.load()

        if "_id" in df.columns and table_info.get("flatten_object_id", True):
            id_type = dict(df.dtypes).get("_id", "")
            if id_type.startswith("struct<oid:"):
                df = df.withColumn("_id", F.col("_id.oid"))

        if table_info.get("stringify_complex_types", False):
            for field in df.schema.fields:
                if field.dataType.typeName() in {"struct", "array", "map"}:
                    df = df.withColumn(field.name, F.to_json(F.col(field.name)))

        dedup_columns = table_info.get("dedup_columns")
        if isinstance(dedup_columns, str):
            dedup_columns = [column.strip() for column in dedup_columns.split(",") if column.strip()]
        if dedup_columns:
            df = df.dropDuplicates(dedup_columns)

        ist_now = F.from_utc_timestamp(F.current_timestamp(), "Asia/Kolkata")
        return (
            df.withColumn("inserted_date_time", ist_now)
            .withColumn("modified_date_time", F.date_sub(F.to_date(ist_now), 1))
        )


def parse_args():
    parser = argparse.ArgumentParser(description="Test IngestIQ MongoDB extraction locally")
    parser.add_argument("--database", required=True, help="MongoDB database name")
    parser.add_argument("--collection", required=True, help="MongoDB collection name")
    parser.add_argument(
        "--load-type",
        choices=sorted(LocalMongoExtractor.VALID_LOAD_TYPES),
        default="full_load",
    )
    parser.add_argument("--incremental-field")
    parser.add_argument(
        "--incremental-field-type",
        choices=["datetime", "epoch_sec", "epoch_ms", "objectid"],
        default="datetime",
    )
    parser.add_argument("--last-timestamp")
    parser.add_argument("--end-timestamp")
    parser.add_argument("--mongo-filter", help='MongoDB filter as JSON, e.g. \'{"status":"active"}\'')
    parser.add_argument("--projection", help="Comma-separated fields or JSON projection")
    parser.add_argument("--schema-ddl", help="Optional Spark schema in DDL form")
    parser.add_argument("--read-preference", default="secondaryPreferred")
    parser.add_argument("--output", default="./mongo-local-output", help="Local Parquet output path")
    parser.add_argument("--show-rows", type=int, default=10)
    parser.add_argument("--connector-package", default=DEFAULT_CONNECTOR)
    return parser.parse_args()


def main():
    args = parse_args()
    try:
        from pyspark.sql import SparkSession
    except ImportError as exc:
        raise SystemExit("Install PySpark first: pip install pyspark") from exc

    spark = (
        SparkSession.builder.master("local[*]")
        .appName("IngestIQ-Local-Mongo-Test")
        .config("spark.jars.packages", args.connector_package)
        .config("spark.sql.parquet.int96RebaseModeInWrite", "LEGACY")
        .config("spark.sql.parquet.datetimeRebaseModeInWrite", "LEGACY")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    table_info = {
        "incremental_field": args.incremental_field,
        "incremental_field_type": args.incremental_field_type,
        "last_timestamp": args.last_timestamp,
        "end_timestamp": args.end_timestamp,
        "mongo_filter": args.mongo_filter,
        "projection": args.projection,
        "schema": args.schema_ddl,
    }

    extractor = LocalMongoExtractor(spark, {"read_preference": args.read_preference})
    try:
        source_count = extractor.get_source_count(
            args.database, args.collection, args.load_type, table_info
        )
        dataframe = extractor.extract_table(
            args.database, args.collection, args.load_type, table_info
        )
        extracted_count = dataframe.count()

        logger.info("Source documents: %d; extracted documents: %d", source_count, extracted_count)
        dataframe.printSchema()
        dataframe.show(args.show_rows, truncate=False)
        dataframe.write.mode("overwrite").parquet(args.output)
        logger.info("Wrote Parquet output to %s", args.output)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
