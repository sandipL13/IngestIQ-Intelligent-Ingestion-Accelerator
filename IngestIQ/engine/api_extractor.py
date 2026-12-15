"""
IngestIQ API Extractor
"""

import requests
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, current_date, date_sub, lit, from_utc_timestamp, to_date
from IngestIQ.utils.secrets import SecretsManager


class ApiExtractor:

    def __init__(self, config):
        self.config = config
        self.spark = (
            SparkSession.builder
            .config("spark.sql.parquet.int96RebaseModeInWrite", "LEGACY")
            .config("spark.sql.parquet.datetimeRebaseModeInWrite", "LEGACY")
            .config("spark.sql.parquet.int96RebaseModeInRead", "LEGACY")
            .config("spark.sql.parquet.datetimeRebaseModeInRead", "LEGACY")
            .getOrCreate()
        )

        self.secrets = SecretsManager(
            config.get("cloud_provider", "aws")
        )

        self.credentials = self._get_credentials()

    def _get_credentials(self):

        secret_name = self.config.get(
            "secret_name",
            "api_credentials"
        )

        return self.secrets.get_secret(secret_name)

    def extract_table(self, table_name, load_type, table_info):

        records = self._extract_data(
            table_name,
            load_type,
            table_info
        )

        if not records:
            return None

        df = self.spark.createDataFrame(records)

        df = (
<<<<<<< HEAD
            df.withColumn("inserted_date_time", from_utc_timestamp(current_timestamp(), "Asia/Kolkata"))
              .withColumn("modified_date_time", date_sub(to_date(from_utc_timestamp(current_timestamp(), "Asia/Kolkata")), 1))
=======
            df.withColumn("insert_timestamp", from_utc_timestamp(current_timestamp(), "Asia/Kolkata"))
              .withColumn("business_date", date_sub(to_date(from_utc_timestamp(current_timestamp(), "Asia/Kolkata")), 1))
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0
        )

        db_name = self.config.get("database_name", "")
        if db_name.upper() in ["LP", "LP-IL"]:
            df = df.withColumn("server_name", lit(db_name))

        return df

    def _extract_data(
        self,
        table_name,
        load_type,
        table_info
    ):

        endpoint = table_info["endpoint"]

        url = (
            self.config["base_url"]
            + endpoint
        )

        headers = self._get_headers()

        params = self._build_params(
            load_type,
            table_info
        )

        all_records = []

        page = 1

        while True:

            params["page"] = page

            response = requests.get(
                url,
                headers=headers,
                params=params,
                timeout=300
            )

            response.raise_for_status()

            payload = response.json()

            records = payload.get(
                "data",
                payload
            )

            if not records:
                break

            all_records.extend(records)

            if not self._has_next_page(
                payload,
                records,
                table_info
            ):
                break

            page += 1

        return all_records

    def _build_params(
        self,
        load_type,
        table_info
    ):

        params = {}

        if load_type == "cdc_load":

            last_timestamp = table_info.get(
                "last_timestamp"
            )

            incremental_field = table_info.get(
                "incremental_field"
            )

            if (
                last_timestamp
                and incremental_field
            ):

                params[incremental_field] = (
                    last_timestamp
                )

        return params

    def _get_headers(self):

        auth_type = self.config.get(
            "auth_type",
            "bearer"
        ).lower()

        if auth_type == "bearer":

            return {
                "Authorization":
                    f"Bearer {self.credentials['token']}",
                "Content-Type":
                    "application/json"
            }

        elif auth_type == "apikey":

            return {
                "x-api-key":
                    self.credentials["api_key"],
                "Content-Type":
                    "application/json"
            }

        return {
            "Content-Type":
                "application/json"
        }

    def _has_next_page(
        self,
        payload,
        records,
        table_info
    ):

        pagination_type = table_info.get(
            "pagination_type",
            "page"
        )

        if pagination_type == "page":

            page_size = table_info.get(
                "page_size",
                1000
            )

            return len(records) >= page_size

        elif pagination_type == "token":

            return payload.get("nextPageToken")

        return False