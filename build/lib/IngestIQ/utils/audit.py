"""
IngestIQ Audit Manager - Redshift Data API Audit Logging
"""

import boto3
import time
from IngestIQ.utils.secrets import SecretsManager


class AuditManager:

    def __init__(self, config):

        self.host = config["redshift_host"]

        # Extract ClusterIdentifier from host (e.g. redshift-cluster-1.xxx )
        self.cluster_identifier = self.host.split(".")[0]

        self.database = config["redshift_database"]

        # Fetch credentials from Secrets Manager at runtime to get the username
        secret_name = config.get(
            "redshift_secret_name",
            "redshift-credentials"
        )

        cloud_provider = config.get(
            "cloud_provider",
            "aws"
        )

        self.region = config.get(
            "region",
            "ap-south-1"
        )

        secrets = SecretsManager(
            cloud_provider,
            self.region
        )

        creds = secrets.get_secret(secret_name)

        # DbUser is needed for Redshift Data API
        self.user = creds["username"]

        self.redshift = boto3.client(
            "redshift-data",
            region_name=self.region
        )

    def insert_audit_records(self, audit_records):
        sql_statements = []

        for record in audit_records:
            err_reason_val = "NULL"
            if record["err_reason"]:
                reason_escaped = record["err_reason"].replace("'", "''")
                err_reason_val = f"'{reason_escaped}'"

            glue_job_run_id_val = "NULL"
            if record["glue_job_run_id"]:
                glue_job_run_id_val = f"'{record['glue_job_run_id']}'"

            load_timestamp_val = "NULL"
            if record["load_timestamp"]:
                load_timestamp_val = f"'{record['load_timestamp']}'"

            sql = f"""
            INSERT INTO logging.bronze_audit_table
            (
                source,
                table_name,
                source_count,
                target_count,
                count_difference,
                run_status,
                load_timestamp,
                err_reason,
                glue_job_run_id
            )
            VALUES
            (
                '{record["source"]}',
                '{record["table_name"]}',
                {record["source_count"]},
                {record["target_count"]},
                {record["count_difference"]},
                '{record["run_status"]}',
                {load_timestamp_val},
                {err_reason_val},
                {glue_job_run_id_val}
            );
            """
            sql_statements.append(sql.strip())

        # Chunk statements into batches of 10 to stay well under the 200 KB query limit
        batch_size = 10
        for i in range(0, len(sql_statements), batch_size):
            chunk = sql_statements[i:i + batch_size]
            batch_sql = "BEGIN;\n" + "\n".join(chunk) + "\nCOMMIT;"

            print(f"Executing audit batch {i//batch_size + 1} via Data API...")
            response = self.redshift.execute_statement(
                ClusterIdentifier=self.cluster_identifier,
                Database=self.database,
                DbUser=self.user,
                Sql=batch_sql
            )

            statement_id = response["Id"]

            # Wait for this batch to finish
            while True:
                status = self.redshift.describe_statement(Id=statement_id)
                state = status["Status"]
                if state in ["FINISHED", "FAILED", "ABORTED"]:
                    print(f"Audit Batch Status : {state}")
                    if state != "FINISHED":
                        raise Exception(status)
                    break
                time.sleep(2)

    # ------------------------------------------------------------------
    # NEW: Real-Time Table Run Monitor  (logging.bronze_table_run_monitor)
    # ------------------------------------------------------------------

    def insert_monitor_start(self, table_name, glue_job_run_id, database_name):
        """
        Insert an IN_PROGRESS row into logging.bronze_table_run_monitor at the
        very start of table processing.  Returns the UUID run_id so that the
        caller can later UPDATE the same row via update_monitor_end().

        This call is fire-and-forget: any exception only prints a WARNING and
        does NOT interrupt the main ingestion flow.
        """
        import uuid
        run_id = str(uuid.uuid4())
        try:
            glue_job_run_id_val = f"'{glue_job_run_id}'" if glue_job_run_id else "NULL"
            # Escape single-quotes in table_name just in case
            table_name_esc = table_name.replace("'", "''")
            database_name_esc = database_name.replace("'", "''")

            sql = (
                "INSERT INTO logging.bronze_table_run_monitor "
                "(run_id, source, table_name, glue_job_run_id, status, start_time) "
                "VALUES "
                f"('{run_id}', '{database_name_esc}', '{table_name_esc}', "
                f"{glue_job_run_id_val}, 'IN_PROGRESS', GETDATE());"
            )

            response = self.redshift.execute_statement(
                ClusterIdentifier=self.cluster_identifier,
                Database=self.database,
                DbUser=self.user,
                Sql=sql
            )
            statement_id = response["Id"]

            while True:
                status_resp = self.redshift.describe_statement(Id=statement_id)
                state = status_resp["Status"]
                if state in ["FINISHED", "FAILED", "ABORTED"]:
                    if state != "FINISHED":
                        print(
                            f"WARNING: Monitor start INSERT {state} for "
                            f"{table_name}: {status_resp.get('Error', '')}"
                        )
                    break
                time.sleep(1)

        except Exception as e:
            print(f"WARNING: Could not insert monitor start record for {table_name}: {str(e)}")

        return run_id

    def update_monitor_end(
        self,
        run_id,
        status,
        source_count,
        target_count,
        count_difference,
        load_timestamp,
        err_reason
    ):
        """
        UPDATE the IN_PROGRESS row in logging.bronze_table_run_monitor with
        the final status, end_time, and counts once table processing completes.

        This call is fire-and-forget: any exception only prints a WARNING and
        does NOT interrupt the main ingestion flow.
        """
        if not run_id:
            return
        try:
            err_val = "NULL"
            if err_reason:
                escaped = str(err_reason).replace("'", "''")
                err_val = f"'{escaped}'"

            load_ts_val = "NULL"
            if load_timestamp:
                load_ts_val = f"'{load_timestamp}'"

            src  = source_count     if source_count     is not None else 0
            tgt  = target_count     if target_count     is not None else 0
            diff = count_difference if count_difference is not None else 0

            sql = (
                "UPDATE logging.bronze_table_run_monitor SET "
                f"status           = '{status}', "
                "end_time         = GETDATE(), "
                f"source_count     = {src}, "
                f"target_count     = {tgt}, "
                f"count_difference = {diff}, "
                f"load_timestamp   = {load_ts_val}, "
                f"err_reason       = {err_val} "
                f"WHERE run_id = '{run_id}';"
            )

            response = self.redshift.execute_statement(
                ClusterIdentifier=self.cluster_identifier,
                Database=self.database,
                DbUser=self.user,
                Sql=sql
            )
            statement_id = response["Id"]

            while True:
                status_resp = self.redshift.describe_statement(Id=statement_id)
                state = status_resp["Status"]
                if state in ["FINISHED", "FAILED", "ABORTED"]:
                    if state != "FINISHED":
                        print(
                            f"WARNING: Monitor end UPDATE {state} for "
                            f"run_id={run_id}: {status_resp.get('Error', '')}"
                        )
                    break
                time.sleep(1)

        except Exception as e:
            print(f"WARNING: Could not update monitor end record for run_id={run_id}: {str(e)}")
