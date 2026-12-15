"""
IngestIQ ETL Job - Database to S3 / Redshift Audit
"""

from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from zoneinfo import ZoneInfo

from IngestIQ.engine.extractor import DataExtractor
from IngestIQ.engine.api_extractor import ApiExtractor
from IngestIQ.engine.loader import DataLoader

from IngestIQ.utils.metadata import MetadataManager
from IngestIQ.utils.audit import AuditManager


def _safe_timestamp(ts):
    """
    Return ts if it is a non-empty string, otherwise fall back to
    current IST time. Prevents NULL from being inserted into Redshift
    when update_timestamp() returns None (e.g. no incremental columns).
    """
    if ts:
        return ts
    return datetime.now(
        ZoneInfo("Asia/Kolkata")
    ).strftime("%Y-%m-%d %H:%M:%S.%f")


# Column exclusion mapping — tables with heavy/sensitive columns
# Full data goes to archived_col/ path, slim data (without these cols) to main target
COLUMN_EXCLUSIONS = {
    "JANA_PROD.TS_EXT_API_CALLING": ["BODY", "RES_MSG"],
    "JANA_PROD.FA_LOAN_REQUEST_DOCUMENTS": ["ENCODED_DATA"],
    "JFSIVANII.IVANII_VPAS": ["QR_CODE_BASE64"],
    "PBOLIVEPROD.PBO_API_CALL_AUDIT_TRAIL_DTL": ["REQUEST_OBJ", "RESPONSE_OBJ"],
    "RIB_APP_USER.FND_PUSH_NOTFICATION": ["FILE_UPLOAD"],
    "JFS_ODS.LOS_TPT_TECHNICAL": ["TECH_FILE"],
    "LENDPROD.HL_PERSONAL_DISCUSSION": [
        "HLPD_REMARKS",
        "HLPD_MITIGATES",
        "HLPD_CHALLENGES",
        "HLPD_BREIF_CASE_DETAIL_CLOB",
        "HLPD_FAT_DETAILS",
        "HLPDS_FAT_DETAILS",
    ],
    "LENDPROD.HL_PERSONAL_DISCUSSION_SAL": [
        "HLPDS_REMARKS",
        "HLPDS_MITIGATES",
        "HLPDS_CHALLENGES",
        "HLPDS_BREIF_CASE_DETAIL",
        "HLPDS_BREIF_CASE_DETAIL_CLOB",
        "HLPDS_FAT_DETAILS",
        "HLPD_REMARKS",
        "HLPD_MITIGATES",
        "HLPD_CHALLENGES",
        "HLPD_BREIF_CASE_DETAIL_CLOB",
        "HLPD_FAT_DETAILS",
    ],
    "LENDPROD.LPCOM_DEVIATION": ["LD_REMARKS"],
    "LENDPROD.LPCOM_PROPOSAL": ["LP_APPROVED_COMMENT"],
    "FOSLIAB.LEAD_CONTROL_DETAILS": ["DEDUP_OBJECT", "AML_OBJECT"],
    "FOSPROD.AGRI_CAPTURE": ["BUSINESS_PROOF", "AGRI_CONSENT_FORM", "AGRI_PROOF"],
    "RAPID_MULTICOLLATERAL.AUTOMOBILE_VALUATION": ["average_valuation_amount", "vendor_lead_id"],
    "JANA_API_SPON.MANDATEBEAN": ["MANDATEREQUEST", "MANDATERESPONSE"],
}


class ETLJob:

    def __init__(self, config):

        self.config = config

        source_type = config.get(
            "source_type", ""
        ).lower()

        if source_type in [
            "mysql",
            "postgresql",
            "oracle",
            "sqlserver",
            "db2"
        ]:
            self.extractor = DataExtractor(config)

        elif source_type == "api":
            self.extractor = ApiExtractor(config)

        else:
            raise ValueError(
                f"Unsupported source type: {source_type}"
            )

        self.loader = DataLoader(config)
        self.metadata = MetadataManager(config)
<<<<<<< HEAD
        # self.audit = AuditManager(config)
=======
        self.audit = AuditManager(config)
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0

    def execute(self):
        """Execute ETL job with multi-threading."""

        tables = self.metadata.get_tables_to_process()

        print(f"TABLES TO PROCESS: {tables}")

        results = []
        audit_records = []
        successful_full_load_tables = []

        thread_count = self.config.get("thread_count", 4)

        # Glue auto-injects JOB_RUN_ID — no job parameter needed
        glue_job_run_id = self.config.get("job_run_id", None)

        with ThreadPoolExecutor(max_workers=thread_count) as executor:

            futures = {
                executor.submit(
                    self._process_table, table, glue_job_run_id
                ): table
                for table in tables
            }

            for future in as_completed(futures):

                table = futures[future]

                try:

                    result = future.result()

                    results.append(result)

                    audit_records.append(result["audit_record"])

                    # Convert full_load -> cdc_load if:
                    # - filter is present (standard incremental tables), OR
                    # - query_path is present (custom S3 query tables), EXCEPT if there's no filter and the load strategy is truncate_insert
                    is_incremental = False
                    
                    has_filter = result.get("filter") is not None and str(result.get("filter")).strip() != ""
                    has_query_path = result.get("query_path") is not None and str(result.get("query_path")).strip() != ""
                    
                    if has_filter:
                        is_incremental = True
                    elif has_query_path:
                        load_strategy = self.metadata.get_redshift_load_strategy(result["table"])
                        is_truncate_insert = load_strategy is not None and load_strategy.strip().lower() == "truncate_insert"
                        if not is_truncate_insert:
                            is_incremental = True

                    if (
                        result["status"] == "SUCCESS"
                        and result["load_type"] == "full_load"
                        and is_incremental
                    ):
                        successful_full_load_tables.append(
                            {
                                "database_name": self.config["database_name"],
                                "table_name": result["table"]
                            }
                        )

                except Exception as e:

                    # Monitor: Mark table as FAILED
                    # run_id was stored in table_info["_run_id"] at the start of _process_table
                    _failed_run_id = table.get("_run_id")
<<<<<<< HEAD
                    # if _failed_run_id:
                    #     self.audit.update_monitor_end(
                    #         _failed_run_id, "FAILED", 0, 0, 0, None, str(e)
                    #     )
=======
                    if _failed_run_id:
                        self.audit.update_monitor_end(
                            _failed_run_id, "FAILED", 0, 0, 0, None, str(e)
                        )
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0

                    print(f" FAILED processing table {table['table_name']}: {str(e)}")

                    import traceback
                    traceback.print_exc()

                    audit_records.append(
                        {
                            "source": self.config["database_name"],
                            "table_name": table["table_name"],
                            "source_count": 0,
                            "target_count": 0,
                            "count_difference": 0,
                            "run_status": "FAILED",
                            "load_timestamp": None,
                            "err_reason": str(e),
                            "glue_job_run_id": glue_job_run_id
                        }
                    )

                    results.append(
                        {
                            "table": table["table_name"],
                            "status": "FAILED",
                            "error": str(e)
                        }
                    )

        # ---------------------------------
        # Update load type full_load -> cdc_load
        # ---------------------------------

        if successful_full_load_tables:
            print(
                f"Updating load type for "
                f"{len(successful_full_load_tables)} table(s)"
            )
            self.metadata.update_load_type(successful_full_load_tables)

        # ---------------------------------
        # Insert audit records into Redshift
        # ---------------------------------

<<<<<<< HEAD
        # if audit_records:
        #     print(f"Inserting {len(audit_records)} audit record(s)")
        #     try:
        #         self.audit.insert_audit_records(audit_records)
        #     except Exception as e:
        #         print(f" Redshift Audit insertion failed: {str(e)}")
        #         import traceback
        #         traceback.print_exc()
        #         raise
=======
        if audit_records:
            print(f"Inserting {len(audit_records)} audit record(s)")
            try:
                self.audit.insert_audit_records(audit_records)
            except Exception as e:
                print(f" Redshift Audit insertion failed: {str(e)}")
                import traceback
                traceback.print_exc()
                raise
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0

        # ---------------------------------
        # Final Job Execution Summary
        # ---------------------------------
        successful_list = [r for r in results if r.get("status") in ("SUCCESS", "SKIPPED")]
        failed_list     = [r for r in results if r.get("status") == "FAILED"]

        print("\n" + "=" * 100)
        print("                                INGESTIQ JOB SUMMARY                                ")
        print("=" * 100)
        print(f"Database               : {self.config.get('database_name')}")
        print(f"Total Tables Processed : {len(tables)}")
        print(f"✅ Successful / Skipped : {len(successful_list)}")
        print(f"❌ Failed Tables        : {len(failed_list)}")
        print("-" * 100)

        if successful_list:
            print("\n--- ✅ SUCCESSFUL / SKIPPED TABLES ---")
            for item in successful_list:
                status_icon = "⏩ SKIPPED (0 rows)" if item.get("status") == "SKIPPED" else "✅ SUCCESS"
                rows = item.get("rows", 0)
                print(f"  • {item['table']:<45} | Status: {status_icon:<20} | Rows: {rows}")

        if failed_list:
            print("\n--- ❌ FAILED TABLES & ERROR DETAILS ---")
            for idx, item in enumerate(failed_list, 1):
                print(f"\n  [{idx}] Table : {item['table']}")
                print(f"      Error : {item.get('error')}")

        print("\n" + "=" * 100 + "\n")
        import sys
        sys.stdout.flush()

        if failed_list:
            db_name = self.config.get("database_name", "").strip().upper()
            fatal_failures = []
            for item in failed_list:
                err_msg = item.get("error", "")
                is_lp_or_lp_il = db_name in ("LP", "LP-IL")
                
                # Check if the error is a "table not found" error
                err_lower = str(err_msg).lower()
                table_not_found_patterns = [
                    "ora-00942",
                    "table or view does not exist",
                    "doesn't exist",
                    "does not exist",
                    "invalid object name",
                    "sqlcode=-204",
                    "sqlstate=42704"
                ]
                is_table_not_found = any(p in err_lower for p in table_not_found_patterns)
                
                if is_lp_or_lp_il and is_table_not_found:
                    print(f"INFO: Table {item['table']} not found in source '{db_name}'. Skipping fatal error raise as per config.")
                    continue
                
                fatal_failures.append(item)

            if fatal_failures:
                failed_tables_names = [item['table'] for item in fatal_failures]
                raise Exception(f"Ingestion failed for the following table(s): {', '.join(failed_tables_names)}")

        return results

    def _process_table(self, table_info, glue_job_run_id):
        """Process a single table."""

        table_name = table_info["table_name"]
        load_type = table_info["load_type"]

        print(f"Processing table: {table_name}")

        # ---------------------------------
        # Monitor: Mark table as IN_PROGRESS
        # run_id is stored in table_info so the execute() except block
        # can also call update_monitor_end for FAILED cases.
        # ---------------------------------
<<<<<<< HEAD
        # run_id = self.audit.insert_monitor_start(
        #     table_name, glue_job_run_id, self.config["database_name"]
        # )
        # table_info["_run_id"] = run_id
=======
        run_id = self.audit.insert_monitor_start(
            table_name, glue_job_run_id, self.config["database_name"]
        )
        table_info["_run_id"] = run_id
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0

        # ---------------------------------
        # source_count: COUNT(*) directly on source DB
        # Same filter logic as extract_table — no extra scan of Spark data
        # ---------------------------------

        # 1. Source count before extraction starts (query DB once)
        source_count = self.extractor.get_source_count(
            table_name, load_type, table_info
        )

        # ---------------------------------
        # Extract
        # ---------------------------------

        df = self.extractor.extract_table(
            table_name,
            load_type,
            table_info
        )

        # ---------------------------------
        # Cache DataFrame immediately
        # ---------------------------------
        if df is not None:
            df = df.cache()

        # ---------------------------------
        # target_count: df.count() materializes the cache
        # This reads the source database exactly once!
        # ---------------------------------
        target_count = 0 if df is None else df.count()

        print(f"Source rows (DB): {source_count} | Target rows (Spark): {target_count}")

        count_difference = source_count - target_count

        # ---------------------------------
        # Skip empty extractions
        # ---------------------------------

        if target_count == 0:
            if df is not None:
                df.unpersist()  # Free Spark memory cache immediately

            if self._should_archive(table_name, load_type):
                print(
                    f"{table_name}: 0 rows fetched — archiving existing S3 data before skipping write."
                )
                self.loader.archive_existing_data(table_name, load_type)
                if self.config.get("database_name", "").strip().upper() == "OGL" or (table_info.get("query_path") and str(table_info.get("query_path")).strip() != ""):
                    try:
                        self.loader.delete_query_path_data(table_name)
                    except Exception as qe:
                        print(f"WARNING: Failed to delete query_path data for {table_name}: {str(qe)}")

            refresh_ts = _safe_timestamp(
<<<<<<< HEAD
                self.metadata.update_timestamp(table_name, df,table_info)
            )

            self.metadata.update_row_counts(table_name, 0, load_type,table_info)

            # Monitor: Mark table as SKIPPED
            # self.audit.update_monitor_end(
            #     run_id, "SKIPPED", source_count, 0, count_difference, refresh_ts, None
            # )
=======
                self.metadata.update_timestamp(table_name, df)
            )

            self.metadata.update_row_counts(table_name, 0, load_type)

            # Monitor: Mark table as SKIPPED
            self.audit.update_monitor_end(
                run_id, "SKIPPED", source_count, 0, count_difference, refresh_ts, None
            )
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0

            return {
                "table": table_name,
                "status": "SKIPPED",
                "rows": 0,
                "load_type": load_type,
                "filter": table_info.get("filter"),
                "query_path": table_info.get("query_path"),
                "audit_record": {
                    "source": self.config["database_name"],
                    "table_name": table_name,
                    "source_count": source_count,
                    "target_count": 0,
                    "count_difference": count_difference,
                    "run_status": "SKIPPED",
                    "load_timestamp": refresh_ts,
                    "err_reason": None,
                    "glue_job_run_id": glue_job_run_id
                }
            }

        if self._should_archive(table_name, load_type):
            self.loader.archive_existing_data(table_name, load_type)

        # ---------------------------------
        # Column Exclusion Logic (Case-Insensitive)
        # ---------------------------------
        excluded_cols = []
        for tbl_pattern, cols in COLUMN_EXCLUSIONS.items():
            if tbl_pattern.strip().upper() == table_name.strip().upper():
                excluded_cols = cols
                break

        if excluded_cols:
            print(f"Column exclusion active for {table_name}: excluding {excluded_cols}")

            # Archive existing archived_col data (full_load only)
            if load_type == "full_load":
                self.loader.archive_existing_archived_col_data(table_name)

            # Write FULL data (all columns) to archived_col/ path
            print(f"Writing FULL data to archived_col for {table_name}....")
            self.loader.load_to_archived_col(df, table_name, load_type)

            # Match and drop columns from DataFrame case-insensitively
            excluded_upper = {c.strip().upper() for c in excluded_cols}
            cols_to_drop = [c for c in df.columns if c.strip().upper() in excluded_upper]
            df_slim = df.drop(*cols_to_drop)
            print(f"Dropped columns {cols_to_drop} for main target")
        else:
            df_slim = df

        # ---------------------------------
        # Write to S3 (Reads directly from Spark cache, NOT the database!)
        # ---------------------------------

        print(f"Writing to S3 for {table_name}....")
<<<<<<< HEAD
        prefix=table_info.get("prefix")

        self.loader.load_to_storage(df_slim, table_name, load_type,prefix)
=======

        self.loader.load_to_storage(df_slim, table_name, load_type)
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0

        print(f"Completed writing to S3 for table: {table_name}")

        # ---------------------------------
        # Dual-Write to query_path/ for OGL Database
        # ---------------------------------
        if self.config.get("database_name", "").strip().upper() == "OGL" or (table_info.get("query_path") and str(table_info.get("query_path")).strip() != ""):
            try:
                print(f"OGL database detected — updating query_path/ for {table_name}...")
                self.loader.delete_query_path_data(table_name)
                self.loader.load_to_query_path(df_slim, table_name, load_type)
            except Exception as qe:
                print(f"WARNING: Failed to write to query_path for {table_name}: {str(qe)}")

        # ---------------------------------
        # Update metadata
        # ---------------------------------

        refresh_ts = _safe_timestamp(
<<<<<<< HEAD
            self.metadata.update_timestamp(table_name, df,table_info)
        )

        self.metadata.update_row_counts(table_name, target_count, load_type,table_info)
=======
            self.metadata.update_timestamp(table_name, df)
        )

        self.metadata.update_row_counts(table_name, target_count, load_type)
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0

        # ---------------------------------
        # Free memory cache
        # ---------------------------------

        df.unpersist()

        # Monitor: Mark table as SUCCESS
<<<<<<< HEAD
        # self.audit.update_monitor_end(
        #     run_id, "SUCCESS", source_count, target_count, count_difference, refresh_ts, None
        # )
=======
        self.audit.update_monitor_end(
            run_id, "SUCCESS", source_count, target_count, count_difference, refresh_ts, None
        )
>>>>>>> 7041f6fcad2ac0b931f866f87cfa91775ed749b0

        return {
            "table": table_name,
            "status": "SUCCESS",
            "rows": target_count,
            "load_type": load_type,
            "filter": table_info.get("filter"),
            "query_path": table_info.get("query_path"),
            "incremental_cols": table_info.get("incremental_cols", []),
            "audit_record": {
                "source": self.config["database_name"],
                "table_name": table_name,
                "source_count": source_count,
                "target_count": target_count,
                "count_difference": count_difference,
                "run_status": "SUCCESS",
                "load_timestamp": refresh_ts,
                "err_reason": None,
                "glue_job_run_id": glue_job_run_id
            }
        }

    def _should_archive(self, table_name, load_type):
        """
        Decide whether to archive existing S3 data before writing.

        - full_load  : always archive.
        - cdc_load   : archive only if the Redshift load_strategy for this
                       table (in TABLE_BRONZE_TO_REDSHIFT_MAPPING) is one of
                       'insert', 'insert_if_not_exist', or 'upsert'.
                       Otherwise skip archiving.
        """
        ARCHIVE_STRATEGIES = {"insert", "insert_if_not_exist", "upsert"}

        if load_type == "full_load":
            return True

        if load_type == "cdc_load":
            load_strategy = self.metadata.get_redshift_load_strategy(table_name)
            if load_strategy and load_strategy.lower() in ARCHIVE_STRATEGIES:
                print(
                    f"{table_name}: cdc_load with Redshift strategy "
                    f"'{load_strategy}' → archiving enabled"
                )
                return True
            print(
                f"{table_name}: cdc_load with Redshift strategy "
                f"'{load_strategy}' → archiving skipped"
            )
            return False

        return False