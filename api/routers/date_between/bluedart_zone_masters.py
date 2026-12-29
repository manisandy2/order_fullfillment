"""
This module defines the function to fetch data from the bluedart_zone_masters table between
specific dates, process it in chunks, and append it to the target table. It includes
error handling for chunk processing and memory management to ensure efficient execution.
"""
from datetime import datetime
import gc
from core.between_date import MysqlCatalog
from date_between.utility import  (
    get_last_date_value,
    yesterday,
    validate_date_range,
    load_table_identifier,
    fetch_mysql_date_range,
    clean_rows,
    schema,
    process_chunk,
    check_memory_limit,
    handle_failed_chunks,
    get_memory_mb,
)
from schemas.iceberg.bluedart_zone_masters_schema import (
    BOOLEAN_FIELDS,
    FIELD_OVERRIDES,
    TIMESTAMP_FIELDS,
)

import tomli


def load_config():
    """Load TOML configuration."""
    with open("config.toml", "rb") as f:
        return tomli.load(f)


def bluedart_zone_masters_between_date():
    """
    Fetches bluedart_zone_masters data between the last created_at timestamp and yesterday's date,
    processes it in chunks, and appends it to the target table.
    """
    # namespace = "order_fulfillment"
    # table_name = "bluedart_zone_masters"
    # dbname = "bluedart_zone_masters"
    # chunk_size = 1000
    config = load_config()["bluedart_zone_masters"]

    namespace = config["namespace"]
    table_name = config["table_name"]
    dbname = config["dbname"]
    chunk_size = config["chunk_size"]

    print("namespace:", namespace)
    print("table_name:", table_name)
    print("dbname:", dbname)
    print("chunk_size:", chunk_size)

    last_val = get_last_date_value(namespace, table_name, "created_at")

    if not last_val["last_value"]:
        return {"status": "NO_EXISTING_DATA"}

    start_date = datetime.fromisoformat(last_val["last_value"])
    end_date = yesterday()

    validate_date_range(start_date, end_date)
    tbl = load_table_identifier(namespace, table_name)


    success_chunks = 0
    failed_chunks = []

    with MysqlCatalog() as mysql:
        rows = fetch_mysql_date_range(
            mysql_client=mysql,
            dbname=dbname,
            fetch_fn=mysql.get_bluedart_zone_masters_date_between,
            start_date=start_date,
            end_date=end_date,
        )

    if not rows:
        return {
            "status": "NO_DATA",
            "rows_fetched": 0,
            "start_date": start_date,
            "end_date": end_date,
        }

    clean_rows(
        rows,
        boolean_fields=BOOLEAN_FIELDS,
        timestamps_fields=TIMESTAMP_FIELDS,
        # date_fields=DATE_FIELDS,
        field_overrides=FIELD_OVERRIDES,
    )

    _, arrow_schema = schema(rows[0], FIELD_OVERRIDES)

    chunks = [rows[i : i + chunk_size] for i in range(0, len(rows), chunk_size)]

    success_chunks = 0
    failed_chunks = []

    for idx, chunk in enumerate(chunks):
        try:
            check_memory_limit(3000)
            arrow_table = process_chunk(chunk, arrow_schema)
            tbl.append(arrow_table)
            success_chunks += 1
            # 🔥 Cleanup immediately
            del arrow_table
            gc.collect()
            # 🔥 Memory check after cleanup
            check_memory_limit(3000)

        except (RuntimeError, ValueError, TypeError) as e:
            failed_chunks.append(
                {
                    "chunk_index": idx,
                    "chunk_data": chunk,
                    "error": str(e),
                }
            )

    append_errors = handle_failed_chunks(
        table_name=table_name,
        failed_chunks=failed_chunks,
        error_type="CHUNK_PROCESS_OR_APPEND_FAILED",
    )

    return {
        "rows_fetched": len(rows),
        "start_date": start_date,
        "end_date": end_date,
        "chunks_total": len(chunks),
        "chunks_failed": len(failed_chunks),
        "append_errors": append_errors,
        "status": "COMPLETED",
    }


def run():
    """Entry point for the script."""
    return bluedart_zone_masters_between_date()


if __name__ == "__main__":
    print(f"🧠 Initial Memory: {get_memory_mb()} MB")
    print(run())
    print(f"🧠 Final Memory: {get_memory_mb()} MB")
