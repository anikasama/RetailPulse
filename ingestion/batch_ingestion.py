"""
RetailPulse batch ingestion engine.

Reads the nine Olist source CSV files,
validates their schemas, and writes Bronze Parquet files.

Each execution creates a unique ingestion run.
Existing runs are never overwritten.
"""

import argparse
import json

from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from config.logging_config import setup_logging
from config.settings import (
    BRONZE_DATA_DIR,
    RAW_DATA_DIR,
    create_project_directories,
    validate_settings,
)

from ingestion.config import (
    BRONZE_METADATA_COLUMNS,
    DEFAULT_CHUNK_SIZE,
    PARQUET_COMPRESSION,
)

from ingestion.data_loader import (
    read_csv_in_chunks,
    validate_source_directory,
)


logger = setup_logging("retailpulse.ingestion")


def create_run_id() -> str:
    """Generate a unique UTC ingestion run identifier."""

    return datetime.now(timezone.utc).strftime(
        "%Y%m%dT%H%M%S%fZ"
    )


def write_manifest(
    manifest_path: Path,
    manifest: dict,
) -> None:
    """Write a JSON manifest atomically."""

    manifest_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    temporary_path = manifest_path.with_suffix(".tmp")

    with temporary_path.open("w", encoding="utf-8") as file:
        json.dump(
            manifest,
            file,
            indent=4,
            ensure_ascii=False,
        )

    temporary_path.replace(manifest_path)


def ingest_dataset(
    dataset_name: str,
    source_file: Path,
    output_root: Path,
    run_id: str,
    chunk_size: int,
) -> dict:
    """
    Ingest one source dataset into its Bronze directory.

    Returns statistics for the ingestion manifest.
    """

    logger.info(
        "Starting ingestion for dataset: %s",
        dataset_name,
    )

    run_directory = (
        output_root
        / dataset_name
        / f"run_id={run_id}"
    )

    run_directory.mkdir(
        parents=True,
        exist_ok=False,
    )

    total_rows = 0
    total_chunks = 0

    for chunk_number, chunk in enumerate(
        read_csv_in_chunks(source_file, chunk_size),
        start=1,
    ):

        if chunk.empty:
            continue

        ingestion_timestamp = datetime.now(
            timezone.utc
        ).isoformat()

        # Add Bronze metadata without modifying source fields.
        chunk["_ingested_at"] = ingestion_timestamp
        chunk["_source_file"] = source_file.name
        chunk["_batch_id"] = run_id

        if list(chunk.columns[-len(BRONZE_METADATA_COLUMNS):]) != (
            BRONZE_METADATA_COLUMNS
        ):
            raise ValueError(
                f"Bronze metadata validation failed for {dataset_name}"
            )

        output_file = (
            run_directory
            / f"part-{chunk_number:05d}.parquet"
        )

        temporary_file = output_file.with_suffix(
            ".parquet.tmp"
        )

        try:
            chunk.to_parquet(
                temporary_file,
                engine="pyarrow",
                compression=PARQUET_COMPRESSION,
                index=False,
            )

            # Publish only after the Parquet write succeeds.
            temporary_file.replace(output_file)

        except Exception:
            temporary_file.unlink(missing_ok=True)
            raise

        rows_written = len(chunk)

        total_rows += rows_written
        total_chunks += 1

        logger.info(
            "%s | chunk=%s | rows=%s",
            dataset_name,
            chunk_number,
            rows_written,
        )

    if total_rows == 0:
        raise ValueError(
            f"No records were ingested from {source_file.name}"
        )

    result = {
        "dataset": dataset_name,
        "source_file": source_file.name,
        "rows_ingested": total_rows,
        "chunks_written": total_chunks,
        "output_directory": str(run_directory),
        "status": "success",
    }

    logger.info(
        "Completed %s: %s rows in %s chunks",
        dataset_name,
        total_rows,
        total_chunks,
    )

    return result


def run_batch_ingestion(
    source_dir: Path = RAW_DATA_DIR,
    output_dir: Path = BRONZE_DATA_DIR,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> dict:
    """
    Execute the complete nine-dataset batch ingestion.

    A manifest records the status and results of each run.
    """

    if chunk_size < 1:
        raise ValueError("Chunk size must be positive.")

    validate_settings()
    create_project_directories()

    source_dir = source_dir.resolve()
    output_dir = output_dir.resolve()

    logger.info("=" * 65)
    logger.info("RETAILPULSE BATCH INGESTION STARTED")
    logger.info("=" * 65)

    run_id = create_run_id()

    manifest_path = (
        output_dir
        / "_manifests"
        / f"{run_id}.json"
    )

    manifest = {
        "project": "RetailPulse",
        "run_id": run_id,
        "started_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "completed_at": None,
        "status": "running",
        "source_directory": str(source_dir),
        "output_directory": str(output_dir),
        "chunk_size": chunk_size,
        "datasets": {},
        "total_rows_ingested": 0,
    }

    write_manifest(manifest_path, manifest)

    try:
        validated_files = validate_source_directory(
            source_dir
        )

        for dataset_name, source_file in validated_files.items():

            result = ingest_dataset(
                dataset_name=dataset_name,
                source_file=source_file,
                output_root=output_dir,
                run_id=run_id,
                chunk_size=chunk_size,
            )

            manifest["datasets"][dataset_name] = result

            manifest["total_rows_ingested"] += (
                result["rows_ingested"]
            )

            # Persist progress after each completed dataset.
            write_manifest(manifest_path, manifest)

        manifest["status"] = "success"

        logger.info("=" * 65)
        logger.info("BATCH INGESTION COMPLETED SUCCESSFULLY")
        logger.info(
            "Total rows ingested: %s",
            manifest["total_rows_ingested"],
        )
        logger.info(
            "Manifest: %s",
            manifest_path,
        )
        logger.info("=" * 65)

    except Exception as error:

        manifest["status"] = "failed"
        manifest["error"] = str(error)

        logger.exception(
            "Batch ingestion failed: %s",
            error,
        )

        raise

    finally:
        manifest["completed_at"] = datetime.now(
            timezone.utc
        ).isoformat()

        write_manifest(manifest_path, manifest)

    return manifest


def main() -> None:
    """Command-line entry point."""

    parser = argparse.ArgumentParser(
        description="RetailPulse Olist batch ingestion"
    )

    parser.add_argument(
        "--source-dir",
        type=Path,
        default=RAW_DATA_DIR,
        help="Directory containing the source CSV files",
    )

    parser.add_argument(
        "--output-dir",
        type=Path,
        default=BRONZE_DATA_DIR,
        help="Bronze output directory",
    )

    parser.add_argument(
        "--chunk-size",
        type=int,
        default=DEFAULT_CHUNK_SIZE,
        help="Number of records per CSV chunk",
    )

    arguments = parser.parse_args()

    run_batch_ingestion(
        source_dir=arguments.source_dir,
        output_dir=arguments.output_dir,
        chunk_size=arguments.chunk_size,
    )


if __name__ == "__main__":
    main()