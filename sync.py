"""Sync Garmin Connect activities into BigQuery for Google Cloud Run Jobs."""

from __future__ import annotations

import argparse
from collections.abc import Callable
from datetime import date, datetime, timedelta, timezone
import json
import os
import sys
import time
from typing import Any, TypeVar

from dotenv import load_dotenv
from garmin_personal_api import (
    GarminPersonalApiClient,
    HttpError,
    PersonalApiAuthenticator,
)
from google.cloud import bigquery
import requests

DEFAULT_BQ_PROJECT_ID = "garmin-activities-dw"
BQ_DATASET = "garmin"
TARGET_TABLE_NAME = "activities"
STAGING_TABLE_NAME = "_staging_activities"

PAGE_SIZE = 60
PAGE_SLEEP_SECONDS = 0.5
MAX_RETRIES = 5
INITIAL_BACKOFF_SECONDS = 1.0
DEFAULT_LOOKBACK_DAYS = 3

PARENT_TYPE_TO_SPORT_CATEGORY: dict[int, str] = {
    17: "running",
    29: "strength",
    2: "cycling",
    26: "swimming",
}

TYPE_KEY_TO_SPORT_CATEGORY: dict[str, str] = {
    "running": "running",
    "strength_training": "strength",
    "cycling": "cycling",
    "swimming": "swimming",
}

JSON_COLUMNS = frozenset({"exercise_sets", "split_summaries", "raw_payload"})

# Explicit schema for _staging_activities matching garmin.activities columns.
# JSON target columns are staged as STRING so json.dumps() payloads are parsed
# into native BigQuery JSON via PARSE_JSON() during MERGE (avoiding double-encoding).
STAGING_SCHEMA: list[bigquery.SchemaField] = [
    bigquery.SchemaField("activity_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("activity_uuid", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("source", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("sport_category", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("activity_type", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("event_type", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("activity_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("start_time_local", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("start_time_utc", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("end_time_utc", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("location_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("start_lat", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("start_lng", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("end_lat", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("end_lng", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("distance_km", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("duration_sec", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("elapsed_duration_sec", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("moving_duration_sec", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("avg_speed_mps", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("max_speed_mps", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("avg_gap_speed_mps", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("lap_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("avg_hr", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("max_hr", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("hr_zone_1_sec", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("hr_zone_2_sec", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("hr_zone_3_sec", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("hr_zone_4_sec", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("hr_zone_5_sec", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("calories", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("bmr_calories", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("sweat_loss_ml", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("moderate_intensity_min", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("vigorous_intensity_min", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("body_battery_diff", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("steps", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("training_effect_aerobic", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("training_effect_anaerobic", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("training_effect_label", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("aerobic_te_message", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("anaerobic_te_message", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("activity_training_load", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("vo2max_value", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("avg_respiration_brpm", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("min_respiration_brpm", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("max_respiration_brpm", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("elevation_gain_m", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("elevation_loss_m", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("min_elevation_m", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("max_elevation_m", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("avg_elevation_m", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("avg_cadence", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("max_cadence", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("avg_power_w", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("max_power_w", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("norm_power_w", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("power_zone_1_sec", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("power_zone_2_sec", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("power_zone_3_sec", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("power_zone_4_sec", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("power_zone_5_sec", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("avg_stride_length_m", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("avg_vertical_oscillation_cm", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("avg_vertical_ratio_pct", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("avg_ground_contact_time_ms", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("avg_gct_balance_left_pct", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("fastest_1k_sec", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("fastest_mile_sec", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("fastest_5k_sec", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("fastest_10k_sec", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("total_sets", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("active_sets", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("total_reps", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("exercise_sets", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("tss", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("intensity_factor", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("avg_swolf", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("pool_length_m", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("swim_lengths", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("avg_strokes_per_length", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("is_pr", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("is_favorite", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("is_manual", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("split_summaries", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("ingested_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("raw_payload", "STRING", mode="NULLABLE"),
]

T = TypeVar("T")


def _to_int(value: Any) -> int | None:
    """Convert numeric Garmin values (often floats like 148.0) to int or None."""
    if value is None or isinstance(value, bool):
        return None
    return int(round(float(value)))


def _to_float(value: Any) -> float | None:
    """Convert numeric values to float or None."""
    if value is None or isinstance(value, bool):
        return None
    return float(value)


def _to_bool(value: Any) -> bool | None:
    """Convert optional boolean flags while preserving None."""
    if value is None:
        return None
    return bool(value)


def _clean_timestamp(value: Any) -> str | None:
    """Normalize optional timestamp strings, treating empty strings as None."""
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _extract_uuid(value: Any) -> str | None:
    """Extract UUID string whether Garmin returns a dict {'uuid': ...} or str."""
    if isinstance(value, dict):
        uuid_val = value.get("uuid")
        return str(uuid_val) if uuid_val is not None else None
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _coalesce(*values: Any) -> Any:
    """Return the first non-None value."""
    for value in values:
        if value is not None:
            return value
    return None


def _dump_optional_json(value: Any) -> str | None:
    """Serialize non-empty JSON structures, returning None when missing/empty."""
    if not value:
        return None
    return json.dumps(value)


def _map_sport_category(activity_type_obj: dict[str, Any]) -> str:
    """Map Garmin activityType metadata to normalized sport_category."""
    parent_type_id = activity_type_obj.get("parentTypeId")
    if isinstance(parent_type_id, int) and parent_type_id in PARENT_TYPE_TO_SPORT_CATEGORY:
        return PARENT_TYPE_TO_SPORT_CATEGORY[parent_type_id]

    type_key = str(activity_type_obj.get("typeKey") or "").strip().lower()
    if type_key in TYPE_KEY_TO_SPORT_CATEGORY:
        return TYPE_KEY_TO_SPORT_CATEGORY[type_key]

    return "other"


def _compute_pool_length_m(item: dict[str, Any]) -> float | None:
    """Return pool length in meters, converting from yards when unitKey is 'yard'."""
    pool_length = _to_float(item.get("poolLength"))
    if pool_length is None:
        return None
    unit_key = (item.get("unitOfPoolLength") or {}).get("unitKey")
    if unit_key == "yard":
        return pool_length * 0.9144
    return pool_length


def normalize_activity(item: dict[str, Any], ingested_at: str) -> dict[str, Any]:
    """Normalize a raw Garmin activity payload to match garmin.activities."""
    raw_activity_id = item.get("activityId")
    if raw_activity_id is None:
        raise ValueError("Activity payload is missing required 'activityId'")

    activity_type_obj = item.get("activityType") or {}
    event_type_obj = item.get("eventType") or {}
    distance_m = _to_float(item.get("distance"))
    stride_cm = _to_float(item.get("avgStrideLength"))

    return {
        "activity_id": f"garmin:{raw_activity_id}",
        "activity_uuid": _extract_uuid(item.get("activityUUID")),
        "source": "garmin",
        "sport_category": _map_sport_category(activity_type_obj),
        "activity_type": activity_type_obj.get("typeKey") or "other",
        "event_type": event_type_obj.get("typeKey") or "uncategorized",
        "activity_name": item.get("activityName"),
        "start_time_local": _clean_timestamp(item.get("startTimeLocal")),
        "start_time_utc": _clean_timestamp(item.get("startTimeGMT")),
        "end_time_utc": _clean_timestamp(item.get("endTimeGMT")),
        "location_name": item.get("locationName"),
        "start_lat": _to_float(item.get("startLatitude")),
        "start_lng": _to_float(item.get("startLongitude")),
        "end_lat": _to_float(item.get("endLatitude")),
        "end_lng": _to_float(item.get("endLongitude")),
        "distance_km": distance_m / 1000.0 if distance_m is not None else 0.0,
        "duration_sec": _to_float(item.get("duration")),
        "elapsed_duration_sec": _to_float(item.get("elapsedDuration")),
        "moving_duration_sec": _to_float(item.get("movingDuration")),
        "avg_speed_mps": _to_float(item.get("averageSpeed")),
        "max_speed_mps": _to_float(item.get("maxSpeed")),
        "avg_gap_speed_mps": _to_float(item.get("avgGradeAdjustedSpeed")),
        "lap_count": _to_int(item.get("lapCount")),
        "avg_hr": _to_int(item.get("averageHR")),
        "max_hr": _to_int(item.get("maxHR")),
        "hr_zone_1_sec": _to_float(item.get("hrTimeInZone_1")),
        "hr_zone_2_sec": _to_float(item.get("hrTimeInZone_2")),
        "hr_zone_3_sec": _to_float(item.get("hrTimeInZone_3")),
        "hr_zone_4_sec": _to_float(item.get("hrTimeInZone_4")),
        "hr_zone_5_sec": _to_float(item.get("hrTimeInZone_5")),
        "calories": _to_int(item.get("calories")),
        "bmr_calories": _to_int(item.get("bmrCalories")),
        "sweat_loss_ml": _to_int(item.get("waterEstimated")),
        "moderate_intensity_min": _to_int(item.get("moderateIntensityMinutes")),
        "vigorous_intensity_min": _to_int(item.get("vigorousIntensityMinutes")),
        "body_battery_diff": _to_int(item.get("differenceBodyBattery")),
        "steps": _to_int(item.get("steps")),
        "training_effect_aerobic": _to_float(item.get("aerobicTrainingEffect")),
        "training_effect_anaerobic": _to_float(item.get("anaerobicTrainingEffect")),
        "training_effect_label": item.get("trainingEffectLabel"),
        "aerobic_te_message": item.get("aerobicTrainingEffectMessage"),
        "anaerobic_te_message": item.get("anaerobicTrainingEffectMessage"),
        "activity_training_load": _to_float(item.get("activityTrainingLoad")),
        "vo2max_value": _to_float(item.get("vO2MaxValue")),
        "avg_respiration_brpm": _to_float(item.get("avgRespirationRate")),
        "min_respiration_brpm": _to_float(item.get("minRespirationRate")),
        "max_respiration_brpm": _to_float(item.get("maxRespirationRate")),
        "elevation_gain_m": _to_float(item.get("elevationGain")),
        "elevation_loss_m": _to_float(item.get("elevationLoss")),
        "min_elevation_m": _to_float(item.get("minElevation")),
        "max_elevation_m": _to_float(item.get("maxElevation")),
        "avg_elevation_m": _to_float(item.get("avgElevation")),
        "avg_cadence": _to_float(
            _coalesce(
                item.get("averageRunningCadenceInStepsPerMinute"),
                item.get("averageBikingCadenceInRevPerMinute"),
                item.get("averageSwimCadenceInStrokesPerMinute"),
            )
        ),
        "max_cadence": _to_float(
            _coalesce(
                item.get("maxRunningCadenceInStepsPerMinute"),
                item.get("maxBikingCadenceInRevPerMinute"),
            )
        ),
        "avg_power_w": _to_float(item.get("avgPower")),
        "max_power_w": _to_float(item.get("maxPower")),
        "norm_power_w": _to_float(item.get("normPower")),
        "power_zone_1_sec": _to_float(item.get("powerTimeInZone_1")),
        "power_zone_2_sec": _to_float(item.get("powerTimeInZone_2")),
        "power_zone_3_sec": _to_float(item.get("powerTimeInZone_3")),
        "power_zone_4_sec": _to_float(item.get("powerTimeInZone_4")),
        "power_zone_5_sec": _to_float(item.get("powerTimeInZone_5")),
        "avg_stride_length_m": stride_cm / 100.0 if stride_cm is not None else None,
        "avg_vertical_oscillation_cm": _to_float(item.get("avgVerticalOscillation")),
        "avg_vertical_ratio_pct": _to_float(item.get("avgVerticalRatio")),
        "avg_ground_contact_time_ms": _to_float(item.get("avgGroundContactTime")),
        "avg_gct_balance_left_pct": _to_float(item.get("avgGroundContactBalance")),
        "fastest_1k_sec": _to_float(item.get("fastestSplit_1000")),
        "fastest_mile_sec": _to_float(item.get("fastestSplit_1609")),
        "fastest_5k_sec": _to_float(item.get("fastestSplit_5000")),
        "fastest_10k_sec": _to_float(item.get("fastestSplit_10000")),
        "total_sets": _to_int(item.get("totalSets")),
        "active_sets": _to_int(item.get("activeSets")),
        "total_reps": _to_int(item.get("totalReps")),
        "exercise_sets": _dump_optional_json(item.get("summarizedExerciseSets")),
        "tss": _to_float(item.get("trainingStressScore")),
        "intensity_factor": _to_float(item.get("intensityFactor")),
        "avg_swolf": _to_float(item.get("averageSwolf")),
        "pool_length_m": _compute_pool_length_m(item),
        "swim_lengths": _to_int(item.get("activeLengths")),
        "avg_strokes_per_length": _to_float(item.get("avgStrokes")),
        "is_pr": _to_bool(item.get("isPR")),
        "is_favorite": _to_bool(item.get("isFavorite")),
        "is_manual": _to_bool(item.get("isManualActivity")),
        "split_summaries": _dump_optional_json(item.get("splitSummaries")),
        "ingested_at": ingested_at,
        "raw_payload": json.dumps(item),
    }


def _is_retryable_http_status(status_code: int) -> bool:
    return status_code == 429 or 500 <= status_code < 600


def _call_with_retry(
    operation: Callable[[], T],
    *,
    description: str,
    on_unauthorized: Callable[[], None] | None = None,
) -> T:
    """Execute an API call with exponential backoff on HTTP 429/5xx and network errors."""
    refreshed_auth = False
    for attempt in range(MAX_RETRIES + 1):
        try:
            return operation()
        except HttpError as exc:
            if exc.status_code == 401 and on_unauthorized is not None and not refreshed_auth:
                refreshed_auth = True
                print(
                    f"{description} returned HTTP 401; refreshing bearer token...",
                    flush=True,
                )
                on_unauthorized()
                continue
            if not _is_retryable_http_status(exc.status_code) or attempt >= MAX_RETRIES:
                raise
            delay = INITIAL_BACKOFF_SECONDS * (2**attempt)
            print(
                f"{description} failed with HTTP {exc.status_code}; "
                f"retrying in {delay:.1f}s (attempt {attempt + 1}/{MAX_RETRIES})...",
                flush=True,
            )
            time.sleep(delay)
        except requests.RequestException as exc:
            if attempt >= MAX_RETRIES:
                raise
            delay = INITIAL_BACKOFF_SECONDS * (2**attempt)
            print(
                f"{description} failed with network error ({exc}); "
                f"retrying in {delay:.1f}s (attempt {attempt + 1}/{MAX_RETRIES})...",
                flush=True,
            )
            time.sleep(delay)

    raise RuntimeError(f"Exhausted retries for {description}")


def fetch_all_activities(
    api_key: str,
    start_date: str,
    end_date: str,
) -> list[dict[str, Any]]:
    """Authenticate and fetch all Garmin activities in [start_date, end_date]."""
    all_activities: list[dict[str, Any]] = []

    with PersonalApiAuthenticator() as authenticator:
        token = _call_with_retry(
            lambda: authenticator.obtain_token(api_key),
            description="Garmin token exchange",
        )

        with GarminPersonalApiClient(token.access_token) as client:

            def refresh_client_token() -> None:
                fresh = _call_with_retry(
                    lambda: authenticator.obtain_token(api_key, force_refresh=True),
                    description="Garmin token refresh",
                )
                client.update_bearer_token(fresh.access_token)

            offset = 0
            while True:
                current_offset = offset
                page = _call_with_retry(
                    lambda off=current_offset: client.search_activities(
                        start=off,
                        limit=PAGE_SIZE,
                        start_date=start_date,
                        end_date=end_date,
                    ),
                    description=f"search_activities(offset={current_offset})",
                    on_unauthorized=refresh_client_token,
                )
                items = page if isinstance(page, list) else []
                print(
                    f"Fetched {len(items)} activities (offset={current_offset})...",
                    flush=True,
                )
                all_activities.extend(items)

                if len(items) < PAGE_SIZE:
                    break

                offset += PAGE_SIZE
                time.sleep(PAGE_SLEEP_SECONDS)

    return all_activities


def _source_expr(column_name: str) -> str:
    """Return SQL expression reading column from staging, parsing JSON columns."""
    if column_name in JSON_COLUMNS:
        return f"PARSE_JSON(S.`{column_name}`, wide_number_mode=>'round')"
    return f"S.`{column_name}`"


def build_merge_sql(target_table_id: str, staging_table_id: str) -> str:
    """Build SQL MERGE statement from STAGING_SCHEMA columns."""
    column_names = [field.name for field in STAGING_SCHEMA]
    non_key_columns = [name for name in column_names if name != "activity_id"]

    update_assignments = ",\n        ".join(
        f"T.`{name}` = {_source_expr(name)}" for name in non_key_columns
    )
    insert_columns = ", ".join(f"`{name}`" for name in column_names)
    insert_values = ", ".join(_source_expr(name) for name in column_names)

    return (
        f"MERGE `{target_table_id}` AS T\n"
        f"USING `{staging_table_id}` AS S\n"
        f"ON T.`activity_id` = S.`activity_id`\n"
        f"WHEN MATCHED THEN\n"
        f"    UPDATE SET\n"
        f"        {update_assignments}\n"
        f"WHEN NOT MATCHED THEN\n"
        f"    INSERT ({insert_columns})\n"
        f"    VALUES ({insert_values});"
    )


def load_and_merge(
    bq_client: bigquery.Client,
    project_id: str,
    rows: list[dict[str, Any]],
) -> None:
    """Load rows into staging table, MERGE into target table, and drop staging."""
    target_table_id = f"{project_id}.{BQ_DATASET}.{TARGET_TABLE_NAME}"
    staging_table_id = f"{project_id}.{BQ_DATASET}.{STAGING_TABLE_NAME}"

    job_config = bigquery.LoadJobConfig(
        schema=STAGING_SCHEMA,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )

    print(
        f"Loading {len(rows)} row(s) into {staging_table_id}...",
        flush=True,
    )
    load_job = bq_client.load_table_from_json(rows, staging_table_id, job_config=job_config)
    try:
        try:
            load_job.result()
        except Exception:
            if load_job.errors:
                print(
                    f"BigQuery load job errors: {load_job.errors}",
                    file=sys.stderr,
                    flush=True,
                )
            raise

        merge_sql = build_merge_sql(target_table_id, staging_table_id)
        print(f"Merging {staging_table_id} into {target_table_id}...", flush=True)
        merge_job = bq_client.query(merge_sql)
        merge_job.result()
        affected = merge_job.num_dml_affected_rows
        print(
            f"Merge complete ({affected if affected is not None else len(rows)} row(s) affected).",
            flush=True,
        )
    finally:
        print(f"Deleting staging table {staging_table_id}...", flush=True)
        bq_client.delete_table(staging_table_id, not_found_ok=True)


def parse_args(argv: list[str] | None = None) -> tuple[str, str]:
    """Parse --start-date and --end-date CLI arguments with rolling 3-day default."""
    parser = argparse.ArgumentParser(
        description="Sync Garmin Connect activities into BigQuery."
    )
    parser.add_argument(
        "--start-date",
        help="Inclusive start date (YYYY-MM-DD). Defaults to today - 3 days.",
    )
    parser.add_argument(
        "--end-date",
        help="Inclusive end date (YYYY-MM-DD). Defaults to today.",
    )
    args = parser.parse_args(argv)

    today = date.today()
    try:
        end_date = date.fromisoformat(args.end_date) if args.end_date else today
        if args.start_date:
            start_date = date.fromisoformat(args.start_date)
        elif args.end_date:
            start_date = end_date - timedelta(days=DEFAULT_LOOKBACK_DAYS)
        else:
            start_date = today - timedelta(days=DEFAULT_LOOKBACK_DAYS)
    except ValueError as exc:
        parser.error(f"Invalid date format (expected YYYY-MM-DD): {exc}")

    if start_date > end_date:
        parser.error("--start-date must be on or before --end-date")

    return start_date.isoformat(), end_date.isoformat()


def main(argv: list[str] | None = None) -> int:
    """Entry point for the Garmin to BigQuery sync job."""
    load_dotenv()

    api_key = os.getenv("GARMIN_PERSONAL_API_KEY", "").strip()
    if not api_key:
        print(
            "Error: GARMIN_PERSONAL_API_KEY environment variable is required.",
            file=sys.stderr,
            flush=True,
        )
        return 1

    bq_project_id = os.getenv("BQ_PROJECT_ID", "").strip() or DEFAULT_BQ_PROJECT_ID
    start_date, end_date = parse_args(argv)

    print(
        f"Starting Garmin activity sync for {start_date} through {end_date} "
        f"(project={bq_project_id})...",
        flush=True,
    )

    bq_client = bigquery.Client(project=bq_project_id)
    raw_activities = fetch_all_activities(api_key, start_date, end_date)
    if not raw_activities:
        print(
            f"No activities found between {start_date} and {end_date}. Skipping BigQuery load.",
            flush=True,
        )
        return 0

    ingested_at = datetime.now(timezone.utc).isoformat()
    deduped_rows: dict[str, dict[str, Any]] = {}
    for item in raw_activities:
        normalized = normalize_activity(item, ingested_at)
        deduped_rows[normalized["activity_id"]] = normalized

    rows = list(deduped_rows.values())
    print(f"Normalized {len(rows)} unique activity row(s).", flush=True)

    load_and_merge(bq_client, bq_project_id, rows)
    print("Garmin activity sync finished successfully.", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
