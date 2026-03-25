from __future__ import annotations
from logging import config
from croniter import croniter

SUPPORTED_SOURCE_TYPES = {"csv","api"}
SUPPORTED_LOAD_MODES = {"append", "overwrite"}
REQUIRED_TOP_LEVEL_FIELDS = {
    "pipeline_name",
    "owner",
    "source",
    "destination",
    "schedule",
    "load_mode",
}


class ConfigValidationError(ValueError):
    """Raised when a pipeline configuration is invalid."""



def validate_config_dict(config: dict) -> None:
    missing_fields = REQUIRED_TOP_LEVEL_FIELDS - set(config.keys())
    if missing_fields:
        raise ConfigValidationError(
            f"Missing required top-level fields: {sorted(missing_fields)}"
        )

    if config["source"].get("type") not in SUPPORTED_SOURCE_TYPES:
        raise ConfigValidationError(
            f"Unsupported source type: {config['source'].get('type')}. "
            f"Supported: {sorted(SUPPORTED_SOURCE_TYPES)}"
        )

    if config["load_mode"] not in SUPPORTED_LOAD_MODES:
        raise ConfigValidationError(
            f"Unsupported load_mode: {config['load_mode']}. "
            f"Supported: {sorted(SUPPORTED_LOAD_MODES)}"
        )

    if not config["destination"].get("table"):
        raise ConfigValidationError("destination.table is required")

    if not config["destination"].get("schema"):
        raise ConfigValidationError("destination.schema is required")


    cron_value = config["schedule"].get("cron")
    if not cron_value or not isinstance(cron_value, str):
        raise ConfigValidationError("schedule.cron must be a non-empty string")

    if not croniter.is_valid(cron_value):
        raise ConfigValidationError(f"Invalid cron expression: {cron_value}")
    
    if config["source"].get("type") == "csv" and not config["source"].get("path"):
        raise ConfigValidationError("source.path is required when source.type = csv")
    
    if config["source"].get("type") == "api" and not config["source"].get("endpoint"):
        raise ConfigValidationError("source.endpoint is required when source.type = api")
    
    incremental_key = config["source"].get("incremental_key")
    if incremental_key is not None and not isinstance(incremental_key, str):  
         raise ConfigValidationError("source.incremental_key must be a string if provided")
    

    quality_checks = config.get("quality_checks")
    if quality_checks is not None:
        if not isinstance(quality_checks, dict):
            raise ConfigValidationError("quality_checks must be a dictionary")

        not_null = quality_checks.get("not_null")
        if not_null is not None:
            if not isinstance(not_null, list) or not all(isinstance(col, str) for col in not_null):
                raise ConfigValidationError("quality_checks.not_null must be a list of column names")

        min_rows = quality_checks.get("min_rows")
        if min_rows is not None:
            if not isinstance(min_rows, int) or min_rows < 0:
                raise ConfigValidationError("quality_checks.min_rows must be a non negative integer")

        unique = quality_checks.get("unique")
        if unique is not None:
            if not isinstance(unique, list) or not all(isinstance(col, str) for col in unique):
                raise ConfigValidationError("quality_checks.unique must be a list of column names")
      
            
    notify = config.get("notify")
    if notify is not None:
        if not isinstance(notify, dict):
            raise ConfigValidationError("notify must be a dictionary")

        on_failure = notify.get("on_failure")
        if on_failure is not None and not isinstance(on_failure, bool):
            raise ConfigValidationError("notify.on_failure must be a boolean")

        slack_webhook = notify.get("slack_webhook")
        if slack_webhook is not None and not isinstance(slack_webhook, str):
            raise ConfigValidationError("notify.slack_webhook must be a string")