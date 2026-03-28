"""Config loading, merging, and override resolution (URD 26-27, 38, 53).

Load precedence (highest wins):
  1. CLI overrides (passed as dict)
  2. Environment variables (DATAPREP__ prefix)
  3. YAML config file
  4. Coded defaults

Every override is audit-logged with source tag and redacted values
for sensitive keys.
"""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
from typing import Any
from uuid import uuid4

import yaml
from pydantic import ValidationError

from data_prep_sdk._logging import log_audit_event
from data_prep_sdk.config.defaults import (
    default_affected_scope_rules,
    default_aggregations,
    default_checkpointing,
    default_cohort,
    default_compare_policy,
    default_compression,
    default_extension,
    default_filters,
    default_grain,
    default_incremental,
    default_input,
    default_joins,
    default_lineage,
    default_lineage_policy,
    default_output,
    default_panel,
    default_partitioning,
    default_project,
    default_release_management,
    default_rerun_policy,
    default_restatement_policy,
    default_run,
    default_schema,
    default_snapshot,
    default_survival,
    default_time,
    default_timeseries,
    default_time_travel,
    default_validation,
    default_version_control,
    default_watermarks,
)
from data_prep_sdk.config.schemas import (
    AffectedScopeConfig,
    AggregationsConfig,
    CheckpointingConfig,
    CohortConfig,
    ComparePolicyConfig,
    CompressionConfig,
    ExtensionConfig,
    FiltersConfig,
    GrainConfig,
    IncrementalConfig,
    IncrementalExtendConfig,
    InputConfig,
    JoinsConfig,
    LineageConfig,
    LineagePolicyConfig,
    OutputConfig,
    PanelConfig,
    PartitioningConfig,
    ProjectConfig,
    ReleaseMgmtConfig,
    RerunPolicyConfig,
    RestatementPolicyConfig,
    RunConfig,
    SchemaConfig,
    SnapshotConfig,
    SurvivalConfig,
    TimeConfig,
    TimeSeriesConfig,
    TimeTravelConfig,
    ValidationConfig,
    VersionControlConfig,
    WatermarksConfig,
)


# ---------------------------------------------------------------------------
# Root config model
# ---------------------------------------------------------------------------


from pydantic import Field
from data_prep_sdk.contracts.common_models import MutableModel


class SDKConfig(MutableModel):
    """Root SDK configuration object with all 32+ sections.

    Attributes:
        project: Project metadata.
        run: Per-run settings.
        input: Input source definitions.
        schema_: Dataset schema rules (aliased to avoid Python keyword conflict).
        grain: Grain declaration.
        time: Time field configuration.
        joins: Join specifications.
        filters: Filter specifications.
        aggregations: Aggregation rules.
        panel: Panel builder configuration.
        snapshot: Snapshot builder configuration.
        cohort: Cohort builder configuration.
        survival: Survival/spell builder configuration.
        timeseries: Time-series feature configuration.
        compression: Compression configuration.
        validation: Validation configuration.
        lineage: Lineage configuration.
        partitioning: Partitioning configuration.
        output: Output configuration.
        extension: Data extension configuration.
        incremental: Incremental processing configuration.
        watermarks: Watermark configuration.
        rerun_policy: Rerun policy configuration.
        lineage_policy: Lineage persistence policy.
        checkpointing: Checkpoint store configuration.
        affected_scope_rules: Affected-scope detection rules.
        restatement_policy: Historical restatement policy.
        version_control: Data version control configuration.
        release_management: Release management configuration.
        time_travel: Time-travel reproduction configuration.
        compare_policy: Version compare policy.
        incremental_extend: Lineage-driven incremental extension configuration.
        _config_source: Internal tracking of config load source.
        _config_version: SHA-256 of the raw YAML content.
    """

    project: ProjectConfig = Field(default_factory=default_project)
    run: RunConfig = Field(default_factory=default_run)
    input: InputConfig = Field(default_factory=default_input)
    schema_: SchemaConfig = Field(default_factory=default_schema, alias="schema")
    grain: GrainConfig = Field(default_factory=default_grain)
    time: TimeConfig = Field(default_factory=default_time)
    joins: JoinsConfig = Field(default_factory=default_joins)
    filters: FiltersConfig = Field(default_factory=default_filters)
    aggregations: AggregationsConfig = Field(default_factory=default_aggregations)
    panel: PanelConfig = Field(default_factory=default_panel)
    snapshot: SnapshotConfig = Field(default_factory=default_snapshot)
    cohort: CohortConfig = Field(default_factory=default_cohort)
    survival: SurvivalConfig = Field(default_factory=default_survival)
    timeseries: TimeSeriesConfig = Field(default_factory=default_timeseries)
    compression: CompressionConfig = Field(default_factory=default_compression)
    validation: ValidationConfig = Field(default_factory=default_validation)
    lineage: LineageConfig = Field(default_factory=default_lineage)
    partitioning: PartitioningConfig = Field(default_factory=default_partitioning)
    output: OutputConfig = Field(default_factory=default_output)
    extension: ExtensionConfig = Field(default_factory=default_extension)
    incremental: IncrementalConfig = Field(default_factory=default_incremental)
    watermarks: WatermarksConfig = Field(default_factory=default_watermarks)
    rerun_policy: RerunPolicyConfig = Field(default_factory=default_rerun_policy)
    lineage_policy: LineagePolicyConfig = Field(default_factory=default_lineage_policy)
    checkpointing: CheckpointingConfig = Field(default_factory=default_checkpointing)
    affected_scope_rules: AffectedScopeConfig = Field(
        default_factory=default_affected_scope_rules
    )
    restatement_policy: RestatementPolicyConfig = Field(
        default_factory=default_restatement_policy
    )
    version_control: VersionControlConfig = Field(default_factory=default_version_control)
    release_management: ReleaseMgmtConfig = Field(default_factory=default_release_management)
    time_travel: TimeTravelConfig = Field(default_factory=default_time_travel)
    compare_policy: ComparePolicyConfig = Field(default_factory=default_compare_policy)
    incremental_extend: IncrementalExtendConfig = Field(
        default_factory=IncrementalExtendConfig
    )

    # Internal tracking (not serialised to end-users by default)
    _config_source: str = "defaults"
    _config_version: str = ""

    model_config = {
        "frozen": False,
        "validate_assignment": True,
        "populate_by_name": True,
    }


# ---------------------------------------------------------------------------
# Env prefix scanner
# ---------------------------------------------------------------------------

_ENV_PREFIX = "DATAPREP__"


def _load_env_overrides() -> dict[str, Any]:
    """Scan environment for DATAPREP__SECTION__KEY variables.

    Returns:
        Nested dict of overrides derived from environment variables.
    """
    result: dict[str, Any] = {}
    for key, value in os.environ.items():
        if not key.startswith(_ENV_PREFIX):
            continue
        stripped = key[len(_ENV_PREFIX):]
        parts = stripped.lower().split("__")
        node = result
        for part in parts[:-1]:
            node = node.setdefault(part, {})
        node[parts[-1]] = value
    return result


def _deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    """Recursively merge override into base (override wins on conflict).

    Args:
        base: Base dictionary.
        override: Override dictionary.

    Returns:
        Merged dictionary.
    """
    result = dict(base)
    for key, value in override.items():
        if key in result and isinstance(result[key], dict) and isinstance(value, dict):
            result[key] = _deep_merge(result[key], value)
        else:
            result[key] = value
    return result


# ---------------------------------------------------------------------------
# Public loader
# ---------------------------------------------------------------------------


def load_config(
    config_path: str | Path | None = None,
    cli_overrides: dict[str, Any] | None = None,
    run_id: str | None = None,
    actor: str | None = None,
) -> SDKConfig:
    """Load and merge configuration from all sources.

    Precedence: CLI overrides > env vars > YAML file > coded defaults.
    Every merge step is audit-logged.

    Args:
        config_path: Path to YAML config file. If None, uses defaults only.
        cli_overrides: Dict of overrides from CLI or programmatic callers.
        run_id: Optional run identifier for audit log.
        actor: Optional actor/service name for audit log.

    Returns:
        Fully resolved SDKConfig.

    Raises:
        FileNotFoundError: If config_path is provided but does not exist.
        ValueError: If the YAML is malformed or fails Pydantic validation.

    Example:
        >>> cfg = load_config("pipeline.yaml", cli_overrides={"run": {"run_name": "test"}})
        >>> cfg.project.name
        'my_project'
    """
    effective_rid = run_id or str(uuid4())
    raw: dict[str, Any] = {}
    config_version = ""

    # --- defaults ---
    log_audit_event(
        "config_load_defaults",
        run_id=effective_rid,
        actor=actor,
        source="defaults",
    )

    # --- YAML file ---
    if config_path is not None:
        path = Path(config_path)
        if not path.exists():
            raise FileNotFoundError(
                f"Config file not found: {path}. "
                "Provide a valid path or omit config_path to use defaults."
            )
        with path.open("r", encoding="utf-8") as fh:
            content = fh.read()
        config_version = hashlib.sha256(content.encode()).hexdigest()
        yaml_data = yaml.safe_load(content) or {}
        raw = _deep_merge(raw, yaml_data)
        log_audit_event(
            "config_load_file",
            run_id=effective_rid,
            actor=actor,
            source=str(path),
            new_value={"sections": list(yaml_data.keys())},
            config_key_path="<root>",
        )

    # --- env overrides ---
    env_data = _load_env_overrides()
    if env_data:
        for section, values in env_data.items():
            log_audit_event(
                "config_override_env",
                run_id=effective_rid,
                actor=actor,
                source="env",
                config_key_path=section,
                new_value=values,
            )
        raw = _deep_merge(raw, env_data)

    # --- CLI overrides ---
    if cli_overrides:
        for section, values in cli_overrides.items():
            log_audit_event(
                "config_override_cli",
                run_id=effective_rid,
                actor=actor,
                source="cli",
                config_key_path=section,
                new_value=values,
            )
        raw = _deep_merge(raw, cli_overrides)

    # Inject run_id before construction so ImmutableModel (frozen) RunConfig works
    run_section = raw.setdefault("run", {})
    if not run_section.get("run_id"):
        run_section["run_id"] = effective_rid

    # --- construct and validate ---
    try:
        # Map "schema" key to "schema_" via alias
        cfg = SDKConfig.model_validate(raw)
    except ValidationError as exc:
        raise ValueError(
            f"Config validation failed: {exc}. "
            "Check your config file and override values."
        ) from exc

    cfg._config_source = str(config_path) if config_path else "defaults"
    cfg._config_version = config_version

    log_audit_event(
        "config_resolved",
        run_id=effective_rid,
        actor=actor,
        source=cfg._config_source,
        new_value={"config_version": config_version},
    )

    return cfg
