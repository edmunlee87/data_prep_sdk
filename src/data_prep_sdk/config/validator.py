"""Config-level validation beyond Pydantic field checks."""

from __future__ import annotations

from data_prep_sdk.contracts.common_models import SDKError, SDKWarning
from data_prep_sdk.contracts.enums import StatusCode
from data_prep_sdk.contracts.response_models import StatusObject


def validate_config(cfg: "SDKConfig") -> StatusObject:  # noqa: F821
    """Validate semantic constraints on a fully-loaded SDKConfig.

    Checks that go beyond individual field validation:
    - Compression groupby_keys declared if compression enabled.
    - Survival output mode compatible with survival config.
    - Rerun safety flags consistent.
    - Version control settings consistent.

    Args:
        cfg: Loaded SDKConfig to validate.

    Returns:
        StatusObject indicating pass/fail with errors and warnings.
    """
    errors: list[SDKError] = []
    warnings: list[SDKWarning] = []

    # Compression key check
    if cfg.compression.enabled and not cfg.compression.groupby_keys:
        warnings.append(
            SDKWarning(
                code="COMPRESSION_NO_KEYS",
                message=(
                    "compression.groupby_keys is empty. "
                    "Compression will fall back to exact-duplicate mode."
                ),
                context={"mode": cfg.compression.mode.value},
            )
        )

    # Survival config check
    if cfg.survival.entity_key is None and cfg.survival.output_mode == "discrete_time_hazard_panel":
        warnings.append(
            SDKWarning(
                code="SURVIVAL_NO_ENTITY_KEY",
                message="survival.entity_key not set. Spell construction may fail.",
            )
        )

    # Version control engine requires enabled flag
    from data_prep_sdk.contracts.enums import VersionEngineType
    if (
        cfg.version_control.engine_type != VersionEngineType.NONE
        and not cfg.version_control.enabled
    ):
        warnings.append(
            SDKWarning(
                code="VERSION_CONTROL_ENGINE_NOT_ENABLED",
                message=(
                    f"version_control.engine_type={cfg.version_control.engine_type.value} "
                    "but version_control.enabled=False. Version tracking will be skipped."
                ),
            )
        )

    # Rerun partial safety
    if (
        cfg.rerun_policy.enable_affected_group_rerun
        and cfg.rerun_policy.force_full_on_rule_change is False
    ):
        warnings.append(
            SDKWarning(
                code="RERUN_PARTIAL_SAFETY_WARNING",
                message=(
                    "Partial group rerun is enabled but force_full_on_rule_change=False. "
                    "Ensure aggregation rules have not changed before partial reruns."
                ),
            )
        )

    # OpenLineage URL required if enabled
    if cfg.lineage.openlineage_enabled and not cfg.lineage.openlineage_transport_url:
        errors.append(
            SDKError(
                code="OPENLINEAGE_URL_MISSING",
                message="lineage.openlineage_enabled=True but openlineage_transport_url not set.",
                config_key_path="lineage.openlineage_transport_url",
                suggestion="Set lineage.openlineage_transport_url to your OpenLineage server URL.",
            )
        )

    if errors:
        return StatusObject.fail(
            message=f"Config validation failed with {len(errors)} error(s).",
            errors=errors,
            warnings=warnings,
        )

    if warnings:
        return StatusObject.warn(
            message=f"Config validation passed with {len(warnings)} warning(s).",
            warnings=warnings,
        )

    return StatusObject.ok(message="Config validation passed.")
