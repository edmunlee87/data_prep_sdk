"""Grain, hierarchy, and key contracts (URD 11.2, 8.6)."""

from __future__ import annotations

from pydantic import Field, field_validator

from data_prep_sdk.contracts.common_models import ImmutableModel


class GrainContract(ImmutableModel):
    """Explicit declaration of a dataset's grain (URD 11.2).

    Attributes:
        entity_keys: Column names that identify the entity (e.g. account_id).
        time_keys: Column names representing the time dimension.
        event_keys: Column names representing event identity (for transactional data).
        effective_date_col: Column holding effective/valid-from date.
        reporting_date_col: Column holding reporting/snapshot date.
        spell_id_col: Column holding spell identifier for survival data.
        origination_date_col: Column holding origination date for cohort data.
        partition_keys: Column names used as partition keys in storage.
    """

    entity_keys: list[str] = Field(default_factory=list)
    time_keys: list[str] = Field(default_factory=list)
    event_keys: list[str] = Field(default_factory=list)
    effective_date_col: str | None = None
    reporting_date_col: str | None = None
    spell_id_col: str | None = None
    origination_date_col: str | None = None
    partition_keys: list[str] = Field(default_factory=list)

    @field_validator("entity_keys", "time_keys", "event_keys", "partition_keys")
    @classmethod
    def _no_empty_strings(cls, v: list[str]) -> list[str]:
        for item in v:
            if not item or not item.strip():
                raise ValueError("Key names must not be empty strings.")
        return v

    @property
    def all_grain_keys(self) -> list[str]:
        """Union of entity_keys + time_keys + event_keys."""
        seen: set[str] = set()
        result: list[str] = []
        for k in self.entity_keys + self.time_keys + self.event_keys:
            if k not in seen:
                seen.add(k)
                result.append(k)
        return result


class HierarchyLevel(ImmutableModel):
    """A single level in the business hierarchy.

    Attributes:
        name: Level name (e.g. 'account', 'customer', 'portfolio').
        key_column: Primary key column at this level.
        parent_key_column: Column referencing parent level's key.
        description: Optional description.
    """

    name: str
    key_column: str
    parent_key_column: str | None = None
    description: str | None = None


class HierarchyContract(ImmutableModel):
    """Multi-level business hierarchy definition (URD 8.6, 11.7).

    Defines levels from finest to coarsest grain (e.g. transaction ->
    account -> customer -> portfolio).

    Attributes:
        levels: Ordered list from finest to coarsest level.
        default_rollup_agg: Default aggregation function for numeric columns
            when rolling up without explicit spec.
        bridge_table_col: Optional column that maps across non-adjacent levels.
    """

    levels: list[HierarchyLevel]
    default_rollup_agg: str = "sum"
    bridge_table_col: str | None = None

    @field_validator("levels")
    @classmethod
    def _require_at_least_two_levels(
        cls, v: list[HierarchyLevel]
    ) -> list[HierarchyLevel]:
        if len(v) < 2:
            raise ValueError("HierarchyContract requires at least 2 levels.")
        return v

    def level_names(self) -> list[str]:
        """Return ordered list of level names."""
        return [lv.name for lv in self.levels]

    def get_level(self, name: str) -> HierarchyLevel:
        """Retrieve a level by name.

        Args:
            name: Level name to look up.

        Returns:
            Matching HierarchyLevel.

        Raises:
            KeyError: If level name not found.
        """
        for lv in self.levels:
            if lv.name == name:
                return lv
        raise KeyError(f"Hierarchy level '{name}' not found. Available: {self.level_names()}")
