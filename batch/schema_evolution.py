"""Shared normalization and schema-evolution decisions for batch sources."""

from __future__ import annotations

import re
from dataclasses import asdict, dataclass, field
from enum import StrEnum
from typing import Iterable, Mapping


class SchemaEvolutionMode(StrEnum):
    FIXED = "FIXED"
    AUTO_COLUMNS_ONLY = "AUTO_COLUMNS_ONLY"
    AUTO_OBJECTS_AND_COLUMNS = "AUTO_OBJECTS_AND_COLUMNS"


DEFAULT_SCHEMA_EVOLUTION_MODE = {
    "rdbms": SchemaEvolutionMode.FIXED,
    "google_sheets": SchemaEvolutionMode.AUTO_COLUMNS_ONLY,
    "google_drive": SchemaEvolutionMode.AUTO_OBJECTS_AND_COLUMNS,
}

SUPPORTED_SCHEMA_EVOLUTION_MODES = {
    "rdbms": frozenset(SchemaEvolutionMode),
    "google_sheets": frozenset(
        {SchemaEvolutionMode.FIXED, SchemaEvolutionMode.AUTO_COLUMNS_ONLY}
    ),
    "google_drive": frozenset(SchemaEvolutionMode),
}


def normalize_column_name(name: str) -> str:
    normalized = re.sub(r"[^a-z0-9]+", "_", (name or "").strip().lower()).strip("_")
    if not normalized:
        return "unnamed_col"
    return f"col_{normalized}" if normalized[0].isdigit() else normalized


def normalize_dataset_name(name: str) -> str:
    normalized = re.sub(r"[^a-z0-9]+", "_", (name or "").strip().lower()).strip("_")
    if not normalized:
        return "unnamed_dataset"
    if normalized[0].isdigit():
        normalized = f"ds_{normalized}"
    return normalized[:1024]


def normalize_table_name(name: str) -> str:
    without_extension = re.sub(
        r"\.(csv|tsv|xlsx|xls)$", "", name or "", flags=re.IGNORECASE
    )
    return normalize_dataset_name(without_extension)


def find_normalization_collisions(names: Iterable[str], *, kind: str) -> dict[str, list[str]]:
    normalizer = normalize_column_name if kind == "column" else normalize_table_name
    grouped: dict[str, list[str]] = {}
    for source_name in names:
        grouped.setdefault(normalizer(source_name), []).append(source_name)
    return {
        normalized: originals
        for normalized, originals in grouped.items()
        if len(set(originals)) > 1
    }


def resolve_schema_evolution_mode(
    connector_type: str,
    configured_mode: str | SchemaEvolutionMode | None,
) -> SchemaEvolutionMode:
    connector = (connector_type or "").strip().lower()
    if connector not in DEFAULT_SCHEMA_EVOLUTION_MODE:
        raise ValueError(f"Unsupported executable batch connector type: {connector_type!r}")
    mode = (
        SchemaEvolutionMode(str(configured_mode).upper())
        if configured_mode
        else DEFAULT_SCHEMA_EVOLUTION_MODE[connector]
    )
    if mode not in SUPPORTED_SCHEMA_EVOLUTION_MODES[connector]:
        raise ValueError(
            f"{mode.value} is not supported for connector type {connector!r}"
        )
    return mode


@dataclass(frozen=True)
class SourceColumn:
    name: str
    data_type: str
    nullable: bool = True


@dataclass(frozen=True)
class SourceObject:
    source_id: str
    name: str
    columns: tuple[SourceColumn, ...] = ()
    source_schema: str | None = None
    worksheet: str | None = None


@dataclass(frozen=True)
class ConfiguredColumn:
    name: str
    data_type: str
    required: bool = False
    key: bool = False
    incremental: bool = False
    partition: bool = False


@dataclass(frozen=True)
class ConfiguredObject:
    config_id: str
    source_id: str
    name: str
    columns: tuple[ConfiguredColumn, ...] = ()


@dataclass(frozen=True)
class DriftAction:
    change_type: str
    source_id: str
    object_name: str
    column_name: str | None
    action: str
    severity: str
    old_type: str | None = None
    new_type: str | None = None
    details: Mapping[str, object] = field(default_factory=dict)


def build_decision_matrix(
    *,
    connector_type: str,
    mode: str | SchemaEvolutionMode | None,
    discovered_objects: Iterable[SourceObject],
    configured_objects: Iterable[ConfiguredObject],
) -> list[DriftAction]:
    """Return non-destructive, policy-resolved drift actions."""
    resolved_mode = resolve_schema_evolution_mode(connector_type, mode)
    discovered = {item.source_id: item for item in discovered_objects}
    configured = {item.source_id: item for item in configured_objects}
    actions: list[DriftAction] = []

    for normalized, originals in find_normalization_collisions(
        (item.name for item in discovered.values()), kind="object"
    ).items():
        actions.append(
            DriftAction(
                "normalization_collision", "", normalized, None, "ignore", "critical",
                details={"source_names": originals},
            )
        )

    for source_id, live_object in discovered.items():
        stored_object = configured.get(source_id)
        if stored_object is None:
            apply_object = resolved_mode == SchemaEvolutionMode.AUTO_OBJECTS_AND_COLUMNS
            actions.append(
                DriftAction(
                    "object_added",
                    source_id,
                    live_object.name,
                    None,
                    "create_full_load_config" if apply_object else "ignore",
                    "warning",
                )
            )
            continue

        live_columns = {normalize_column_name(col.name): col for col in live_object.columns}
        stored_columns = {
            normalize_column_name(col.name): col for col in stored_object.columns
        }
        for normalized, originals in find_normalization_collisions(
            (col.name for col in live_object.columns), kind="column"
        ).items():
            actions.append(
                DriftAction(
                    "normalization_collision",
                    source_id,
                    live_object.name,
                    normalized,
                    "ignore",
                    "critical",
                    details={"source_names": originals},
                )
            )

        for normalized, live_column in live_columns.items():
            stored_column = stored_columns.get(normalized)
            if stored_column is None:
                apply_column = resolved_mode != SchemaEvolutionMode.FIXED
                actions.append(
                    DriftAction(
                        "column_added",
                        source_id,
                        live_object.name,
                        normalized,
                        "add_included_column" if apply_column else "ignore",
                        "warning",
                        new_type=live_column.data_type,
                    )
                )
            elif stored_column.data_type.upper() != live_column.data_type.upper():
                actions.append(
                    DriftAction(
                        "type_changed",
                        source_id,
                        live_object.name,
                        normalized,
                        "retain_configured_type",
                        "critical",
                        old_type=stored_column.data_type,
                        new_type=live_column.data_type,
                    )
                )

        for normalized, stored_column in stored_columns.items():
            if normalized not in live_columns:
                is_critical = any(
                    (
                        stored_column.required,
                        stored_column.key,
                        stored_column.incremental,
                        stored_column.partition,
                    )
                )
                actions.append(
                    DriftAction(
                        "column_removed",
                        source_id,
                        live_object.name,
                        normalized,
                        "retain_configuration",
                        "critical" if is_critical else "warning",
                        old_type=stored_column.data_type,
                    )
                )

    for source_id, stored_object in configured.items():
        if source_id not in discovered:
            actions.append(
                DriftAction(
                    "object_removed",
                    source_id,
                    stored_object.name,
                    None,
                    "retain_configuration",
                    "critical",
                )
            )
    return actions


def summarize_drift(actions: Iterable[DriftAction]) -> dict[str, object]:
    materialized = list(actions)
    ignored = {"ignore", "retain_configuration", "retain_configured_type"}
    return {
        "severity": (
            "critical"
            if any(action.severity == "critical" for action in materialized)
            else "warning"
        ),
        "change_count": len(materialized),
        "applied_actions": [
            asdict(action) for action in materialized if action.action not in ignored
        ],
        "ignored_actions": [
            asdict(action) for action in materialized if action.action in ignored
        ],
    }
