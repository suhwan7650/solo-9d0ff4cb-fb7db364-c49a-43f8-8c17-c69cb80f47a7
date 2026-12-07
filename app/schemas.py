"""Pydantic models for the two NodeDrainPolicy API versions.

Old format (v1): ``maxWaitSeconds`` lives at the top level of the spec.
New format (v2): it lives inside ``drainConfig`` and the top-level field is
rejected.  Both versions are accepted on read; every write is normalized to
v2 before it hits SQLite.
"""
from __future__ import annotations

from typing import Any, Optional

from pydantic import BaseModel, ConfigDict, Field

ALIAS = ConfigDict(populate_by_name=True, alias_generator=lambda s: _camel(s),
                    extra="forbid", protected_namespaces=())


def _camel(snake: str) -> str:
    head, *tail = snake.split("_")
    return head + "".join(part.title() for part in tail)


class DrainConfig(BaseModel):
    model_config = ALIAS

    max_wait_seconds: int = Field(ge=1, description="等待上限（秒），新版放入排空配置")
    grace_period_seconds: int = Field(default=30, ge=0)
    force_after_grace: bool = False


class SpecV2(BaseModel):
    """New format: waiting cap nested under drainConfig."""

    model_config = ALIAS

    node_selector: dict[str, str] = Field(default_factory=dict)
    drain_config: DrainConfig
    evict_pvcs: bool = Field(default=True, alias="evictPVCs")


class LegacyDrainConfig(BaseModel):
    """v1 payloads may already carry a partial drainConfig (without the cap)."""

    model_config = ALIAS

    grace_period_seconds: int = Field(default=30, ge=0)
    force_after_grace: bool = False


class SpecV1(BaseModel):
    """Old format: waiting cap at the top level of the spec."""

    model_config = ALIAS

    node_selector: dict[str, str] = Field(default_factory=dict)
    max_wait_seconds: int = Field(ge=1, description="等待上限（秒），旧版顶层字段")
    drain_config: Optional[LegacyDrainConfig] = None
    evict_pvcs: bool = Field(default=True, alias="evictPVCs")


class ObjectMeta(BaseModel):
    model_config = ALIAS

    name: str = Field(min_length=1, max_length=128)
    labels: dict[str, str] = Field(default_factory=dict)


class PolicyEnvelopeV1(BaseModel):
    model_config = ALIAS

    api_version: str = "drain.platform.example.com/v1"
    kind: str = "NodeDrainPolicy"
    metadata: ObjectMeta
    spec: SpecV1


class PolicyEnvelopeV2(BaseModel):
    model_config = ALIAS

    api_version: str = "drain.platform.example.com/v2"
    kind: str = "NodeDrainPolicy"
    metadata: ObjectMeta
    spec: SpecV2


class PolicyView(BaseModel):
    """Serialized view of a stored row (spec always v2)."""

    model_config = ALIAS

    name: str
    spec: dict[str, Any]
    is_legacy: bool
    resource_version: int
    generation: int
    created_at: str
    updated_at: str
    migrated_at: Optional[str] = None


class LegacyPolicyView(BaseModel):
    """v1 projection: the waiting cap is hoisted back to the top level."""

    model_config = ALIAS

    name: str
    spec: dict[str, Any]
    is_legacy: bool
    resource_version: int
    generation: int
    created_at: str
    updated_at: str
    migrated_at: Optional[str] = None


class DecommissionStatus(BaseModel):
    model_config = ALIAS

    legacy_write_allowed: bool
    legacy_policy_count: int
    legacy_policies: list[str]


class BatchResult(BaseModel):
    model_config = ALIAS

    migrated: list[str]
    conflicts: list[str]
    remaining_legacy: int
    running: bool


class DailyLedgerEntry(BaseModel):
    """One UTC day's totals; rolled-up and surviving detail are merged."""

    model_config = ALIAS

    day: str
    batches: int = Field(description="当日批次总数（已归并+未归并，各算一次）")
    candidates: int = Field(description="候选数合计")
    migrated: int = Field(description="迁成数合计")
    conflicts: int = Field(description="冲突数合计")
    rolled_up_batches: int = Field(description="已并入日合计的批次数")
    detail_batches: int = Field(description="仍保留为明细的批次数")


class RollupResult(BaseModel):
    model_config = ALIAS

    rolled_up: int
    days: list[str]
    remaining: int = Field(description="仍待归并的旧明细条数")
    cutoff_id: Optional[int] = None


class RollupState(BaseModel):
    model_config = ALIAS

    last_run_at: Optional[str] = None
    last_day: Optional[str] = None
    rows_rolled_up: int
    pending_candidates: int = Field(
        description="保留窗口之外、等待归并的明细条数"
    )
