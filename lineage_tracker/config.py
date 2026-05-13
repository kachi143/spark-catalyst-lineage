from dataclasses import dataclass
from typing import Any, Dict
import yaml


@dataclass
class LineageConfig:
    lineage_table: str = "audit.etl_lineage"
    environment: str = "dev"
    capture_raw_plans: bool = True
    capture_physical_plan: bool = True
    auto_write_query_results: bool = False

    @classmethod
    def from_yaml(cls, path: str):
        with open(path, "r", encoding="utf-8") as f:
            raw: Dict[str, Any] = yaml.safe_load(f) or {}
        lineage = raw.get("lineage", {})
        return cls(
            lineage_table=lineage.get("table", cls.lineage_table),
            environment=lineage.get("environment", cls.environment),
            capture_raw_plans=lineage.get("capture_raw_plans", cls.capture_raw_plans),
            capture_physical_plan=lineage.get("capture_physical_plan", cls.capture_physical_plan),
            auto_write_query_results=lineage.get("auto_write_query_results", cls.auto_write_query_results),
        )
