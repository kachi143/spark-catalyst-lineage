from dataclasses import dataclass, field
from datetime import datetime
from typing import Dict, List, Optional
from uuid import uuid4


@dataclass
class LineageRecord:
    query_name: str
    query_type: str
    environment: str
    sql_text: Optional[str] = None
    source_objects: List[str] = field(default_factory=list)
    target_object: Optional[str] = None
    columns: List[str] = field(default_factory=list)
    operations: List[str] = field(default_factory=list)
    join_conditions: List[str] = field(default_factory=list)
    filter_conditions: List[str] = field(default_factory=list)
    write_mode: Optional[str] = None
    tags: Dict[str, str] = field(default_factory=dict)
    notebook_path: Optional[str] = None
    job_id: Optional[str] = None
    run_id: Optional[str] = None
    logical_plan: Optional[str] = None
    analyzed_plan: Optional[str] = None
    optimized_plan: Optional[str] = None
    physical_plan: Optional[str] = None
    lineage_id: str = field(default_factory=lambda: str(uuid4()))
    event_timestamp: datetime = field(default_factory=datetime.utcnow)

    def as_dict(self):
        return {
            "lineage_id": self.lineage_id,
            "event_timestamp": self.event_timestamp,
            "environment": self.environment,
            "notebook_path": self.notebook_path,
            "job_id": self.job_id,
            "run_id": self.run_id,
            "query_name": self.query_name,
            "query_type": self.query_type,
            "sql_text": self.sql_text,
            "source_objects": self.source_objects,
            "target_object": self.target_object,
            "columns": self.columns,
            "operations": self.operations,
            "join_conditions": self.join_conditions,
            "filter_conditions": self.filter_conditions,
            "write_mode": self.write_mode,
            "tags": self.tags,
            "logical_plan": self.logical_plan,
            "analyzed_plan": self.analyzed_plan,
            "optimized_plan": self.optimized_plan,
            "physical_plan": self.physical_plan,
        }
