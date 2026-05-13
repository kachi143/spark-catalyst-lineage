import re
from typing import List


class CatalystPlanParser:
    OPERATION_KEYWORDS = [
        "Project", "Filter", "Join", "Aggregate", "Window", "Union", "Sort",
        "Generate", "Exchange", "Relation", "SubqueryAlias", "Limit", "Distinct",
        "Expand", "SerializeFromObject", "DeserializeToObject"
    ]

    def parse(self, plan_text: str):
        plan_text = plan_text or ""
        return {
            "source_objects": self.extract_sources(plan_text),
            "columns": self.extract_columns(plan_text),
            "operations": self.extract_operations(plan_text),
            "join_conditions": self.extract_join_conditions(plan_text),
            "filter_conditions": self.extract_filter_conditions(plan_text),
        }

    def extract_sources(self, plan_text: str) -> List[str]:
        sources = set()

        patterns = [
            r"Relation\s+([`\w\.]+)",
            r"Relation\s+\[.*?\]\s+([`\w\.]+)",
            r"UnresolvedRelation\s+\[([^\]]+)\]",
            r"SubqueryAlias\s+[`]?([\w]+\.[\w]+(?:\.[\w]+)?)`?",
            r"HiveTableRelation\s+[`]?([\w]+\.[\w]+(?:\.[\w]+)?)`?",
        ]

        for pattern in patterns:
            for match in re.findall(pattern, plan_text):
                cleaned = self._clean_relation(match)
                if self._looks_like_table(cleaned):
                    sources.add(cleaned)

        return sorted(sources)

    def extract_columns(self, plan_text: str) -> List[str]:
        columns = set()

        for col in re.findall(r"([a-zA-Z_][a-zA-Z0-9_]*)#\d+", plan_text):
            if not self._is_noise_token(col):
                columns.add(col)

        for col in re.findall(r"`([^`]+)`#\d+", plan_text):
            if not self._is_noise_token(col):
                columns.add(col)

        return sorted(columns)

    def extract_operations(self, plan_text: str) -> List[str]:
        return [op for op in self.OPERATION_KEYWORDS if op in plan_text]

    def extract_join_conditions(self, plan_text: str) -> List[str]:
        conditions = []
        for line in plan_text.splitlines():
            if "Join" in line:
                match = re.search(r"Join\s+\w+,\s*(.*)", line)
                if match:
                    conditions.append(match.group(1).strip())
        return conditions

    def extract_filter_conditions(self, plan_text: str) -> List[str]:
        conditions = []
        for line in plan_text.splitlines():
            if "Filter" in line:
                condition = line.split("Filter", 1)[-1].strip()
                conditions.append(condition)
        return conditions

    def _clean_relation(self, value: str) -> str:
        value = value.replace("`", "").replace("[", "").replace("]", "")
        value = value.replace(", ", ".").replace(",", ".")
        return value.strip()

    def _looks_like_table(self, value: str) -> bool:
        if not value or "." not in value:
            return False
        bad_prefixes = ("Project", "Filter", "Join", "Aggregate")
        return not value.startswith(bad_prefixes)

    def _is_noise_token(self, token: str) -> bool:
        return token.lower() in {"true", "false", "null"}
