class SparkPlanExtractor:
    def extract_from_dataframe(self, df):
        qe = df._jdf.queryExecution()
        plans = {
            "logical_plan": self._safe_to_string(qe.logical()),
            "analyzed_plan": self._safe_to_string(qe.analyzed()),
            "optimized_plan": self._safe_to_string(qe.optimizedPlan()),
            "physical_plan": self._safe_to_string(qe.executedPlan()),
        }
        return plans

    def _safe_to_string(self, java_obj):
        try:
            return java_obj.toString()
        except Exception:
            return None
