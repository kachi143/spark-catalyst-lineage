class DatabricksContextProvider:
    def __init__(self, dbutils=None):
        self.dbutils = dbutils

    def get_context(self):
        context = {
            "notebook_path": None,
            "job_id": None,
            "run_id": None,
        }

        if self.dbutils is None:
            return context

        try:
            ctx = self.dbutils.notebook.entry_point.getDbutils().notebook().getContext()
            context["notebook_path"] = self._get_tag(ctx, "notebook_path") or self._safe_get(ctx.notebookPath())
            context["job_id"] = self._get_tag(ctx, "jobId")
            context["run_id"] = self._get_tag(ctx, "runId")
        except Exception:
            pass

        return context

    def _safe_get(self, value):
        try:
            return value.get()
        except Exception:
            return None

    def _get_tag(self, ctx, key):
        try:
            tags = ctx.tags()
            if tags.contains(key):
                return tags.apply(key)
        except Exception:
            return None
        return None
