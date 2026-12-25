import json, os, sys
DAGS, CONF = sys.argv[1:3]
os.environ["MWAA_ENV_DEPLOYMENT"] = "HPROD"
sys.path.insert(0, DAGS)
vals = json.load(open(CONF))
vals.update(json.load(open(f"{DAGS}/edlm_c3/ed_uploads/variables.json")))
from edlm_utils.utils import config_sources
class Src:
    root = staticmethod(lambda n: f"var.json.{n}")
    macros = staticmethod(lambda: {})
    get = staticmethod(lambda n: vals.get(n))
config_sources.set_source(Src())
from airflow.models.dagbag import DagBag
bag = DagBag(f"{DAGS}/edlm_c3", include_examples=False)
assert not bag.import_errors, bag.import_errors
print(sorted(bag.dags))
dag = bag.dags["DAG_SNO_LEGACY_EDLM_ED_UPLOADS_CHARGEMENT_FICHIERS_BIE_15min_c3"]
print("schedule:", dag.timetable.summary, "| max_active_runs:", dag.max_active_runs, "| tags:", sorted(dag.tags))
print("params:", {k: dag.params[k] for k in ("simulation", "forcer", "env")})
t = dag.get_task("Chargement_nouveaux_fichiers")
print("upstream:", t.upstream_task_ids, "| default_args retries:", t.retries, t.execution_timeout)
print("template fields:", t.procedure_params, t.database, t.schema, t.snowflake_conn_id)
import jinja2
class J(dict):
    __getattr__ = dict.__getitem__
for p in ({"simulation": False, "forcer": False}, {"simulation": True, "forcer": True}):
    ctx = {"params": p, "var": {"json": J({k: v for k, v in vals.items()})}}
    env_j = jinja2.Environment()
    rendu = [env_j.from_string(x).render(**ctx) if isinstance(x, str) else x for x in t.procedure_params]
    t2 = t.__class__.__new__(t.__class__); t2.__dict__.update(t.__dict__); t2.procedure_params = rendu
    print(p, "->", t2._build_call_statement())
    print("   ", env_j.from_string(t.database).render(**ctx), env_j.from_string(t.schema).render(**ctx))
