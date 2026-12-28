"""Import du DAG sous Airflow 3.1 et rendu des CALL (aucune connexion Snowflake).

Usage : python test_dag_import.py <dossier dags> <edm_config.json>
"""
import json, os, sys
DAGS, CONF = sys.argv[1:3]
os.environ["MWAA_ENV_DEPLOYMENT"] = "HPROD"
sys.path.insert(0, DAGS)
vals = json.load(open(CONF))
vals.update(json.load(open(f"{DAGS}/edlm_c3/drc/variables.json")))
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
dag = bag.dags["DAG_SNO_LEGACY_EDLM_DRC_CHARGEMENT_FICHIERS_BIE_quotidien_c3"]
print("schedule:", dag.timetable.summary, "| tz:", dag.timezone, "| max_active_runs:", dag.max_active_runs,
      "| catchup:", dag.catchup, "| tags:", sorted(dag.tags))
for t in dag.topological_sort():
    print(f"  {t.task_id:30} trigger_rule={t.trigger_rule:30} amont={sorted(t.upstream_task_ids)}")
import jinja2
class J(dict):
    __getattr__ = dict.__getitem__
class TI:
    xcom_pull = staticmethod(lambda task_ids=None: {"source": "@STG/", "motif": "(.*/)?(a[.]csv)", "cible": "@STG/archives/20261228/x/"}
                             if task_ids == "Fichiers_a_archiver" else '{"fichiers": ["clients_20261225.csv"]}')
ctx = {"params": {"simulation": False, "forcer": False, "fichiers": ""}, "var": {"json": J(vals)}, "ti": TI()}
env_j = jinja2.Environment()
r = lambda x: env_j.from_string(x).render(**ctx) if isinstance(x, str) else x
for tid in ("Detection_nouveaux_fichiers", "Chargement_fichiers", "Archivage_fichiers"):
    t = dag.get_task(tid)
    t2 = t.__class__.__new__(t.__class__); t2.__dict__.update(t.__dict__)
    t2.procedure_params = [r(x) for x in t.procedure_params]
    t2.snowflake_procedure_name = r(t.snowflake_procedure_name)
    t2.database, t2.schema = r(t.database), r(t.schema)
    stmt, binds = t2._build_call_statement()
    print(tid, "->", stmt, binds)
