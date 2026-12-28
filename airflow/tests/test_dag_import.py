"""Import du DAG sous Airflow 3.1 et rendu des CALL (aucune connexion Snowflake).

Usage : python test_dag_import.py <dossier dags> <edm_config.json>
La variable archive_config (base et schéma de SP_ARCHIVE_LOT) est ajoutée ici si edm_config.json ne l'a pas.
"""
import json, os, sys
DAGS, CONF = sys.argv[1:3]
os.environ["MWAA_ENV_DEPLOYMENT"] = "HPROD"
sys.path.insert(0, DAGS)
vals = json.load(open(CONF))
vals.update(json.load(open(f"{DAGS}/edlm_c3/ed_uploads/variables.json")))
vals.setdefault("archive_config", {"db": "BD_ADM_OPS_TRV_HPRD", "schema": {"c3": "SH_PLATFORM_ARCHIVE_C1"}})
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
dag = bag.dags["DAG_SNO_LEGACY_EDLM_ED_UPLOADS_CHARGEMENT_FICHIERS_BIE_30min_c3"]
print("schedule:", dag.timetable.summary, "| tz:", dag.timezone, "| max_active_runs:", dag.max_active_runs,
      "| catchup:", dag.catchup, "| tags:", sorted(dag.tags))
for t in dag.topological_sort():
    print(f"  {t.task_id:30} trigger_rule={t.trigger_rule:30} amont={sorted(t.upstream_task_ids)}")
import jinja2
class J(dict):
    __getattr__ = dict.__getitem__
ctx = {"params": {"simulation": False, "forcer": False}, "var": {"json": J(vals)}}
env_j = jinja2.Environment()
r = lambda x: env_j.from_string(x).render(**ctx) if isinstance(x, str) else x
for tid in ("Detection_nouveaux_fichiers",):   # les autres CALL lisent des XCom : voir test_dag_execution_simulee.py
    t = dag.get_task(tid)
    t2 = t.__class__.__new__(t.__class__); t2.__dict__.update(t.__dict__)
    t2.procedure_params = [r(x) for x in t.procedure_params]
    t2.database, t2.schema = r(t.database), r(t.schema)
    print(tid, "->", t2._build_call_statement()[0])
m = dag.get_task("Archivage_fichier")
pk = m.partial_kwargs
print("Archivage_fichier (mappée) ->", r(pk["snowflake_procedure_name"]), "| base:", r(pk["database"]), "| schéma:", r(pk["schema"]),
      "| conn:", r(pk["snowflake_conn_id"]))
