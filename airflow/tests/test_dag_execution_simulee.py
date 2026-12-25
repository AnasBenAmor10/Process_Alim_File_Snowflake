"""Exécute le DAG avec dag.test(), procédures Snowflake simulées : vérifie le branchement et les CALL construits."""
import json, os, sys
DAGS, CONF = sys.argv[1:3]
os.environ["MWAA_ENV_DEPLOYMENT"] = "HPROD"
sys.path.insert(0, DAGS)
vals = json.load(open(CONF))
vals.update(json.load(open(f"{DAGS}/edlm_c3/ed_uploads/variables.json")))
from airflow.models import Variable
for k, v in vals.items():
    Variable.set(k, v, serialize_json=True)
from airflow.models.dagbag import DagBag
from edlm_utils.utils.operators import ExecuteurProcedureSnowflake
APPELS = []
DETECTION = json.dumps({"stage": "BD_LEGACY_SDD_C3.ED_UPLOADS.TODO_NOM_DU_STAGE", "fichiers": ["clients_20261225.csv"],
                        "a_archiver": [], "nb_fichiers_stage": 2, "nb_fichiers_sans_regle": 1})
ECHEC_DETECTION = {"actif": False}
def faux_execute(self, context):
    stmt, binds = self._build_call_statement()
    APPELS.append((self.task_id, stmt, binds))
    if self.task_id == "Detection_nouveaux_fichiers":
        if ECHEC_DETECTION["actif"]:
            raise RuntimeError("detection KO (simulee)")
        return DETECTION
    return {"statut": "SUCCES"}
ExecuteurProcedureSnowflake.execute = faux_execute
bag = DagBag(f"{DAGS}/edlm_c3", include_examples=False)
assert not bag.import_errors, bag.import_errors
from airflow.models.dagbag import sync_bag_to_db
sync_bag_to_db(bag, "dags-folder", None)
dag = bag.dags["DAG_SNO_LEGACY_EDLM_ED_UPLOADS_CHARGEMENT_FICHIERS_BIE_15min_c3"]
import pendulum
def run(nom, conf):
    APPELS.clear()
    dr = dag.test(run_conf=conf, logical_date=pendulum.now("UTC").add(seconds=len(nom)))
    etats = {ti.task_id: ti.state for ti in dr.get_task_instances()}
    print(f"\n=== {nom} : run {dr.state}")
    print("   états :", etats)
    for t, stmt, binds in APPELS:
        print("  ", t, "->", stmt.split(".")[-1], binds)
SCENARIOS = {
    "planifie": ({}, False),
    "manuel": ({"fichiers": " clients_20261225.csv, budget/budget_2026_12.xlsx ", "simulation": True}, False),
    "forcer": ({"forcer": True}, False),
    "echec": ({}, True),
}
conf, echec = SCENARIOS[sys.argv[3]]
ECHEC_DETECTION["actif"] = echec
run(sys.argv[3], conf)
