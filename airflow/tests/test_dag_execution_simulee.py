"""Exécute le DAG avec dag.test(), procédures Snowflake simulées : vérifie les chemins, les CALL construits et l'état
final du run.

Usage : python test_dag_execution_simulee.py <dossier dags> <edm_config.json> <scénario>
Scénarios : planifie | rien | manuel | erreur | echec   (un scénario par processus)
"""
import json, os, sys
DAGS, CONF, SCENARIO = sys.argv[1:4]
os.environ["MWAA_ENV_DEPLOYMENT"] = "HPROD"
sys.path.insert(0, DAGS)
vals = json.load(open(CONF))
vals.update(json.load(open(f"{DAGS}/edlm_c3/drc/variables.json")))
from airflow.models import Variable
for k, v in vals.items():
    Variable.set(k, v, serialize_json=True)
from airflow.models.dagbag import DagBag
from edlm_utils.utils.operators import ExecuteurProcedureSnowflake

STAGE = "BD_LEGACY_SDD_C3.ED_UPLOADS.TODO_NOM_DU_STAGE"
DETECTION = {"stage": STAGE, "fichiers": ["clients_20261225.csv", "budget/budget_2026_12.xlsx"], "a_archiver": [],
             "nb_fichiers_a_charger": 2, "nb_fichiers_a_archiver": 0}
RIEN = {"stage": STAGE, "fichiers": [], "a_archiver": [], "nb_fichiers_a_charger": 0, "nb_fichiers_a_archiver": 0,
        "nb_fichiers_en_erreur_inchanges": 2}
APPELS = []

def faux_execute(self, context):
    stmt, binds = self._build_call_statement()
    APPELS.append((self.task_id, stmt, binds))
    if self.task_id == "Detection_nouveaux_fichiers":
        if SCENARIO == "echec":
            raise RuntimeError("detection KO (simulee)")
        return json.dumps(RIEN if SCENARIO == "rien" else DETECTION)
    if self.task_id == "Chargement_fichiers":
        if SCENARIO == "erreur":
            raise RuntimeError("-20001 fichier en erreur (simule, apres archivage des fichiers charges)")
        return json.dumps({"statut": "SUCCES", "nb_fichiers_charges": 2, "nb_archives_ok": 2, "nb_archivages_ko": 0})
    return None
ExecuteurProcedureSnowflake.execute = faux_execute

bag = DagBag(f"{DAGS}/edlm_c3", include_examples=False)
assert not bag.import_errors, bag.import_errors
from airflow.models.dagbag import sync_bag_to_db
sync_bag_to_db(bag, "dags-folder", None)
dag = bag.dags["DAG_SNO_LEGACY_EDLM_DRC_CHARGEMENT_FICHIERS_BIE_quotidien_c3"]
import pendulum
CONFS = {"planifie": {}, "rien": {}, "manuel": {"fichiers": " clients_20261225.csv, budget/budget_2026_12.xlsx "},
         "erreur": {}, "echec": {}}
dr = dag.test(run_conf=CONFS[SCENARIO], logical_date=pendulum.now("UTC"))
print(f"\n=== {SCENARIO} : run {dr.state}")
for ti in sorted(dr.get_task_instances(), key=lambda t: t.task_id):
    print(f"   {ti.task_id:30} {ti.state}")
for t, stmt, binds in APPELS:
    print(f"   CALL {t} -> {stmt.split('(')[0].replace('CALL ', '')}",
          [b if not isinstance(b, str) or len(b) < 90 else b[:87] + "..." for b in binds])
