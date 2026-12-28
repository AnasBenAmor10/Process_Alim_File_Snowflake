"""Exécute le DAG avec dag.test(), procédures Snowflake simulées : vérifie les chemins, les CALL construits et l'état
final du run.

Usage : python test_dag_execution_simulee.py <dossier dags> <edm_config.json> <scénario>
Scénarios : planifie | rien | manuel | archivage_seul | sans_archivage | archivage_ko | erreur | echec   (un scénario par processus)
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
DETECTIONS = {
    "archivage_ko": {"fichiers": ["clients_20261225.csv"], "nb_fichiers_a_charger": 1, "nb_fichiers_a_archiver": 0},
    "planifie": {"fichiers": ["clients_20261225.csv", "budget_2026_12.xlsx"], "nb_fichiers_a_charger": 2, "nb_fichiers_a_archiver": 0},
    "rien": {"fichiers": [], "nb_fichiers_a_charger": 0, "nb_fichiers_a_archiver": 0, "nb_fichiers_en_erreur_inchanges": 2},
    "archivage_seul": {"fichiers": [], "nb_fichiers_a_charger": 0, "nb_fichiers_a_archiver": 1},
    "sans_archivage": {"fichiers": ["ventes (2).csv"], "nb_fichiers_a_charger": 1, "nb_fichiers_a_archiver": 0},
    "erreur": {"fichiers": ["clients_20261225.csv", "ventes_ko.csv"], "nb_fichiers_a_charger": 2, "nb_fichiers_a_archiver": 0},
}
ARCHIVAGE = {"source": f"@{STAGE}/", "motif": "(.*/)?(budget_2026_12[.]xlsx|clients_20261225[.]csv)",
             "cible": f"@{STAGE}/archives/20261228/0f1e2d3c/", "nb_fichiers": 2}
APPELS = []

def faux_execute(self, context):
    stmt, binds = self._build_call_statement()
    APPELS.append((self.task_id, stmt, binds))
    if self.task_id == "Detection_nouveaux_fichiers":
        if SCENARIO == "echec":
            raise RuntimeError("detection KO (simulee)")
        return json.dumps(DETECTIONS[SCENARIO])
    if self.task_id == "Chargement_fichiers":
        if SCENARIO == "erreur":
            raise RuntimeError("-20001 fichier en erreur (simule)")
        statut = "AUCUN_FICHIER" if SCENARIO == "archivage_seul" else "SUCCES"
        return json.dumps({"statut": statut, "archivage": None if SCENARIO == "sans_archivage" else ARCHIVAGE})
    if self.task_id == "Archivage_fichiers":
        if SCENARIO == "archivage_ko":
            return json.dumps({"statut": "PARTIAL", "msg": "1 ecart(s) de verification : AUCUN fichier source supprime"})
        return json.dumps({"statut": "SUCCESS", "mode": binds[4], "cible": binds[3], "nb_selectionnes": 2})
    return None
ExecuteurProcedureSnowflake.execute = faux_execute

bag = DagBag(f"{DAGS}/edlm_c3", include_examples=False)
assert not bag.import_errors, bag.import_errors
from airflow.models.dagbag import sync_bag_to_db
sync_bag_to_db(bag, "dags-folder", None)
dag = bag.dags["DAG_SNO_LEGACY_EDLM_DRC_CHARGEMENT_FICHIERS_BIE_quotidien_c3"]
import pendulum
conf = {"fichiers": " clients_20261225.csv, budget_2026_12.xlsx "} if SCENARIO == "manuel" else {}
dr = dag.test(run_conf=conf, logical_date=pendulum.now("UTC"))
print(f"\n=== {SCENARIO} : run {dr.state}")
for ti in sorted(dr.get_task_instances(), key=lambda t: t.task_id):
    print(f"   {ti.task_id:30} {ti.state}")
for t, stmt, binds in APPELS:
    print(f"   CALL {t} -> {stmt.split('(')[0].replace('CALL ', '')}",
          [b if not isinstance(b, str) or len(b) < 90 else b[:87] + "..." for b in binds])
