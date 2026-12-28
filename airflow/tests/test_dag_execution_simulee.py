"""Exécute le DAG avec dag.test(), procédures Snowflake simulées : vérifie les chemins, les CALL construits et l'état
final du run.

Usage : python test_dag_execution_simulee.py <dossier dags> <edm_config.json> <scénario>
Scénarios : planifie | rien | manuel | erreur | archivage_ko | echec   (un scénario par processus)
"""
import json, os, sys
DAGS, CONF, SCENARIO = sys.argv[1:4]
os.environ["MWAA_ENV_DEPLOYMENT"] = "HPROD"
sys.path.insert(0, DAGS)
vals = json.load(open(CONF))
vals.update(json.load(open(f"{DAGS}/edlm_c3/ed_uploads/variables.json")))
vals.setdefault("archive_config", {"db": "BD_ADM_OPS_TRV_HPRD", "schema": {"c3": "SH_PLATFORM_ARCHIVE_C1"}})
from airflow.models import Variable
for k, v in vals.items():
    Variable.set(k, v, serialize_json=True)
from airflow.models.dagbag import DagBag
from edlm_utils.utils.operators import ExecuteurProcedureSnowflake

STAGE = "BD_LEGACY_SDD_C3.ED_UPLOADS.TODO_NOM_DU_STAGE"
ID = "0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0"
def plan(fichier, archivable=True):
    dossier = fichier.rpartition("/")[0] + "/" if "/" in fichier else ""
    nom = fichier.rpartition("/")[2]
    return {"fichier": fichier, "id_execution": ID, "source": f"@{STAGE}/{dossier}",
            "motif": "(.*/)?" + nom.replace(".", "[.]"), "archivable": archivable,
            "cible": f"@{STAGE}/archives/20261228/{ID}/{dossier}"}

DETECTION = {"stage": STAGE, "fichiers": ["clients_20261225.csv", "budget/budget_2026_12.xlsx", "Ventes (2).csv"],
             "a_archiver": [], "nb_fichiers_a_charger": 3, "nb_fichiers_a_archiver": 0}
RIEN = {"stage": STAGE, "fichiers": [], "a_archiver": [], "nb_fichiers_a_charger": 0, "nb_fichiers_a_archiver": 0,
        "nb_fichiers_en_erreur_inchanges": 2}
CHARGEMENT = {"statut": "SUCCES", "simulation": False, "id_execution": ID, "nb_fichiers_en_erreur": 0,
              "nb_fichiers_annules": 0, "nb_fichiers_non_archivables": 1,
              "archivage": [plan("budget/budget_2026_12.xlsx"), plan("clients_20261225.csv"),
                            plan("Ventes (2).csv", archivable=False)]}
APPELS = []

def faux_execute(self, context):
    stmt, binds = self._build_call_statement()
    APPELS.append((self.task_id, getattr(self, "map_index", -1), stmt, binds))
    if self.task_id == "Detection_nouveaux_fichiers":
        if SCENARIO == "echec":
            raise RuntimeError("detection KO (simulee)")
        return json.dumps(RIEN if SCENARIO == "rien" else DETECTION)
    if self.task_id == "Chargement_fichiers":
        c = dict(CHARGEMENT)
        if SCENARIO == "erreur":
            c.update(statut="PARTIEL", nb_fichiers_en_erreur=1, archivage=[plan("clients_20261225.csv")],
                     nb_fichiers_non_archivables=0)
        return json.dumps(c)
    if self.task_id == "Archivage_fichier":
        if SCENARIO == "archivage_ko" and "budget" in binds[1]:
            return json.dumps({"statut": "PARTIAL", "msg": "1 ecart(s) de verification : AUCUN fichier source supprime"})
        return json.dumps({"statut": "SUCCESS", "mode": "DEPLACE", "cible": binds[3], "nb_selectionnes": 1})
    if self.task_id == "Bilan_traitement":
        ch, arch = json.loads(binds[1]) if binds[1] else None, json.loads(binds[2])
        if ch is None:
            raise RuntimeError("-20007 pas de resultat de chargement (simule)")
        if ch["nb_fichiers_en_erreur"]:
            raise RuntimeError("-20001 fichier en erreur (simule)")
        if any(a["resultat"]["statut"] != "SUCCESS" for a in arch):
            raise RuntimeError("-20004 archivage en echec (simule)")
        return json.dumps({"statut": "SUCCES"})
    return None
ExecuteurProcedureSnowflake.execute = faux_execute

bag = DagBag(f"{DAGS}/edlm_c3", include_examples=False)
assert not bag.import_errors, bag.import_errors
from airflow.models.dagbag import sync_bag_to_db
sync_bag_to_db(bag, "dags-folder", None)
dag = bag.dags["DAG_SNO_LEGACY_EDLM_ED_UPLOADS_CHARGEMENT_FICHIERS_BIE_30min_c3"]
import pendulum
CONFS = {"planifie": {}, "rien": {}, "manuel": {"fichiers": " clients_20261225.csv, budget/budget_2026_12.xlsx "},
         "erreur": {}, "archivage_ko": {}, "echec": {}}
dr = dag.test(run_conf=CONFS[SCENARIO], logical_date=pendulum.now("UTC"))
etats = {}
for ti in dr.get_task_instances():
    cle = ti.task_id + (f"[{ti.map_index}]" if ti.map_index >= 0 else "")
    etats[cle] = str(ti.state)
print(f"\n=== {SCENARIO} : run {dr.state}")
for k in sorted(etats):
    print(f"   {k:32} {etats[k]}")
for t, mi, stmt, binds in APPELS:
    nom = stmt.split("(")[0].replace("CALL ", "")
    print(f"   CALL {t}{'' if mi in (-1, None) else f'[{mi}]'} -> {nom}", [b if not isinstance(b, str) or len(b) < 90 else b[:87] + "..." for b in binds])
