"""DRC - Chargement des fichiers déposés sur le stage (schéma ED_UPLOADS), chaque jour toutes les 30 minutes de 7h15
à 19h45 (C3).

Deux procédures Snowflake (airflow/sql/ED_UPLOADS_AIRFLOW.sql du dépôt Process_Alim_File_Snowflake), aucun SQL dans
le DAG :

    Start >> Choix_mode >> Detection_nouveaux_fichiers >> Fichiers_a_traiter >> Chargement_fichiers
                        >> Lancement_direct ----------------------------------->

  - Choix_mode : champ "fichiers" rempli -> Lancement_direct (pas de contrôle) ; vide -> Detection_nouveaux_fichiers.
  - Detection_nouveaux_fichiers : CALL SP_DETECTER_NOUVEAUX_FICHIERS(stage, forcer) -> liste en JSON (XCom).
    Un fichier en erreur n'est repris que s'il a été redéposé (nom, taille ou date de dépôt différents).
  - Fichiers_a_traiter : rien à charger ni à archiver -> le run s'arrête là, en succès.
  - Chargement_fichiers : CALL SP_LANCER_CHARGEMENT(stage, <JSON du contrôle ou noms donnés>, simulation, TRUE,
    procédure d'archivage). La procédure charge les fichiers (SP_CHARGER_FICHIERS), archive chaque fichier chargé
    avec succès (SP_ARCHIVE_LOT, mode DEPLACE, vers archives/AAAAMMJJ/<id_execution>/), note le résultat dans
    LOG_CHARGEMENT_FICHIER, puis échoue (-20001) s'il reste un fichier en erreur ou (-20004) si un archivage a échoué.
    Un fichier en erreur n'est jamais déplacé.

Lancement manuel (Trigger DAG w/ config) :
  - fichiers   : noms séparés par des virgules, relatifs à la racine du stage (ex. "clients_20261225.csv, budget.xlsx") ;
                 vide = contrôle automatique ;
  - simulation : true = contrôles complets, aucune table écrite, aucun fichier déplacé ;
  - forcer     : true = le contrôle garde tous les fichiers présents qui ont une règle, même déjà chargés ou en erreur.
Un run planifié prend les valeurs par défaut (vide, false, false).

Planification : clé "schedule" de la variable ("15,45 7-19 * * *" : 7h15, 7h45, ..., 19h45, heure de Paris), sans
rattrapage. max_active_runs=1 : deux runs ne traitent jamais les mêmes fichiers en même temps.
Attentes : aucune (ni entre DAGs, ni sur une source). Asset de fin : aucun (trigger_upstream_evt=False).
"""
import json

import pendulum

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Param, task

from edlm_utils.utils.common_dag import common_dag
from edlm_utils.utils.dag_config import DagConfig
from edlm_utils.utils.envs import ENVS
from edlm_utils.utils.operators import ExecuteurProcedureSnowflake

# Fichiers à charger : noms donnés au lancement, sinon JSON rendu par le contrôle
FICHIERS_A_CHARGER = (
    "{% set demandes = (params.fichiers or '') | trim %}"
    "{% if demandes %}{{ demandes }}"
    "{% else %}{% set detection = ti.xcom_pull(task_ids='Detection_nouveaux_fichiers') %}"
    "{{ detection if detection is string else (detection | tojson) }}{% endif %}"
)

for env in ENVS:
    cfg = DagConfig("var_dag_edlm_drc_chargement_fichiers", env=env)
    snowflake_params = cfg.snowflake_params()  # base de l'env (BD_LEGACY_SDD_C3), schéma de la variable (ED_UPLOADS)
    with common_dag(
        dag_id=f"DAG_SNO_LEGACY_EDLM_DRC_CHARGEMENT_FICHIERS_BIE_quotidien_{env.lower()}",
        start_date=pendulum.datetime(2026, 12, 28, tz="Europe/Paris"),
        # schedule : clé "schedule" de var_dag_edlm_drc_chargement_fichiers (variables.json), lue par common_dag
        catchup=False,
        tags=["LEGACY", "SNO", "EDLM", "DRC", "ED_UPLOADS", "FICHIERS", env.upper()],
        max_active_runs=1,
        default_args=cfg.default_args(),
        trigger_upstream_evt=False,
        config=cfg,
        params={
            "fichiers": Param("", type=["null", "string"],
                              description="Noms de fichiers séparés par des virgules (relatifs à la racine du stage). "
                                          "Vide = détection automatique des nouveaux fichiers"),
            "simulation": Param(False, type="boolean",
                                description="TRUE : contrôles complets, aucune table écrite, aucun fichier déplacé"),
            "forcer": Param(False, type="boolean",
                            description="TRUE : le contrôle garde tous les fichiers présents, même déjà chargés ou en erreur"),
        },
    ) as dag:
        start = EmptyOperator(task_id="Start")

        @task.branch(task_id="Choix_mode")
        def choix_mode(**context):
            """Noms de fichiers donnés au lancement : pas de contrôle ; sinon contrôle des nouveaux fichiers."""
            demandes = (context["params"].get("fichiers") or "").strip()
            return "Lancement_direct" if demandes else "Detection_nouveaux_fichiers"

        Choix_mode = choix_mode()

        Detection_nouveaux_fichiers = ExecuteurProcedureSnowflake(
            task_id="Detection_nouveaux_fichiers",
            snowflake_procedure_name="SP_DETECTER_NOUVEAUX_FICHIERS",
            procedure_params=[
                cfg["stage"][env],                                      # P_STAGE (BD.SCHEMA.STAGE, sans @)
                "{{ 'true' if params.forcer else 'false' }}",           # P_FORCER
            ],
            **snowflake_params,
        )

        @task.short_circuit(task_id="Fichiers_a_traiter", ignore_downstream_trigger_rules=True)
        def fichiers_a_traiter(ti=None):
            """Rien à charger ni à archiver : Chargement_fichiers est sauté, le run est en succès."""
            detection = ti.xcom_pull(task_ids="Detection_nouveaux_fichiers")
            if isinstance(detection, str):
                detection = json.loads(detection)
            detection = detection or {}
            if detection.get("dry_run"):                                # dry run Airflow : on continue
                return True
            return bool(detection.get("nb_fichiers_a_charger") or detection.get("nb_fichiers_a_archiver"))

        Fichiers_a_traiter = fichiers_a_traiter()

        Lancement_direct = EmptyOperator(task_id="Lancement_direct")

        Chargement_fichiers = ExecuteurProcedureSnowflake(
            task_id="Chargement_fichiers",
            snowflake_procedure_name="SP_LANCER_CHARGEMENT",
            procedure_params=[
                cfg["stage"][env],                                      # P_STAGE
                FICHIERS_A_CHARGER,                                     # P_FICHIERS
                "{{ 'true' if params.simulation else 'false' }}",       # P_DRY_RUN
                True,                                                   # P_ERREUR_SI_KO : échec Airflow = alerte
                cfg["procedure_archivage"][env],                        # P_PROC_ARCHIVE : SP_ARCHIVE_LOT (nom complet)
            ],
            trigger_rule="none_failed_min_one_success",                 # après le contrôle ou le lancement direct
            **snowflake_params,
        )

        start >> Choix_mode >> [Detection_nouveaux_fichiers, Lancement_direct]
        Detection_nouveaux_fichiers >> Fichiers_a_traiter >> Chargement_fichiers
        Lancement_direct >> Chargement_fichiers
