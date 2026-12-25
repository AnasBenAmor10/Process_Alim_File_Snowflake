"""ED_UPLOADS - Chargement des fichiers déposés sur le stage, toutes les 15 minutes (C3).

Une seule tâche : CALL ED_UPLOADS.SP_CHARGER_NOUVEAUX_FICHIERS(stage, simulation, TRUE, forcer).
Aucun SQL dans le DAG : la détection, le chargement et l'archivage sont dans Snowflake
(sql/08_procedure_sp_charger_nouveaux_fichiers.sql du dépôt Process_Alim_File_Snowflake) :
  - les fichiers arrivent à la racine du stage (clé "stage" de la variable) ;
  - chargé avec succès = déplacé dans archives/AAAAMMJJ/<id_execution>/ ;
  - en erreur = reste à la racine, repris au passage suivant ;
  - rien à charger = statut AUCUN_FICHIER, tâche en succès.
La tâche échoue (exception -20001) s'il reste un fichier en erreur, ou (-20004) si un fichier chargé n'a pas
pu être déplacé ; le détail est dans V_CHARGEMENT_EXECUTION, LOG_CHARGEMENT_FICHIER et LOG_CHARGEMENT_ERREUR.
Le JSON rendu par la procédure (bilan du passage) est poussé en XCom.

Planification : clé "schedule" de la variable (*/15 * * * *), heure de Paris, sans rattrapage.
max_active_runs=1 : deux passages ne traitent jamais les mêmes fichiers en même temps.
Attentes : aucune (ni entre DAGs, ni sur une source).
Asset de fin : aucun (trigger_upstream_evt=False), sinon un événement serait publié toutes les 15 minutes,
même sans fichier.

Lancement manuel (Trigger DAG w/ config) :
  - simulation=true : contrôles complets, aucune table écrite, aucun fichier déplacé ;
  - forcer=true : tous les fichiers présents qui ont une règle sont chargés, sans regarder les logs
    (un fichier déjà chargé est rechargé).
Un run planifié prend les valeurs par défaut (false, false).
"""
import pendulum

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Param

from edlm_utils.utils.common_dag import common_dag
from edlm_utils.utils.dag_config import DagConfig
from edlm_utils.utils.envs import ENVS
from edlm_utils.utils.operators import ExecuteurProcedureSnowflake

for env in ENVS:
    cfg = DagConfig("var_dag_edlm_ed_uploads_chargement_fichiers", env=env)
    with common_dag(
        dag_id=f"DAG_SNO_LEGACY_EDLM_ED_UPLOADS_CHARGEMENT_FICHIERS_BIE_15min_{env.lower()}",
        start_date=pendulum.datetime(2026, 12, 24, tz="Europe/Paris"),
        # schedule : clé "schedule" de var_dag_edlm_ed_uploads_chargement_fichiers (variables.json), lue par common_dag
        catchup=False,
        tags=["LEGACY", "SNO", "EDLM", "ED_UPLOADS", "FICHIERS", env.upper()],
        max_active_runs=1,
        default_args=cfg.default_args(),
        trigger_upstream_evt=False,
        config=cfg,
        params={
            "simulation": Param(False, type="boolean",
                                description="TRUE : contrôles complets, aucune table écrite, aucun fichier déplacé"),
            "forcer": Param(False, type="boolean",
                            description="TRUE : charge tous les fichiers présents, même déjà chargés"),
        },
    ) as dag:
        start = EmptyOperator(task_id="Start")

        Chargement_nouveaux_fichiers = ExecuteurProcedureSnowflake(
            task_id="Chargement_nouveaux_fichiers",
            snowflake_procedure_name="SP_CHARGER_NOUVEAUX_FICHIERS",
            procedure_params=[
                cfg["stage"][env],                                      # P_STAGE (BD.SCHEMA.STAGE, sans @)
                "{{ 'true' if params.simulation else 'false' }}",       # P_DRY_RUN
                True,                                                   # P_ERREUR_SI_KO : échec Airflow si fichier en erreur
                "{{ 'true' if params.forcer else 'false' }}",           # P_FORCER
            ],
            **cfg.snowflake_params(),  # base de l'env (BD_LEGACY_SDD_C3), schéma de la variable (ED_UPLOADS)
        )

        start >> Chargement_nouveaux_fichiers
