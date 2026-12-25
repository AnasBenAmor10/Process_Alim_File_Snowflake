"""ED_UPLOADS - Chargement des fichiers déposés sur le stage, toutes les 2 heures (C3).

Le contrôle et le lancement sont deux procédures Snowflake séparées (airflow/sql/ED_UPLOADS_AIRFLOW.sql du dépôt
Process_Alim_File_Snowflake). Aucun SQL dans le DAG : chaque tâche Snowflake est un CALL de procédure.

    Start >> Choix_mode >> Detection_nouveaux_fichiers >> Chargement_fichiers
                        >> Lancement_direct ------------>

  - Champ "fichiers" vide (run planifié, ou manuel sans nom) :
      Detection_nouveaux_fichiers : CALL SP_DETECTER_NOUVEAUX_FICHIERS(stage, forcer) -> liste en JSON (XCom) ;
      Chargement_fichiers         : CALL SP_LANCER_CHARGEMENT(stage, <JSON de la détection>, simulation, TRUE).
  - Champ "fichiers" rempli (lancement manuel) : pas de détection.
      Chargement_fichiers         : CALL SP_LANCER_CHARGEMENT(stage, '<noms donnés>', simulation, TRUE) ;
      les fichiers sont chargés même s'ils l'ont déjà été.

SP_LANCER_CHARGEMENT appelle SP_CHARGER_FICHIERS (inchangée), puis déplace les fichiers chargés dans
archives/AAAAMMJJ/<id_execution>/. Un fichier en erreur reste à la racine du stage, il est repris au passage suivant.
Chargement_fichiers échoue (exception -20001) s'il reste un fichier en erreur, ou (-20004) si un fichier chargé n'a pas
pu être déplacé ; le détail est dans V_CHARGEMENT_EXECUTION, LOG_CHARGEMENT_FICHIER et LOG_CHARGEMENT_ERREUR.
Le bilan (JSON) de chaque procédure est dans le XCom return_value de sa tâche.

Lancement manuel (Trigger DAG w/ config) :
  - fichiers   : noms séparés par des virgules, relatifs à la racine du stage (ex. "clients_20261225.csv, budget.xlsx") ;
                 vide = détection automatique ;
  - simulation : true = contrôles complets, aucune table écrite, aucun fichier déplacé ;
  - forcer     : true = la détection garde tous les fichiers présents qui ont une règle, même déjà chargés.
Un run planifié prend les valeurs par défaut (vide, false, false).

Planification : clé "schedule" de la variable (0 */2 * * *, à chaque heure paire), heure de Paris, sans rattrapage.
max_active_runs=1 : deux passages ne traitent jamais les mêmes fichiers en même temps.
Attentes : aucune (ni entre DAGs, ni sur une source). Asset de fin : aucun (trigger_upstream_evt=False).
"""
import pendulum

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Param, task

from edlm_utils.utils.common_dag import common_dag
from edlm_utils.utils.dag_config import DagConfig
from edlm_utils.utils.envs import ENVS
from edlm_utils.utils.operators import ExecuteurProcedureSnowflake

# Liste à charger : noms donnés au lancement, sinon JSON rendu par la détection (texte tel quel ; en dry run Airflow,
# la tâche de détection rend un dict, converti en JSON sans liste de fichiers : rien n'est chargé)
FICHIERS_A_CHARGER = (
    "{% set demandes = (params.fichiers or '') | trim %}"
    "{% if demandes %}{{ demandes }}"
    "{% else %}{% set detection = ti.xcom_pull(task_ids='Detection_nouveaux_fichiers') %}"
    "{{ detection if detection is string else (detection | tojson) }}{% endif %}"
)

for env in ENVS:
    cfg = DagConfig("var_dag_edlm_ed_uploads_chargement_fichiers", env=env)
    snowflake_params = cfg.snowflake_params()  # base de l'env (BD_LEGACY_SDD_C3), schéma de la variable (ED_UPLOADS)
    with common_dag(
        dag_id=f"DAG_SNO_LEGACY_EDLM_ED_UPLOADS_CHARGEMENT_FICHIERS_BIE_2h_{env.lower()}",
        start_date=pendulum.datetime(2026, 12, 24, tz="Europe/Paris"),
        # schedule : clé "schedule" de var_dag_edlm_ed_uploads_chargement_fichiers (variables.json), lue par common_dag
        catchup=False,
        tags=["LEGACY", "SNO", "EDLM", "ED_UPLOADS", "FICHIERS", env.upper()],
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
                            description="TRUE : la détection garde tous les fichiers présents, même déjà chargés"),
        },
    ) as dag:
        start = EmptyOperator(task_id="Start")

        @task.branch(task_id="Choix_mode")
        def choix_mode(**context):
            """Noms de fichiers donnés au lancement : pas de détection ; sinon détection des nouveaux fichiers."""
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

        Lancement_direct = EmptyOperator(task_id="Lancement_direct")

        Chargement_fichiers = ExecuteurProcedureSnowflake(
            task_id="Chargement_fichiers",
            snowflake_procedure_name="SP_LANCER_CHARGEMENT",
            procedure_params=[
                cfg["stage"][env],                                      # P_STAGE
                FICHIERS_A_CHARGER,                                     # P_FICHIERS
                "{{ 'true' if params.simulation else 'false' }}",       # P_DRY_RUN
                True,                                                   # P_ERREUR_SI_KO : échec Airflow si fichier en erreur
            ],
            trigger_rule="none_failed_min_one_success",                 # après la détection ou le lancement direct
            **snowflake_params,
        )

        start >> Choix_mode >> [Detection_nouveaux_fichiers, Lancement_direct]
        Detection_nouveaux_fichiers >> Chargement_fichiers
        Lancement_direct >> Chargement_fichiers
