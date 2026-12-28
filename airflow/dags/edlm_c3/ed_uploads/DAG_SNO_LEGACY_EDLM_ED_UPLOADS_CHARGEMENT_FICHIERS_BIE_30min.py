"""ED_UPLOADS - Chargement des fichiers déposés sur le stage, toutes les 30 minutes de 7h15 à 19h45 (C3).

Le contrôle, le chargement et le bilan sont des procédures Snowflake (airflow/sql/ED_UPLOADS_AIRFLOW.sql du dépôt
Process_Alim_File_Snowflake) ; l'archivage utilise la procédure existante SP_ARCHIVE_LOT, non modifiée.
Aucun SQL dans le DAG : chaque tâche Snowflake est un CALL de procédure ; les tâches Python ne font que choisir le
chemin et passer les résultats d'une procédure à l'autre.

    Start >> Choix_mode >> Detection_nouveaux_fichiers >> Fichiers_a_traiter >> Chargement_fichiers
                        >> Lancement_direct ----------------------------------->
    Chargement_fichiers >> Liste_archivage >> Archivage_fichier (un par fichier) >> Resultats_archivage >> Bilan_traitement

  - Champ "fichiers" vide (run planifié, ou manuel sans nom) :
      Detection_nouveaux_fichiers : CALL SP_DETECTER_NOUVEAUX_FICHIERS(stage, forcer) -> liste en JSON (XCom) ;
                                    ignore les fichiers en erreur qui n'ont pas été redéposés (même nom, même taille,
                                    même date de dépôt que lors du dernier essai) ;
      Fichiers_a_traiter          : rien à charger ni à archiver -> le run s'arrête là, sans échec (tâches suivantes
                                    sautées) ;
      Chargement_fichiers         : CALL SP_LANCER_CHARGEMENT(stage, <JSON de la détection>, simulation, FALSE).
  - Champ "fichiers" rempli (lancement manuel) : pas de détection.
      Chargement_fichiers         : CALL SP_LANCER_CHARGEMENT(stage, '<noms donnés>', simulation, FALSE) ;
                                    les fichiers sont chargés même s'ils l'ont déjà été.
  - Ensuite, dans les deux cas :
      Liste_archivage    : plan d'archivage rendu par SP_LANCER_CHARGEMENT (fichiers chargés avec succès) ;
      Archivage_fichier  : CALL SP_ARCHIVE_LOT(source, motif du nom exact, NULL, archives/AAAAMMJJ/<id_execution>/,
                           'DEPLACE'), une tâche par fichier : copie, vérification (présence + taille), puis suppression
                           de la source ; un fichier en erreur n'est jamais déplacé ;
      Resultats_archivage: rassemble le retour de chaque appel ;
      Bilan_traitement   : CALL SP_BILAN_TRAITEMENT(stage, <chargement>, <résultats>, TRUE) : note le chemin d'archive
                           (ou l'échec) dans LOG_CHARGEMENT_FICHIER.CHEMIN_RANGEMENT, puis échoue (-20001) s'il reste un
                           fichier en erreur, ou (-20004) si un archivage n'est pas SUCCESS. C'est cette tâche qui alerte.

Lancement manuel (Trigger DAG w/ config) :
  - fichiers   : noms séparés par des virgules, relatifs à la racine du stage (ex. "clients_20261225.csv, budget.xlsx") ;
                 vide = détection automatique ;
  - simulation : true = contrôles complets, aucune table écrite, aucun fichier déplacé ;
  - forcer     : true = la détection garde tous les fichiers présents qui ont une règle, même déjà chargés ou en erreur.
Un run planifié prend les valeurs par défaut (vide, false, false).

Planification : clé "schedule" de la variable ("15,45 7-19 * * *" : 7h15, 7h45, ..., 19h45, heure de Paris), sans
rattrapage. max_active_runs=1 : deux passages ne traitent jamais les mêmes fichiers en même temps.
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

# Liste à charger : noms donnés au lancement, sinon JSON rendu par la détection (texte tel quel ; en dry run Airflow,
# la tâche de détection rend un dict, converti en JSON sans liste de fichiers : rien n'est chargé)
FICHIERS_A_CHARGER = (
    "{% set demandes = (params.fichiers or '') | trim %}"
    "{% if demandes %}{{ demandes }}"
    "{% else %}{% set detection = ti.xcom_pull(task_ids='Detection_nouveaux_fichiers') %}"
    "{{ detection if detection is string else (detection | tojson) }}{% endif %}"
)

# Retour de SP_LANCER_CHARGEMENT pour le bilan (vide si la tâche de chargement a échoué)
RESULTAT_CHARGEMENT = (
    "{% set chargement = ti.xcom_pull(task_ids='Chargement_fichiers') %}"
    "{% if chargement is none %}{% elif chargement is string %}{{ chargement }}{% else %}{{ chargement | tojson }}{% endif %}"
)
RESULTATS_ARCHIVAGE = "{{ ti.xcom_pull(task_ids='Resultats_archivage') or '[]' }}"


def _json(valeur):
    """XCom d'une procédure -> dict (VARIANT ou VARCHAR JSON : texte ; dry run Airflow : dict ; absent : None)."""
    if valeur is None or isinstance(valeur, (dict, list)):
        return valeur
    try:
        return json.loads(valeur)
    except (TypeError, ValueError):
        return None


def _entrees_archivables(chargement):
    """Fichiers du plan d'archivage que SP_ARCHIVE_LOT accepte, dans l'ordre du plan (= ordre des tâches mappées)."""
    resultat = _json(chargement) or {}
    return [e for e in (resultat.get("archivage") or []) if e.get("archivable")]


for env in ENVS:
    cfg = DagConfig("var_dag_edlm_ed_uploads_chargement_fichiers", env=env)
    snowflake_params = cfg.snowflake_params()          # base de l'env (BD_LEGACY_SDD_C3), schéma de la variable (ED_UPLOADS)
    archive_params = cfg.archive_snowflake_params()    # base et schéma de SP_ARCHIVE_LOT (variable archive_config)
    with common_dag(
        dag_id=f"DAG_SNO_LEGACY_EDLM_ED_UPLOADS_CHARGEMENT_FICHIERS_BIE_30min_{env.lower()}",
        start_date=pendulum.datetime(2026, 12, 28, tz="Europe/Paris"),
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
                            description="TRUE : la détection garde tous les fichiers présents, même déjà chargés ou en erreur"),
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

        # Rien à charger ni à archiver : toutes les tâches suivantes sont sautées, le run est en succès
        @task.short_circuit(task_id="Fichiers_a_traiter", ignore_downstream_trigger_rules=True)
        def fichiers_a_traiter(ti=None):
            detection = _json(ti.xcom_pull(task_ids="Detection_nouveaux_fichiers")) or {}
            if detection.get("dry_run"):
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
                False,                                                  # P_ERREUR_SI_KO : l'échec est levé par le bilan,
            ],                                                          # après l'archivage des fichiers chargés
            trigger_rule="none_failed_min_one_success",                 # après la détection ou le lancement direct
            **snowflake_params,
        )

        @task(task_id="Liste_archivage")
        def liste_archivage(ti=None):
            """Paramètres de SP_ARCHIVE_LOT pour chaque fichier chargé avec succès (aucun : pas de tâche d'archivage)."""
            return [
                [e["source"], e["motif"], None, e["cible"], "DEPLACE"]   # P_STAGE_SRC, P_PATTERN, P_DATE, P_TARGET, P_MODE
                for e in _entrees_archivables(ti.xcom_pull(task_ids="Chargement_fichiers"))
            ]

        Liste_archivage = liste_archivage()

        # Un appel par fichier ; SP_ARCHIVE_LOT ne lève pas d'erreur, son statut est lu par le bilan
        Archivage_fichier = ExecuteurProcedureSnowflake.partial(
            task_id="Archivage_fichier",
            snowflake_procedure_name="SP_ARCHIVE_LOT",                  # qualifiée avec la base et le schéma d'archive_config
            **archive_params,
        ).expand(procedure_params=Liste_archivage)

        @task(task_id="Resultats_archivage", trigger_rule="all_done")
        def resultats_archivage(ti=None):
            """Retour de SP_ARCHIVE_LOT par fichier (null si l'appel a échoué), pour SP_BILAN_TRAITEMENT."""
            entrees = _entrees_archivables(ti.xcom_pull(task_ids="Chargement_fichiers"))
            resultats = []
            for index, entree in enumerate(entrees):
                retour = ti.xcom_pull(task_ids="Archivage_fichier", map_indexes=index, default=None)
                resultats.append({
                    "fichier": entree["fichier"],
                    "id_execution": entree["id_execution"],
                    "cible": entree["cible"],
                    "resultat": _json(retour),
                })
            return json.dumps(resultats)

        Resultats_archivage = resultats_archivage()

        Bilan_traitement = ExecuteurProcedureSnowflake(
            task_id="Bilan_traitement",
            snowflake_procedure_name="SP_BILAN_TRAITEMENT",
            procedure_params=[
                cfg["stage"][env],                                      # P_STAGE
                RESULTAT_CHARGEMENT,                                    # P_CHARGEMENT
                RESULTATS_ARCHIVAGE,                                    # P_ARCHIVAGES
                True,                                                   # P_ERREUR_SI_KO : échec Airflow (alerte)
            ],
            trigger_rule="all_done",                                    # même si un archivage ou le chargement a échoué
            **snowflake_params,
        )

        start >> Choix_mode >> [Detection_nouveaux_fichiers, Lancement_direct]
        Detection_nouveaux_fichiers >> Fichiers_a_traiter >> Chargement_fichiers
        Lancement_direct >> Chargement_fichiers
        Chargement_fichiers >> Liste_archivage >> Archivage_fichier >> Resultats_archivage >> Bilan_traitement
