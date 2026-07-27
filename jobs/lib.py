"""
Bibliotheque commune aux jobs du pipeline crunch (section 4.1 du sujet).
Lecture des pageviews Wikimedia, nettoyage, ecriture du manifeste runs.csv.

Chemins ABSOLUS : les conteneurs montent ./data sur /work/data et ./jobs sur
/work/jobs (cf. docker-compose.*.yml). L'image apache/spark:3.5.1 a pour
working_dir /opt/spark/work-dir, donc un chemin relatif ne resoudrait PAS
vers le projet.
"""

import csv
import os
import re
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

DATA_ROOT = "/work/data"
RAW_ROOT = f"{DATA_ROOT}/raw"
OUT_ROOT = f"{DATA_ROOT}/out"
MANIFEST = f"{OUT_ROOT}/runs.csv"

# Prefixes de namespaces a exclure (pages speciales / hors article), cf. section 4.2
NAMESPACE_PREFIXES = (
    "Spécial:",
    "Special:",
    "Wikipédia:",
    "Wikipedia:",
    "Catégorie:",
    "Category:",
    "Discussion:",
    "Discussion_",
    "Utilisateur:",
    "Utilisatrice:",
    "User:",
    "Fichier:",
    "File:",
    "Modèle:",
    "Template:",
    "Aide:",
    "Help:",
    "Portail:",
    "Portal:",
    "Projet:",
    "Référence:",
    "MediaWiki:",
)

# Section 2 : fr = desktop, fr.m = mobile. Les suffixes .b/.d/... sont exclus.
PROJECTS_FR = ("fr", "fr.m")

# nom_de_fichier -> (date, heure), ex: pageviews-20260601-140000.gz
FILENAME_RE = re.compile(r"pageviews-(\d{8})-(\d{2})0000")


def get_spark(app_name: str) -> SparkSession:
    """Session Spark connectee au cluster (le master vient de spark-submit, jamais local[*])."""
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def read_pageviews(spark: SparkSession, month: str, raw_root: str = RAW_ROOT) -> DataFrame:
    """
    Lit tous les .gz d'un mois (/work/data/raw/<mois>/*.gz), decoupe les 4 champs,
    et ajoute date/heure extraites du NOM DE FICHIER (input_file_name + regex).
    """
    path = f"{raw_root}/{month}/*.gz"

    raw = spark.read.text(path).withColumn("src_file", F.input_file_name())
    parsed = raw.withColumn("parts", F.split(F.col("value"), " "))

    df = parsed.select(
        F.col("parts").getItem(0).alias("project"),
        F.col("parts").getItem(1).alias("title"),
        F.col("parts").getItem(2).cast(IntegerType()).alias("views"),
        F.col("src_file"),
    )

    df = df.withColumn(
        "date_str", F.regexp_extract(F.col("src_file"), r"pageviews-(\d{8})-\d{6}", 1)
    ).withColumn(
        "hour", F.regexp_extract(F.col("src_file"), r"pageviews-\d{8}-(\d{2})0000", 1)
    )

    df = df.withColumn("date", F.to_date(F.col("date_str"), "yyyyMMdd"))

    return df.select("project", "title", "views", "date", "hour")


def clean_fr_pages(df: DataFrame) -> DataFrame:
    """Filtre projets fr/fr.m, exclut titre '-', page d'accueil et namespaces (section 4.2)."""
    df = df.filter(F.col("project").isin(list(PROJECTS_FR)))
    df = df.filter(F.col("title") != "-")
    df = df.filter(F.col("views").isNotNull())

    exclude_cond = F.lit(False)
    for prefix in NAMESPACE_PREFIXES:
        exclude_cond = exclude_cond | F.col("title").startswith(prefix)
    df = df.filter(~exclude_cond)

    # Pages d'accueil
    df = df.filter(
        ~F.col("title").isin(
            "Wikipédia:Accueil_principal",
            "Accueil",
            "Main_Page",
            "Special:Search",
            "Spécial:Recherche",
        )
    )
    return df


def new_run_id(job: str) -> str:
    """run_id = job + timestamp UTC (section 6)."""
    return f"{job}_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}"


def output_dir(run_id: str, parallelism: int, base: str = OUT_ROOT) -> str:
    """
    Dossier horodate impose par la section 6 : <job>_<timestampUTC>_p<parallelisme>/
    run_id contient deja <job>_<timestampUTC>. Ecraser une sortie precedente est
    interdit : on leve une erreur si le dossier existe.
    """
    d = f"{base}/{run_id}_p{parallelism}"
    if os.path.exists(d):
        raise FileExistsError(f"Sortie deja existante, ecrasement interdit : {d}")
    Path(d).mkdir(parents=True, exist_ok=False)
    return d


def append_manifest(
    run_id: str,
    job: str,
    month: str,
    parallelism: int,
    duration_s: float,
    rows_in: int,
    rows_out: int,
    manifest_path: str = MANIFEST,
) -> None:
    """Ajoute une ligne au manifeste runs.csv (cree avec en-tete s'il n'existe pas)."""
    Path(os.path.dirname(manifest_path)).mkdir(parents=True, exist_ok=True)
    file_exists = os.path.exists(manifest_path)

    with open(manifest_path, "a", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        if not file_exists:
            writer.writerow(
                [
                    "run_id",
                    "ts_utc",
                    "job",
                    "month",
                    "parallelism",
                    "duration_s",
                    "rows_in",
                    "rows_out",
                ]
            )
        writer.writerow(
            [
                run_id,
                time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                job,
                month,
                parallelism,
                round(duration_s, 3),
                rows_in,
                rows_out,
            ]
        )
