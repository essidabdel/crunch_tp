"""
Job circadian — SPEC ABSENTE DU SUJET, interpretation a faire valider.

Le PDF passe de "4.3 Job monument" a "4.5 script run_job.py" : la section 4.4 qui
definirait ce job n'existe pas. Or la section 4 annonce "trois jobs PySpark" et la
section 6 liste `circadian` parmi les valeurs possibles de la colonne `job`.
=> Le job est bien attendu, mais sa definition manque. A confirmer avec l'enseignant.

Hypothese retenue ici : somme des vues fr/fr.m (memes filtres de nettoyage que
top100) par heure de la journee (0-23), cumulee sur les 7 jours, pour faire
apparaitre le rythme circadien de consultation.
Colonnes de sortie : hour, total_views.

Usage : python run_job.py circadian <mois>
"""

import sys
import time

sys.path.insert(0, "/work/jobs")
import lib  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark import StorageLevel  # noqa: E402


def main(month: str, run_id: str):
    spark = lib.get_spark(f"crunch-circadian-{month}")
    parallelism = spark.sparkContext.defaultParallelism
    t0 = time.time()

    clean = lib.clean_fr_pages(lib.read_pageviews(spark, month))
    clean.persist(StorageLevel.MEMORY_AND_DISK)
    rows_in = clean.count()

    circadian = (
        clean.groupBy("hour")
        .agg(F.sum("views").alias("total_views"))
        .orderBy(F.col("hour"))
    )
    circadian.persist(StorageLevel.MEMORY_AND_DISK)
    rows_out = circadian.count()

    out_dir = lib.output_dir(run_id, parallelism)
    circadian.coalesce(1).write.option("header", True).csv(f"{out_dir}/circadian.csv")

    duration_s = time.time() - t0
    circadian.unpersist()
    clean.unpersist()

    lib.append_manifest(run_id, "circadian", month, parallelism, duration_s, rows_in, rows_out)
    print(f"[circadian] termine en {duration_s:.1f}s -> {out_dir}")
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
