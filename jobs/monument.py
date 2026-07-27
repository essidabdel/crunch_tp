"""
Job monument (section 4.3) : vues quotidiennes (desktop + mobile) d'un titre exact,
une ligne par jour, triees par date.
Usage : python run_job.py monument <mois> <Titre_Exact>

Le titre doit etre exact, underscores et accents compris (Sagrada_Família) :
aucune normalisation n'est appliquee, c'est voulu.
"""

import sys
import time

sys.path.insert(0, "/work/jobs")
import lib  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark import StorageLevel  # noqa: E402


def main(month: str, title: str, run_id: str):
    spark = lib.get_spark(f"crunch-monument-{month}-{title}")
    parallelism = spark.sparkContext.defaultParallelism
    t0 = time.time()

    raw = lib.read_pageviews(spark, month)
    # fr + fr.m (desktop + mobile), titre exact. Pas de filtre namespace ici :
    # la section 4.3 ne le demande pas, le titre est deja impose.
    df = raw.filter(F.col("project").isin(list(lib.PROJECTS_FR))).filter(
        F.col("title") == title
    )
    df.persist(StorageLevel.MEMORY_AND_DISK)

    rows_in = df.count()

    daily = (
        df.groupBy("date")
        .agg(F.sum("views").alias("total_views"))
        .orderBy(F.col("date"))
    )
    daily.persist(StorageLevel.MEMORY_AND_DISK)
    rows_out = daily.count()

    out_dir = lib.output_dir(run_id, parallelism)
    daily.coalesce(1).write.option("header", True).csv(f"{out_dir}/monument.csv")

    duration_s = time.time() - t0
    daily.unpersist()
    df.unpersist()

    lib.append_manifest(
        run_id, f"monument_{title}", month, parallelism, duration_s, rows_in, rows_out
    )
    print(f"[monument:{title}] termine en {duration_s:.1f}s -> {out_dir}")
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2], sys.argv[3])
