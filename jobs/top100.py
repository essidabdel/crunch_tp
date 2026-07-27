"""
Job top100 (section 4.2) : les 100 pages fr/fr.m les plus vues sur les 7 jours du mois.
Usage : python run_job.py top100 <mois>
"""

import sys
import time

sys.path.insert(0, "/work/jobs")  # cf. montage ./jobs:/work/jobs
import lib  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark import StorageLevel  # noqa: E402


def main(month: str, run_id: str):
    spark = lib.get_spark(f"crunch-top100-{month}")
    parallelism = spark.sparkContext.defaultParallelism
    t0 = time.time()

    clean = lib.clean_fr_pages(lib.read_pageviews(spark, month))
    # Sans cache, les .gz seraient relus a chaque action (count, puis write) :
    # ca fausserait la mesure de duration_s comparee entre 1w / 2w / 4w.
    clean.persist(StorageLevel.MEMORY_AND_DISK)

    rows_in = clean.count()

    top100 = (
        clean.groupBy("title")
        .agg(F.sum("views").alias("total_views"))
        .orderBy(F.col("total_views").desc())
        .limit(100)
    )

    top100.persist(StorageLevel.MEMORY_AND_DISK)
    rows_out = top100.count()  # <= 100 (peut etre moins sur un petit echantillon)

    out_dir = lib.output_dir(run_id, parallelism)
    top100.coalesce(1).write.option("header", True).csv(f"{out_dir}/top100.csv")

    duration_s = time.time() - t0
    top100.unpersist()
    clean.unpersist()

    lib.append_manifest(run_id, "top100", month, parallelism, duration_s, rows_in, rows_out)
    print(f"[top100] termine en {duration_s:.1f}s -> {out_dir}")
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
