"""
01_verif_lecture.py : vérifie que Spark lit correctement le Parquet
(depuis le disque local OU depuis HDFS, selon config.DATA_PATH).

Usage :
  python src/01_verif_lecture.py                       # local
  USE_HDFS=1 python src/01_verif_lecture.py            # HDFS (dans le conteneur jupyter)
"""
import time

from pyspark.sql import functions as F

import config
from spark_session import get_spark


def main() -> None:
    spark = get_spark("Verification-lecture")
    print(f"Spark {spark.version} | master = {spark.sparkContext.master}")
    print(f"Lecture de : {config.DATA_PATH}")

    t0 = time.time()
    df = spark.read.parquet(config.DATA_PATH)
    df.printSchema()

    n = df.count()
    print(f"Nombre de lignes lues par Spark : {n:,} (lu en {time.time() - t0:.1f} s)")
    print(f"Nombre de partitions : {df.rdd.getNumPartitions()}")

    # Bornes temporelles et quelques comptages bruts (aucun nettoyage ici)
    df.agg(
        F.min("InvoiceDate").alias("date_min"),
        F.max("InvoiceDate").alias("date_max"),
        F.countDistinct("Invoice").alias("nb_factures"),
        F.countDistinct("Customer ID").alias("nb_clients"),
        F.countDistinct("Country").alias("nb_pays"),
    ).show(truncate=False)

    df.show(5, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
