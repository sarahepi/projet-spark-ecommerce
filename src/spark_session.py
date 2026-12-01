"""
Création de la SparkSession partagée par les scripts et le notebook.
"""
import os
import sys

from pyspark.sql import SparkSession

import config


def _configurer_hadoop_windows() -> None:
    """
    Sous Windows, Spark (via Hadoop) a besoin de winutils.exe et hadoop.dll pour
    ÉCRIRE des fichiers. On les fournit dans tools/hadoop/bin et on positionne
    HADOOP_HOME pour ce processus uniquement (rien n'est installé sur le système).
    """
    if os.name != "nt" or os.getenv("HADOOP_HOME"):
        return
    hadoop_home = config.PROJECT_ROOT / "tools" / "hadoop"
    if (hadoop_home / "bin" / "winutils.exe").exists():
        os.environ["HADOOP_HOME"] = str(hadoop_home)
        os.environ["PATH"] = str(hadoop_home / "bin") + os.pathsep + os.environ["PATH"]


def get_spark(app_name: str = config.SPARK_APP_NAME) -> SparkSession:
    """Retourne une SparkSession configurée selon config.py (local[*] ou cluster)."""
    _configurer_hadoop_windows()
    # Le driver et les workers doivent utiliser le même interpréteur Python
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master(config.SPARK_MASTER)
        .config("spark.driver.memory", config.SPARK_DRIVER_MEMORY)
        .config("spark.sql.shuffle.partitions", config.SPARK_SHUFFLE_PARTITIONS)
        # Fuseau fixe : les dates de facture sont des heures locales UK sans fuseau
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
