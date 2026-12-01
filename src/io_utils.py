"""
Sauvegarde des résultats (Spark uniquement).
"""
from pyspark.sql import DataFrame

import config


def sauvegarder_resultat(df: DataFrame, nom: str) -> None:
    """
    Sauvegarde un résultat agrégé (petit) en CSV et en Parquet :
      output/csv/<nom>/      (un seul fichier part-*.csv avec en-tête)
      output/parquet/<nom>/
    coalesce(1) est acceptable ici car les agrégats tiennent en quelques lignes ;
    il ne faut PAS l'utiliser sur le dataset complet (tout passerait par une seule tâche).
    """
    base = config.OUTPUT_DIR
    df1 = df.coalesce(1)
    df1.write.mode("overwrite").option("header", True).option("encoding", "UTF-8").csv(
        (base / "csv" / nom).as_uri()
    )
    df1.write.mode("overwrite").parquet((base / "parquet" / nom).as_uri())


def sauvegarder_dataset(df: DataFrame, chemin: str, nb_fichiers: int = 4) -> None:
    """Sauvegarde un jeu de données complet en Parquet (plusieurs fichiers, écriture parallèle)."""
    df.repartition(nb_fichiers).write.mode("overwrite").parquet(chemin)
