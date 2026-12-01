"""
Configuration centrale du projet « Analyse des ventes e-commerce » (Online Retail II).

Tous les chemins et paramètres Spark sont surchargeables par variables d'environnement,
ce qui permet d'exécuter le même code :
  - en mode LOCAL (sans Docker)     : lecture depuis data/processed/ sur le disque ;
  - en mode CLUSTER (docker-compose) : lecture depuis HDFS (hdfs://namenode:9000/...).

Exemples :
  # Mode local (par défaut)
  python src/01_verif_lecture.py

  # Lecture depuis HDFS
  DATA_PATH=hdfs://namenode:9000/data/online_retail/online_retail_II.parquet \
  SPARK_MASTER=spark://spark-master:7077 python src/01_verif_lecture.py
"""
import os
from pathlib import Path

# --------------------------------------------------------------------------
# Racine du projet (dossier parent de src/)
# --------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parent.parent

# --------------------------------------------------------------------------
# Données brutes (Excel) et données converties (Parquet)
# --------------------------------------------------------------------------
RAW_DIR = PROJECT_ROOT / "data" / "raw"
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"

RAW_ZIP = RAW_DIR / "online+retail+ii.zip"          # archive téléchargée depuis l'UCI
RAW_XLSX = RAW_DIR / "online_retail_II.xlsx"         # classeur Excel (2 feuilles)
EXCEL_SHEETS = ["Year 2009-2010", "Year 2010-2011"]  # noms exacts des feuilles

# Fichier Parquet produit par 00_convert.py (une seule conversion avec Pandas)
PARQUET_LOCAL = PROCESSED_DIR / "online_retail_II.parquet"

# --------------------------------------------------------------------------
# Chemin de LECTURE utilisé par Spark : configurable (local ou hdfs://)
# --------------------------------------------------------------------------
HDFS_URL = os.getenv("HDFS_URL", "hdfs://namenode:9000")
HDFS_DATA_DIR = "/data/online_retail"
PARQUET_HDFS = f"{HDFS_URL}{HDFS_DATA_DIR}/online_retail_II.parquet"

# DATA_PATH prime sur tout ; sinon USE_HDFS=1 bascule sur HDFS ; sinon fichier local.
if os.getenv("DATA_PATH"):
    DATA_PATH = os.getenv("DATA_PATH")
elif os.getenv("USE_HDFS", "0") == "1":
    DATA_PATH = PARQUET_HDFS
else:
    DATA_PATH = PARQUET_LOCAL.as_uri()  # file:///C:/... (évite toute ambiguïté avec HDFS)

# --------------------------------------------------------------------------
# Jeux de données nettoyés (produits par le notebook, section Nettoyage).
# Même logique que DATA_PATH : local par défaut, HDFS si USE_HDFS=1.
# --------------------------------------------------------------------------
def _chemin_dataset(nom: str) -> str:
    if os.getenv("USE_HDFS", "0") == "1":
        return f"{HDFS_URL}{HDFS_DATA_DIR}/{nom}.parquet"
    return (PROCESSED_DIR / f"{nom}.parquet").as_uri()


VENTES_PROPRES_PATH = _chemin_dataset("ventes_propres")    # ventes nettoyées (avec et sans client)
ANNULATIONS_PATH = _chemin_dataset("annulations")          # factures « C » isolées

# --------------------------------------------------------------------------
# Sorties
# --------------------------------------------------------------------------
OUTPUT_DIR = Path(os.getenv("OUTPUT_DIR", PROJECT_ROOT / "output"))
FIGURES_DIR = Path(os.getenv("FIGURES_DIR", PROJECT_ROOT / "figures"))

# --------------------------------------------------------------------------
# Paramètres Spark
# --------------------------------------------------------------------------
SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")
SPARK_APP_NAME = os.getenv("SPARK_APP_NAME", "OnlineRetailII-Analyse")
SPARK_DRIVER_MEMORY = os.getenv("SPARK_DRIVER_MEMORY", "4g")
# ~1 M de lignes : 200 partitions de shuffle (valeur par défaut) serait excessif.
SPARK_SHUFFLE_PARTITIONS = int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "16"))
