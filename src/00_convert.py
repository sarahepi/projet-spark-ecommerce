"""
00_convert.py : conversion UNIQUE du classeur Excel Online Retail II vers Parquet.

C'est la seule étape où Pandas manipule le dataset complet (Spark ne lit pas
nativement le .xlsx). Ensuite, tout le traitement se fait avec PySpark.

Étapes :
  1. extraire le .xlsx de l'archive .zip si nécessaire ;
  2. lire les DEUX feuilles ("Year 2009-2010" et "Year 2010-2011") ;
  3. concaténer les feuilles SANS nettoyage (le nettoyage est fait en Spark) ;
  4. fixer des types stables pour Parquet/Spark ;
  5. écrire data/processed/online_retail_II.parquet.

Usage : python src/00_convert.py
"""
import time
import zipfile

import pandas as pd

import config


def extraire_xlsx_si_absent() -> None:
    """Extrait online_retail_II.xlsx de l'archive UCI s'il n'est pas déjà présent."""
    if config.RAW_XLSX.exists():
        print(f"[OK] Excel déjà présent : {config.RAW_XLSX}")
        return
    if not config.RAW_ZIP.exists():
        raise FileNotFoundError(
            f"Ni {config.RAW_XLSX} ni {config.RAW_ZIP} n'existent : "
            "télécharger le dataset depuis https://archive.ics.uci.edu/dataset/502/online+retail+ii"
        )
    print(f"[..] Extraction de {config.RAW_ZIP.name}")
    with zipfile.ZipFile(config.RAW_ZIP) as z:
        z.extract(config.RAW_XLSX.name, config.RAW_DIR)
    print(f"[OK] Extrait : {config.RAW_XLSX}")


def lire_feuilles() -> pd.DataFrame:
    """Lit les 2 feuilles du classeur et les concatène telles quelles."""
    t0 = time.time()
    # sheet_name=liste -> dict {nom_feuille: DataFrame}.
    # Invoice et StockCode mélangent nombres et texte (ex. "C489449", "85123A") :
    # on les force en texte dès la lecture pour ne rien perdre.
    feuilles = pd.read_excel(
        config.RAW_XLSX,
        sheet_name=config.EXCEL_SHEETS,
        dtype={"Invoice": str, "StockCode": str, "Description": str, "Country": str},
        engine="openpyxl",
    )
    print(f"[OK] Lecture Excel en {time.time() - t0:.1f} s")

    for nom, df in feuilles.items():
        print(
            f"     - {nom:<15} : {len(df):>9,} lignes | "
            f"{df['InvoiceDate'].min()} -> {df['InvoiceDate'].max()}"
        )
    return pd.concat(feuilles.values(), ignore_index=True)


def typer_colonnes(df: pd.DataFrame) -> pd.DataFrame:
    """Fixe des types compatibles Parquet/Spark, sans supprimer aucune ligne."""
    # Customer ID est lu en float (à cause des valeurs manquantes) :
    # entier nullable -> bigint côté Spark, les NaN deviennent des null.
    df["Customer ID"] = df["Customer ID"].astype("Int64")
    df["Quantity"] = df["Quantity"].astype("int64")
    df["Price"] = df["Price"].astype("float64")
    # Spark ne lit pas les timestamps Parquet en nanosecondes : on passe en microsecondes.
    df["InvoiceDate"] = pd.to_datetime(df["InvoiceDate"]).astype("datetime64[us]")
    return df


def main() -> None:
    debut = time.time()
    extraire_xlsx_si_absent()
    df = lire_feuilles()
    df = typer_colonnes(df)

    print(f"[OK] Total après concaténation : {len(df):,} lignes, {df.shape[1]} colonnes")
    print("     Types :")
    for col, typ in df.dtypes.items():
        print(f"       {col:<12} {typ}")

    config.PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
    df.to_parquet(config.PARQUET_LOCAL, engine="pyarrow", index=False, compression="snappy")
    taille_mo = config.PARQUET_LOCAL.stat().st_size / 1e6
    print(f"[OK] Parquet écrit : {config.PARQUET_LOCAL} ({taille_mo:.1f} Mo)")
    print(f"[OK] Conversion terminée en {time.time() - debut:.1f} s")


if __name__ == "__main__":
    main()
