"""
Fonctions réutilisables de nettoyage (PySpark uniquement).

Le déroulé du nettoyage (ordre des étapes, justification, comptages) est présenté
dans le notebook ; ce module fournit les briques :
  - SuiviNettoyage      : enregistre le nombre de lignes avant/après chaque étape ;
  - normaliser          : nettoyage des chaînes (espaces, casse) sans perte de lignes ;
  - est_annulation      : facture d'annulation (Invoice commençant par « C ») ;
  - est_non_commercial  : codes produits qui ne sont pas des marchandises ;
  - ventes_annulees_a_l_identique : lignes de vente compensées par une annulation exacte ;
  - ventes_annulees_manuellement  : lignes de vente annulées par une saisie manuelle « M » du même montant.
"""
from typing import List

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

# --------------------------------------------------------------------------
# Codes produits non commerciaux (identifiés en listant les StockCode qui ne
# suivent pas le format « 5 chiffres [+ lettre(s)] » des articles du catalogue)
# --------------------------------------------------------------------------
CODES_NON_COMMERCIAUX = {
    "POST": "frais de port (POSTAGE)",
    "DOT": "frais de port site web (DOTCOM POSTAGE)",
    "C2": "transport (CARRIAGE)",
    "C3": "transport (sans description)",
    "M": "saisie manuelle (Manual)",
    "D": "remise (Discount)",
    "S": "échantillons (SAMPLES)",
    "B": "ajustement créance douteuse (Adjust bad debt)",
    "BANK CHARGES": "frais bancaires",
    "AMAZONFEE": "commission Amazon",
    "CRUK": "commission caritative (CRUK)",
    "ADJUST": "ajustement comptable",
    "ADJUST2": "ajustement comptable",
    "PADS": "article technique à 0,001 £ (PADS TO MATCH ALL CUSHIONS)",
    "GIFT": "bon cadeau",
}
# Familles reconnues par préfixe : bons cadeaux (gift_0001_xx) et produits de test (TEST001...)
PREFIXES_NON_COMMERCIAUX = ("GIFT_", "TEST")


def est_non_commercial(col: str = "StockCode") -> Column:
    """Vrai si le code produit correspond à un frais, un ajustement ou un test (pas une marchandise)."""
    code = F.upper(F.trim(F.col(col)))
    cond = code.isin(list(CODES_NON_COMMERCIAUX))
    for prefixe in PREFIXES_NON_COMMERCIAUX:
        cond = cond | code.startswith(prefixe)
    return cond


def est_annulation(col: str = "Invoice") -> Column:
    """Vrai pour une facture d'annulation (numéro préfixé par « C »)."""
    return F.col(col).startswith("C")


def normaliser(df: DataFrame) -> DataFrame:
    """
    Nettoyage des chaînes, sans supprimer de lignes :
      - espaces superflus dans Description, StockCode, Country ;
      - StockCode en majuscules (« 85123a » et « 85123A » désignent le même article).
    """
    return (
        df.withColumn("Description", F.trim(F.col("Description")))
          .withColumn("StockCode", F.upper(F.trim(F.col("StockCode"))))
          .withColumn("Country", F.trim(F.col("Country")))
    )


def ventes_annulees_a_l_identique(ventes: DataFrame, annulations: DataFrame) -> DataFrame:
    """
    Retourne les lignes de vente compensées exactement par une annulation :
    même client, même produit, même prix unitaire, quantité opposée, et annulation
    postérieure (ou simultanée) à la vente.

    Appariement 1 pour 1 : chaque annulation est rapprochée de la vente correspondante
    la plus récente ; une même vente ne peut être « consommée » qu'une seule fois.
    Les annulations sans Customer ID ne peuvent pas être rapprochées de façon fiable.
    """
    cles = ["Customer ID", "StockCode", "Price"]
    ann = (
        annulations.filter(F.col("Customer ID").isNotNull())
        .select(
            *[F.col(c).alias(f"a_{c}") for c in cles],
            (-F.col("Quantity")).alias("a_Quantity"),
            F.col("InvoiceDate").alias("a_InvoiceDate"),
            F.col("Invoice").alias("a_Invoice"),
        )
    )
    cond = [ventes[c] == ann[f"a_{c}"] for c in cles] + [
        ventes["Quantity"] == ann["a_Quantity"],
        ventes["InvoiceDate"] <= ann["a_InvoiceDate"],
    ]
    paires = ventes.join(ann, cond, "inner")

    # 1) pour chaque ligne d'annulation, la vente la plus récente avant elle
    id_annulation = ["a_Invoice"] + [f"a_{c}" for c in cles] + ["a_Quantity"]
    w_ann = Window.partitionBy(*id_annulation).orderBy(F.col("InvoiceDate").desc(), F.col("Invoice").desc())
    paires = paires.withColumn("rang_ann", F.row_number().over(w_ann)).filter("rang_ann = 1")

    # 2) une ligne de vente n'est retirée qu'une fois, même si plusieurs annulations la visent
    colonnes_vente = ventes.columns
    return paires.select(*colonnes_vente).dropDuplicates()


def ventes_annulees_manuellement(ventes: DataFrame, annulations: DataFrame, delai_heures: int = 1) -> DataFrame:
    """
    Retourne les lignes de vente annulées par une SAISIE MANUELLE (code « M ») :
    même client, montant de l'annulation = montant exact de la ligne de vente, annulation
    faite dans les `delai_heures` suivant la vente. Appariement 1 pour 1 (vente la plus récente).

    Exemple : vente 556444 « PICNIC BASKET WICKER 60 PIECES » (38 970 £) à 15:28,
    annulée par C556445 « Manual » de 38 970 £ à 15:31.
    La fenêtre courte évite les faux rapprochements (même montant, mais des mois plus tard).
    """
    ann = (
        annulations.filter((F.col("StockCode") == "M") & F.col("Customer ID").isNotNull())
        .select(
            F.col("Customer ID").alias("a_cid"),
            F.abs(F.col("Quantity") * F.col("Price")).alias("a_montant"),
            F.col("InvoiceDate").alias("a_date"),
            F.col("Invoice").alias("a_Invoice"),
        )
    )
    montant_vente = F.round(ventes["Quantity"] * ventes["Price"], 2)
    cond = [
        ventes["Customer ID"] == ann["a_cid"],
        F.abs(montant_vente - ann["a_montant"]) < 0.005,
        ventes["InvoiceDate"] <= ann["a_date"],
        ann["a_date"] <= ventes["InvoiceDate"] + F.expr(f"INTERVAL {delai_heures} HOURS"),
    ]
    paires = ventes.join(ann, cond, "inner")
    w = Window.partitionBy("a_Invoice", "a_montant").orderBy(
        F.col("InvoiceDate").desc(), F.col("Invoice").desc(), F.col("StockCode")
    )
    paires = paires.withColumn("rang", F.row_number().over(w)).filter("rang = 1")
    return paires.select(*ventes.columns).dropDuplicates()


class SuiviNettoyage:
    """Enregistre, pour chaque étape, le nombre de lignes avant / retirées / après."""

    def __init__(self, n_initial: int):
        self.lignes: List[tuple] = []
        self.n_courant = n_initial
        self.lignes.append(("0. Données brutes", n_initial, 0, n_initial, "2 feuilles Excel concaténées"))

    def etape(self, nom: str, df: DataFrame, justification: str) -> int:
        """Compte df (action Spark), enregistre l'étape et retourne le nouveau nombre de lignes."""
        n_apres = df.count()
        self.lignes.append((nom, self.n_courant, self.n_courant - n_apres, n_apres, justification))
        self.n_courant = n_apres
        return n_apres

    def en_dataframe(self, spark) -> DataFrame:
        """
        Construit le DataFrame récapitulatif entièrement côté JVM (inline + array de structs).
        On évite volontairement spark.createDataFrame(liste) : en PySpark classique il passe par
        parallelize() et un worker Python, qui plante sous Windows + Python 3.9 (bug de chemin
        dans pyspark.zip). Aucune autre partie du projet n'a besoin de worker Python (pas d'UDF).
        """
        structs = [
            F.struct(
                F.lit(etape).alias("etape"),
                F.lit(avant).cast("long").alias("lignes_avant"),
                F.lit(retirees).cast("long").alias("lignes_retirees"),
                F.lit(apres).cast("long").alias("lignes_apres"),
                F.lit(justif).alias("justification"),
            )
            for etape, avant, retirees, apres, justif in self.lignes
        ]
        return spark.range(1).select(F.inline(F.array(*structs)))
