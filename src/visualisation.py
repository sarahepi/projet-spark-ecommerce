"""
Graphiques (matplotlib / seaborn) construits UNIQUEMENT à partir de petits agrégats
calculés par Spark puis convertis avec toPandas() (quelques dizaines de lignes).

Charte graphique commune :
  - bleu  = série principale ; orange = série de comparaison (2011, « avec cache »...) ;
  - écarts (croissance) : bleu = positif, rouge = négatif ;
  - cartes de chaleur : une seule teinte (bleu), du clair (faible) au foncé (fort) ;
  - grille discrète, pas de double axe, légende dès qu'il y a 2 séries.
Palette vérifiée pour les daltonismes (protanopie, deutéranopie, tritanopie).
"""
import sys
from pathlib import Path

import matplotlib

if "ipykernel" not in sys.modules:
    matplotlib.use("Agg")  # hors Jupyter (script, serveur sans écran) : rendu fichier uniquement
import matplotlib.dates  # noqa: F401  (formatage des dates sur les axes)
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import numpy as np
import pandas as pd
import seaborn as sns
from matplotlib.colors import LinearSegmentedColormap

import config

# ---------------------------------------------------------------- charte
BLEU = "#257de0"
ORANGE = "#f47230"
ROUGE = "#ec4647"
GRIS = "#9c9c9c"
TEXTE = "#191919"
TEXTE_2 = "#666666"
GRILLE = "#e6e6e6"
RAMPE_BLEUE = ["#eef5fe", "#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#2370cd", "#1757ac", "#0e3d7e"]
CMAP_BLEU = LinearSegmentedColormap.from_list("bleus", RAMPE_BLEUE)


def appliquer_style() -> None:
    """Style commun à toutes les figures."""
    sns.set_theme(style="white")
    plt.rcParams.update({
        "figure.dpi": 110, "savefig.dpi": 150, "figure.facecolor": "white",
        "axes.edgecolor": GRILLE, "axes.labelcolor": TEXTE_2, "axes.titlecolor": TEXTE,
        "axes.titlesize": 13, "axes.titleweight": "bold", "axes.titlelocation": "left", "axes.titlepad": 26,
        "axes.labelsize": 10, "xtick.color": TEXTE_2, "ytick.color": TEXTE_2,
        "xtick.labelsize": 9, "ytick.labelsize": 9, "legend.frameon": False, "legend.fontsize": 9,
        "axes.spines.top": False, "axes.spines.right": False,
        "axes.grid": True, "grid.color": GRILLE, "grid.linewidth": 0.8,
        "font.family": "DejaVu Sans",
    })


def _livres(x, _pos=None) -> str:
    """Format monétaire compact : 1,2 M£ / 350 k£ / 900 £."""
    if abs(x) >= 1e6:
        return f"{x / 1e6:.1f} M£".replace(".", ",")
    if abs(x) >= 1e3:
        return f"{x / 1e3:.0f} k£"
    return f"{x:.0f} £"


FORMAT_LIVRES = mticker.FuncFormatter(_livres)

MOIS_FR = ["janv.", "févr.", "mars", "avr.", "mai", "juin", "juil.", "août", "sept.", "oct.", "nov.", "déc."]


def _fr(v: float, decimales: int = 1) -> str:
    """Nombre décimal avec virgule (notation française)."""
    return f"{v:.{decimales}f}".replace(".", ",")


def _raccourcir(texte: str, n: int = 32) -> str:
    return texte if len(texte) <= n else texte[: n - 1].rstrip() + "…"


def sauvegarder(fig, nom: str) -> Path:
    """Enregistre la figure en PNG dans figures/ et retourne le chemin."""
    config.FIGURES_DIR.mkdir(parents=True, exist_ok=True)
    chemin = config.FIGURES_DIR / f"{nom}.png"
    fig.savefig(chemin, bbox_inches="tight", facecolor="white")
    return chemin


def _sous_titre(ax, texte: str) -> None:
    ax.text(0, 1.02, texte, transform=ax.transAxes, fontsize=9, color=TEXTE_2, va="bottom")


def _barres_h(ax, etiquettes, valeurs, couleur=BLEU, fmt=_livres):
    """Barres horizontales fines, plus grande valeur en haut, valeur affichée en bout de barre."""
    y = np.arange(len(valeurs))[::-1]
    ax.barh(y, valeurs, color=couleur, height=0.62, edgecolor="white", linewidth=1)
    ax.set_yticks(y, etiquettes)
    ax.grid(axis="y", visible=False)
    ax.tick_params(axis="y", length=0)
    vmax = max(valeurs)
    for yi, v in zip(y, valeurs):
        ax.text(v + vmax * 0.01, yi, fmt(v), va="center", fontsize=8.5, color=TEXTE)
    ax.set_xlim(0, vmax * 1.15)


# ---------------------------------------------------------------- figures
def fig_nettoyage(recap: pd.DataFrame):
    """Lignes retirées à chaque étape du nettoyage."""
    d = recap[recap["lignes_retirees"] > 0].copy()
    d = d[~d["etape"].str.startswith("10.")]  # l'étape 10 ne retire rien du CA (base RFM uniquement)
    fig, ax = plt.subplots(figsize=(9, 4))
    _barres_h(ax, d["etape"].str.slice(0, 42), d["lignes_retirees"].tolist(), fmt=lambda v: f"{v:,.0f}".replace(",", " "))
    ax.xaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f"{v / 1e3:.0f} k"))
    ax.set_xlabel("Lignes retirées")
    ax.set_title("Nettoyage : lignes retirées par étape")
    n0, n1 = recap["lignes_apres"].iloc[0], d["lignes_apres"].iloc[-1]
    _sous_titre(ax, f"{n0:,} lignes brutes → {n1:,} lignes de ventes ({100 * n1 / n0:.1f} %)".replace(",", " "))
    return fig


def fig_ca_mensuel(ca_mois: pd.DataFrame):
    """Évolution du CA mensuel sur toute la période (déc. 2011 incomplet signalé)."""
    d = ca_mois.copy()
    d["date"] = pd.to_datetime(d["Mois"] + "-01")
    complet, partiel = d.iloc[:-1], d.iloc[-2:]
    fig, ax = plt.subplots(figsize=(10, 4.2))
    ax.plot(partiel["date"], partiel["ca"], color=BLEU, lw=2, ls=(0, (2, 2)))
    ax.plot(partiel["date"].iloc[-1:], partiel["ca"].iloc[-1:], "o", color=BLEU, ms=5, mfc="white")
    ax.plot(complet["date"], complet["ca"], color=BLEU, lw=2, marker="o", ms=4)
    ax.yaxis.set_major_formatter(FORMAT_LIVRES)
    ax.set_ylim(0, d["ca"].max() * 1.18)
    ax.xaxis.set_major_locator(matplotlib.dates.MonthLocator(bymonth=[1, 4, 7, 10]))
    ax.xaxis.set_major_formatter(mticker.FuncFormatter(
        lambda x, _: f"{MOIS_FR[matplotlib.dates.num2date(x).month - 1]} {matplotlib.dates.num2date(x).year}"))
    for _, r in d.loc[d["ca"].nlargest(2).index].iterrows():   # pics de novembre
        ax.annotate(_livres(r["ca"]), (r["date"], r["ca"]), xytext=(0, 8), textcoords="offset points",
                    ha="center", fontsize=8.5, color=TEXTE)
    r = d.iloc[-1]
    ax.annotate("déc. 2011 : 9 jours\nseulement", (r["date"], r["ca"]), xytext=(-8, -30),
                textcoords="offset points", ha="right", fontsize=8, color=TEXTE_2)
    ax.set_title("Chiffre d'affaires mensuel")
    _sous_titre(ax, "Ventes nettoyées, déc. 2009 – déc. 2011, en £")
    return fig


def fig_comparaison_annuelle(mensuel: pd.DataFrame):
    """CA mensuel : exercice 2010 vs 2011 (déc → nov)."""
    d = mensuel.copy()
    x = np.arange(len(d))
    fig, ax = plt.subplots(figsize=(10, 4.2))
    ax.plot(x, d["2010"], color=BLEU, lw=2, marker="o", ms=4, label="2010 (déc. 09 → nov. 10)")
    ax.plot(x, d["2011"], color=ORANGE, lw=2, marker="o", ms=4, label="2011 (déc. 10 → nov. 11)")
    ax.set_xticks(x, [MOIS_FR[m - 1] for m in d["mois_num"]])
    ax.yaxis.set_major_formatter(FORMAT_LIVRES)
    ax.set_ylim(0, max(d["2010"].max(), d["2011"].max()) * 1.15)
    ax.legend(loc="upper left")
    ax.set_title("Saisonnalité : 2010 vs 2011, mois par mois")
    _sous_titre(ax, "Exercices de 12 mois (décembre → novembre). Pic commun en sept.–nov.")
    return fig


def fig_top_pays(ca_pays: pd.DataFrame, part_uk: float):
    """Top 10 des pays hors Royaume-Uni (le R-U écraserait l'échelle)."""
    d = ca_pays[ca_pays["Country"] != "United Kingdom"].head(10)
    fig, ax = plt.subplots(figsize=(8.5, 4.5))
    _barres_h(ax, d["Country"], d["ca"].tolist())
    ax.xaxis.set_major_formatter(FORMAT_LIVRES)
    ax.set_title("Top 10 des pays hors Royaume-Uni (CA)")
    _sous_titre(ax, f"Le Royaume-Uni, non représenté, pèse {part_uk:.1f} % du CA total".replace(".", ","))
    return fig


def fig_top_produits(top_ca: pd.DataFrame, top_qte: pd.DataFrame):
    """Deux panneaux : top 10 produits en CA et en quantité."""
    fig, axes = plt.subplots(1, 2, figsize=(14, 4.8), gridspec_kw={"wspace": 0.85})
    lib = lambda s: s.map(_raccourcir)
    _barres_h(axes[0], lib(top_ca["Description"]), top_ca["ca"].tolist())
    axes[0].xaxis.set_major_formatter(FORMAT_LIVRES)
    axes[0].set_title("Top 10 produits en CA")
    _barres_h(axes[1], lib(top_qte["Description"]), top_qte["quantite"].tolist(),
              fmt=lambda v: f"{v / 1e3:.0f} k")
    axes[1].xaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f"{v / 1e3:.0f} k"))
    axes[1].set_title("Top 10 produits en quantité (unités)")
    return fig


def fig_segments_rfm(segments: pd.DataFrame):
    """Part des clients vs part du CA par segment RFM (barres groupées)."""
    ordre = ["Champions", "Fidèles", "Nouveaux / Prometteurs", "À surveiller", "À risque", "Perdus"]
    d = segments.set_index("segment").loc[ordre].reset_index()
    y = np.arange(len(d))[::-1]
    h = 0.36
    fig, ax = plt.subplots(figsize=(9, 4.6))
    ax.barh(y + h / 2, d["part_clients_pct"], height=h, color=BLEU, label="% des clients", edgecolor="white")
    ax.barh(y - h / 2, d["part_ca_pct"], height=h, color=ORANGE, label="% du CA", edgecolor="white")
    for yi, a, b in zip(y, d["part_clients_pct"], d["part_ca_pct"]):
        ax.text(a + 0.8, yi + h / 2, f"{_fr(a)} %", va="center", fontsize=8, color=TEXTE)
        ax.text(b + 0.8, yi - h / 2, f"{_fr(b)} %", va="center", fontsize=8, color=TEXTE)
    ax.set_yticks(y, [f"{s}  ({n:,} clients)".replace(",", " ") for s, n in zip(d["segment"], d["clients"])])
    ax.grid(axis="y", visible=False)
    ax.tick_params(axis="y", length=0)
    ax.xaxis.set_major_formatter(mticker.PercentFormatter(decimals=0))
    ax.set_xlim(0, d[["part_clients_pct", "part_ca_pct"]].max().max() * 1.15)
    ax.legend(loc="lower right")
    ax.set_title("Segments RFM : poids en clients et en chiffre d'affaires")
    _sous_titre(ax, "Clients identifiés uniquement ; date de référence = 10/12/2011")
    return fig


def fig_grille_rfm(grille: pd.DataFrame):
    """Carte de chaleur Récence x Fréquence (nombre de clients)."""
    d = grille.set_index("R").sort_index(ascending=False)
    d.columns = [str(c) for c in d.columns]
    fig, ax = plt.subplots(figsize=(6.5, 5))
    sns.heatmap(d, annot=True, fmt="d", cmap=CMAP_BLEU, linewidths=2, linecolor="white",
                cbar_kws={"label": "Nombre de clients"}, ax=ax, annot_kws={"fontsize": 9})
    ax.set_xlabel("Score Fréquence (5 = commande souvent)")
    ax.set_ylabel("Score Récence (5 = achat récent)")
    ax.set_title("Grille RFM : Récence × Fréquence")
    ax.tick_params(length=0)
    return fig


def fig_jour_heure(jour_heure: pd.DataFrame):
    """Carte de chaleur du CA par jour de la semaine et heure."""
    jours = {1: "Dim", 2: "Lun", 3: "Mar", 4: "Mer", 5: "Jeu", 6: "Ven", 7: "Sam"}
    d = jour_heure.pivot_table(index="jour_num", columns="heure", values="ca", aggfunc="sum").fillna(0)
    d = d.reindex([2, 3, 4, 5, 6, 7, 1]).fillna(0)   # semaine du lundi au dimanche
    d.index = [jours[i] for i in d.index]
    fig, ax = plt.subplots(figsize=(11, 3.8))
    sns.heatmap(d, cmap=CMAP_BLEU, linewidths=1.5, linecolor="white",
                cbar_kws={"label": "CA (£)", "format": FORMAT_LIVRES}, ax=ax)
    ax.set_xlabel("Heure de la commande")
    ax.set_ylabel("")
    ax.set_title("Quand les clients commandent-ils ? CA par jour et par heure")
    ax.tick_params(length=0)
    return fig


def fig_croissance_pays(croissance: pd.DataFrame, n: int = 10):
    """Variation du CA 2011 vs 2010 (en £) pour les pays aux plus fortes variations, hors R-U."""
    d = croissance[croissance["Country"] != "United Kingdom"].copy()
    d = d.reindex(d["variation"].abs().sort_values(ascending=False).index).head(n)
    d = d.sort_values("variation")
    couleurs = [BLEU if v >= 0 else ROUGE for v in d["variation"]]
    fig, ax = plt.subplots(figsize=(9, 4.6))
    y = np.arange(len(d))
    ax.barh(y, d["variation"], color=couleurs, height=0.62, edgecolor="white")
    ax.axvline(0, color=GRIS, lw=1)
    lim = d["variation"].abs().max() * 1.35
    for yi, v, p in zip(y, d["variation"], d["croissance_pct"]):
        txt = f"{'+' if v >= 0 else '−'}{_livres(abs(v))}" + (f"  ({p:+.0f} %)" if pd.notna(p) else "")
        ax.text(v + (lim * 0.02 if v >= 0 else -lim * 0.02), yi, txt, va="center",
                ha="left" if v >= 0 else "right", fontsize=8.5, color=TEXTE)
    ax.set_yticks(y, d["Country"])
    ax.set_xlim(-lim, lim)
    ax.xaxis.set_major_formatter(FORMAT_LIVRES)
    ax.grid(axis="y", visible=False)
    ax.tick_params(axis="y", length=0)
    ax.set_title("Croissance par pays : variation du CA 2011 vs 2010")
    uk = croissance.loc[croissance["Country"] == "United Kingdom"].iloc[0]
    _sous_titre(ax, f"Hors Royaume-Uni ({_livres(uk['variation'])}, {uk['croissance_pct']:+.1f} %). "
                    "Bleu = hausse, rouge = baisse".replace(".", ","))
    return fig


def fig_performance_cache(perf: pd.DataFrame):
    """Temps d'exécution des requêtes sans / avec cache."""
    d = perf.copy()
    y = np.arange(len(d))[::-1]
    h = 0.36
    fig, ax = plt.subplots(figsize=(8.5, 3.8))
    ax.barh(y + h / 2, d["sans_cache_s"], height=h, color=BLEU, label="sans cache", edgecolor="white")
    ax.barh(y - h / 2, d["avec_cache_s"], height=h, color=ORANGE, label="avec cache", edgecolor="white")
    for yi, a, b, g in zip(y, d["sans_cache_s"], d["avec_cache_s"], d["acceleration_x"]):
        ax.text(a + 0.08, yi + h / 2, f"{_fr(a, 2)} s", va="center", fontsize=8, color=TEXTE)
        ax.text(b + 0.08, yi - h / 2, f"{_fr(b, 2)} s  (×{_fr(g)})", va="center", fontsize=8, color=TEXTE)
    ax.set_yticks(y, d["requete"])
    ax.grid(axis="y", visible=False)
    ax.tick_params(axis="y", length=0)
    ax.set_xlim(0, d["sans_cache_s"].max() * 1.3)
    ax.set_xlabel("Temps d'exécution (s, meilleur de 3)")
    ax.legend(loc="lower right")
    ax.set_title("Effet de cache() sur 4 requêtes d'analyse")
    _sous_titre(ax, "Base : pipeline de nettoyage depuis le Parquet brut (dédoublonnage = shuffle)")
    return fig


def fig_pareto(cumul_produits: pd.DataFrame, cumul_clients: pd.DataFrame):
    """Courbes de concentration du CA (produits et clients)."""
    fig, ax = plt.subplots(figsize=(7.5, 4.5))
    ax.plot(cumul_produits["part_pct"], cumul_produits["ca_cumule_pct"], color=BLEU, lw=2, label="Produits")
    ax.plot(cumul_clients["part_pct"], cumul_clients["ca_cumule_pct"], color=ORANGE, lw=2, label="Clients")
    ax.plot([0, 100], [0, 100], color=GRIS, lw=1, ls="--")
    ax.text(62, 52, "répartition uniforme", color=TEXTE_2, fontsize=8, rotation=31)
    for d, c, nom, decal, ha in ((cumul_produits, BLEU, "produits", (10, 6), "left"),
                                 (cumul_clients, ORANGE, "clients", (10, -18), "left")):
        v = np.interp(20, d["part_pct"], d["ca_cumule_pct"])
        ax.plot([20], [v], "o", color=c, ms=7, mec="white", mew=2)
        ax.annotate(f"20 % des {nom} = {v:.0f} % du CA", (20, v), xytext=decal, textcoords="offset points",
                    fontsize=8.5, color=TEXTE, ha=ha)
    ax.axvline(20, color=GRILLE, lw=1)
    ax.set_xlim(0, 100)
    ax.set_ylim(0, 102)
    ax.xaxis.set_major_formatter(mticker.PercentFormatter(decimals=0))
    ax.yaxis.set_major_formatter(mticker.PercentFormatter(decimals=0))
    ax.set_xlabel("Part des produits / clients (classés par CA décroissant)")
    ax.set_ylabel("Part cumulée du CA")
    ax.legend(loc="lower right")
    ax.set_title("Concentration du chiffre d'affaires")
    _sous_titre(ax, "Les 20 % premiers produits et clients font plus des trois quarts du CA")
    return fig
