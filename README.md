# Analyse des ventes d'un site e-commerce avec Apache Spark

Dataset : **UCI Online Retail II**, ventes d'un e-commerçant britannique de cadeaux.
Il se compose de deux feuilles Excel (01/12/2009 → 09/12/2011), soit 1 067 371 lignes brutes, avec des montants en livres sterling (£).

Tout le nettoyage, les transformations et les agrégations sont faits en **PySpark** (DataFrames et Spark SQL).
Pandas sert uniquement à deux choses :
- convertir **une seule fois** le fichier Excel en Parquet (`src/00_convert.py`) ;
- recevoir de **petits agrégats** (quelques dizaines de lignes) pour tracer les graphiques.

## Versions

| Composant | Version |
|---|---|
| Apache Spark / PySpark | 4.0.4 |
| Java | 17 (requis par Spark 4) |
| Python | 3.9 (testé en local) / 3.10 (image Docker `apache/spark:4.0.4-python3`) |
| HDFS | Hadoop 3.2.1 (images `bde2020/hadoop-namenode` et `hadoop-datanode`) |
| pandas / pyarrow / openpyxl | 2.3.3 / 21.0.0 / 3.1.5 |
| matplotlib / seaborn | 3.9.4 / 0.13.2 |
| jupyterlab / nbconvert | 4.5.11 / 7.17.2 |

Toutes les versions Python sont figées dans `requirements.txt`.

## Arborescence

```
projet-bigdata/
├── data/raw/                 online+retail+ii.zip, online_retail_II.xlsx            (ignorés par git)
├── data/processed/           online_retail_II.parquet   <- 00_convert.py              (ignorés par git)
│                             ventes_propres.parquet, annulations.parquet <- notebook
├── docs/
│   └── FICHE_PROJET.md       fiche de synthèse : rôle de chaque fichier, étapes, résultats, notions Spark
├── notebooks/
│   ├── analyse_ventes.ipynb          notebook principal (sections 0 à 8), exécuté en mode local
│   └── analyse_ventes_cluster.ipynb  le même notebook exécuté sur le cluster Docker (HDFS)
├── src/
│   ├── config.py             chemins et paramètres (surchargeables par variables d'environnement)
│   ├── spark_session.py      création de la SparkSession
│   ├── 00_convert.py         conversion Excel (2 feuilles) -> Parquet, avec Pandas, une seule fois
│   ├── 01_verif_lecture.py   vérifie que Spark lit le Parquet (local ou HDFS)
│   ├── nettoyage.py          codes non commerciaux, rapprochement ventes/annulations, suivi des étapes
│   ├── io_utils.py           sauvegarde des résultats (CSV + Parquet)
│   └── visualisation.py      graphiques matplotlib/seaborn (charte commune)
├── output/
│   ├── csv/<résultat>/       un fichier CSV (avec en-tête) par résultat agrégé
│   └── parquet/<résultat>/   le même résultat en Parquet
├── figures/                  11 graphiques PNG
├── docker/                   Dockerfile (Spark 4.0.4 + Jupyter) et hadoop.env
├── docker-compose.yml        HDFS (namenode, datanode) + Spark (master, worker) + Jupyter
├── tools/hadoop/bin/         winutils.exe + hadoop.dll (Windows uniquement, ignorés par git)
└── requirements.txt
```

## Contenu du notebook

| Section | Contenu |
|---|---|
| 0–1 | Configuration, SparkSession, chargement du Parquet |
| 2 | **Nettoyage** : audit, 10 étapes justifiées, tableau récapitulatif avant/après, contrôles, sauvegarde |
| 3 | KPI globaux, CA par mois (Spark SQL), par pays, par produit, top 10 produits (quantité et CA), top pays |
| 4 | Top clients, **RFM** (scores 1–5 par `approxQuantile` et `ntile`, 6 segments) |
| 5 | Comparaison **2010 vs 2011** (déc.–nov.), évolution mensuelle, saisonnalité, croissance par pays |
| 6 | **Performance** : partitions, `repartition` / `coalesce`, `explain()`, shuffles, `spark.sql.shuffle.partitions`, `cache()` avant/après |
| 7 | Visualisations (PNG dans `figures/`) |
| 8 | Recommandations commerciales chiffrées |

## Chemins configurables

Tous les chemins sont définis dans `src/config.py` et peuvent être changés sans modifier le code :

| Variable d'environnement | Effet |
|---|---|
| *(aucune)* | lecture et écriture locales : `file:///…/data/processed/*.parquet` |
| `USE_HDFS=1` | lecture et écriture des jeux de données dans `hdfs://namenode:9000/data/online_retail/` |
| `HDFS_URL` | adresse du namenode (défaut `hdfs://namenode:9000`) |
| `DATA_PATH=<uri>` | chemin du Parquet brut à lire (`file://`, `hdfs://`…), prioritaire |
| `SPARK_MASTER` | `local[*]` par défaut, `spark://spark-master:7077` dans Docker |
| `OUTPUT_DIR`, `FIGURES_DIR` | dossiers des résultats et des figures (défaut `output/`, `figures/`) |
| `SPARK_DRIVER_MEMORY`, `SPARK_SHUFFLE_PARTITIONS` | défaut `4g` et `16` |

## Option A : mode local (sans Docker)

Prérequis : Python 3.9+ et **Java 17**, avec la variable `JAVA_HOME` qui pointe vers le JDK.

```bash
pip install -r requirements.txt
export JAVA_HOME=/chemin/vers/jdk-17
export PYTHONIOENCODING=utf-8

python src/00_convert.py        # 1. Excel -> Parquet (≈ 2 min 30, une seule fois)
python src/01_verif_lecture.py  # 2. vérifie la lecture Spark (1 067 371 lignes attendues)
jupyter lab                     # 3. ouvrir notebooks/analyse_ventes.ipynb et tout exécuter

# ou exécution non interactive du notebook complet (≈ 10 min) :
jupyter nbconvert --to notebook --execute --inplace --ExecutePreprocessor.timeout=1800 notebooks/analyse_ventes.ipynb
```

Sous Windows (PowerShell), il faut définir les variables dans la même fenêtre avant de lancer Jupyter :

```powershell
$env:JAVA_HOME = "C:\chemin\vers\jdk-17"
$env:PATH = "$env:JAVA_HOME\bin;$env:PATH"
$env:PYTHONIOENCODING = "utf-8"
jupyter lab
```

### Particularités de Windows

- **winutils.** Pour *écrire* des fichiers (CSV et Parquet dans `output/`), Spark a besoin de `winutils.exe` et de `hadoop.dll`.
  Placez-les dans `tools/hadoop/bin/` ; on les trouve par exemple sur https://github.com/cdarlint/winutils, dossier `hadoop-3.3.6/bin`.
  `spark_session.py` positionne alors `HADOOP_HOME` automatiquement, pour le processus uniquement.
- **Pas de worker Python.** Avec PySpark 4.0.4 et Python 3.9 sous Windows, toute opération qui lance un worker Python
  plante avec `KeyError: 'pyspark\\errors/error-conditions.json' in the archive`. C'est le cas des UDF Python,
  de `rdd.map` et de `spark.createDataFrame(liste_python)`.
  Le projet n'en utilise volontairement aucune : tout passe par les fonctions natives de `pyspark.sql.functions`, qui sont
  de toute façon plus rapides. Le problème n'existe pas dans l'image Docker (Linux).
- **Veille.** Si le PC se met en veille pendant l'exécution, Spark est suspendu : l'exécution prend plus de temps, mais
  les résultats ne changent pas.

## Option B : Docker (HDFS + cluster Spark)

```bash
# 0. Conversion Excel -> Parquet : en local, ou dans le conteneur (docker exec jupyter python src/00_convert.py)
python src/00_convert.py

# 1. Démarrer l'environnement (le premier build télécharge environ 6 Go d'images)
docker compose up -d --build

# 2. Déposer les données dans HDFS
docker exec namenode hdfs dfs -mkdir -p /data/online_retail
docker exec namenode hdfs dfs -put -f /data-host/raw/online_retail_II.xlsx         /data/online_retail/
docker exec namenode hdfs dfs -put -f /data-host/processed/online_retail_II.parquet /data/online_retail/
docker exec namenode hdfs dfs -ls -h /data/online_retail

# 3. Vérifier la lecture depuis HDFS par le cluster Spark
docker exec jupyter python src/01_verif_lecture.py

# 4. Exécuter le notebook sur le cluster (lecture/écriture HDFS, résultats dans output/ et figures/)
docker exec jupyter jupyter nbconvert --to notebook --execute --ExecutePreprocessor.timeout=3600 \
       --output /tmp/analyse_ventes_cluster.ipynb notebooks/analyse_ventes.ipynb
#    ou interactivement : http://localhost:8888
```

Dans le conteneur `jupyter`, les variables `USE_HDFS=1` et `SPARK_MASTER=spark://spark-master:7077` sont déjà définies :
le même notebook lit et écrit alors dans HDFS et s'exécute sur le cluster.

| Interface | Adresse |
|---|---|
| HDFS (namenode) | http://localhost:9870 |
| Spark master | http://localhost:8090 |
| JupyterLab | http://localhost:8888 |
| Spark UI de l'application | http://localhost:4040 |

Pour arrêter : `docker compose stop` (redémarrer avec `docker compose start`). `docker compose down -v` supprime aussi les données HDFS.

Remarques :
- **Git Bash sous Windows** convertit `/data/...` en chemin Windows. Exécutez `export MSYS_NO_PATHCONV=1` avant les commandes
  `docker exec` ; c'est inutile sous PowerShell, Linux et macOS.
- L'interface du master est exposée sur le port hôte **8090**, car le 8080 est souvent déjà pris (par Oracle XE, par exemple).
  On le change avec `SPARK_MASTER_UI_PORT=xxxx`.
- Le cluster est dimensionné pour environ 4 Go alloués à Docker : worker à 2 cœurs et 1,5 Go, driver à 1 Go.
  Sur une seule machine, le mode local est plus rapide ; le cluster sert à montrer l'architecture distribuée.

## Ordre d'exécution

1. `src/00_convert.py` : Excel → `data/processed/online_retail_II.parquet`
2. *(Docker uniquement)* dépôt des données dans HDFS (`hdfs dfs -put`)
3. `src/01_verif_lecture.py` : contrôle de la lecture Spark
4. `notebooks/analyse_ventes.ipynb`, à exécuter de haut en bas. Il produit :
   - `data/processed/ventes_propres.parquet` et `annulations.parquet` (section 2) ;
   - les résultats agrégés dans `output/csv/` et `output/parquet/` ;
   - les figures dans `figures/`.

## Résultats produits (`output/`)

| Résultat | Contenu |
|---|---|
| `nettoyage_recapitulatif` | lignes avant / retirées / après pour chaque étape, avec la justification |
| `kpi_annulations`, `codes_non_commerciaux` | taux et montants annulés ; frais et ajustements écartés |
| `kpi_globaux` | CA total, commandes, clients, panier moyen, taux d'annulation… |
| `ca_par_mois`, `ca_par_pays`, `ca_par_produit`, `ca_jour_heure` | chiffre d'affaires par dimension |
| `top10_pays`, `top10_produits_ca`, `top10_produits_quantite`, `top10_clients` | classements |
| `rfm_clients`, `rfm_segments`, `rfm_grille_r_f` | scores RFM par client, synthèse par segment, grille R × F |
| `kpi_2010_vs_2011`, `comparaison_mensuelle_2010_2011`, `croissance_pays_2010_2011` | comparaison des deux exercices |
| `performance_cache` | temps d'exécution sans / avec `cache()` |

## Principaux choix de nettoyage

Le détail et la justification de chaque étape sont dans la section 2 du notebook.

- **Doublons exacts.** Ils sont supprimés en premier : les deux feuilles Excel se chevauchent du 01 au 09/12/2010.
- **Annulations.** Les factures `C` sont isolées dans un jeu à part (`annulations`) et exclues des KPI de vente.
  Les ventes ensuite annulées **à l'identique** sont aussi retirées, car leur CA réel est nul.
- **Codes non commerciaux.** POST, DOT, M, BANK CHARGES, AMAZONFEE, ajustements, tests et bons cadeaux sont exclus :
  le CA mesure les **marchandises** vendues.
- **Clients non identifiés.** Les lignes sans `Customer ID` sont conservées pour le CA global et exclues uniquement
  des analyses clients (RFM).
