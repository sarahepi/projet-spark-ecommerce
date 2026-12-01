# Fiche projet : analyse des ventes d'un site e-commerce avec Apache Spark

## 1. Le projet en bref

**Objectif** : analyser deux ans de ventes d'un site e-commerce britannique de cadeaux, avec **Apache Spark**,
pour produire des indicateurs de vente, une segmentation des clients et des recommandations commerciales.

**Données** : dataset public *UCI Online Retail II*, un fichier Excel de deux feuilles.

| Caractéristique | Valeur |
|---|---|
| Période couverte | 01/12/2009 → 09/12/2011 |
| Lignes brutes | 1 067 371 lignes de factures |
| Colonnes | `Invoice`, `StockCode`, `Description`, `Quantity`, `InvoiceDate`, `Price`, `Customer ID`, `Country` |
| Devise | livres sterling (£) |

**Règle du cours respectée** :
- tout le nettoyage, les transformations et les agrégations sont faits avec **PySpark** (DataFrames et Spark SQL) ;
- Pandas ne sert que deux fois : pour convertir l'Excel en Parquet une seule fois, puis pour recevoir de **petits
  résultats agrégés** (quelques dizaines de lignes) à tracer.

**Deux façons d'exécuter le même code** :

| Mode | Où sont les données | Qui calcule |
|---|---|---|
| Local (sans Docker) | disque du PC (`data/processed/`) | Spark `local[*]`, sur tous les cœurs du PC |
| Cluster (Docker) | **HDFS** (`hdfs://namenode:9000/...`) | cluster Spark standalone (1 master + 1 worker) |

On passe d'un mode à l'autre sans modifier le code : tout est piloté par des variables d'environnement lues dans `src/config.py`.

## 2. Architecture et circulation des données

```
 online_retail_II.xlsx (2 feuilles)
          │  00_convert.py  (Pandas, une seule fois)
          ▼
 online_retail_II.parquet ──── hdfs dfs -put ────►  HDFS /data/online_retail/
          │                                              │
          └──────────────┬───────────────────────────────┘
                         ▼  spark.read.parquet(DATA_PATH)   (local ou hdfs://)
              notebook analyse_ventes.ipynb  (PySpark)
                         │
   ┌─────────────────────┼──────────────────────────┬─────────────────────┐
   ▼                     ▼                          ▼                     ▼
 ventes_propres.parquet  output/csv/  output/parquet/  figures/*.png       recommandations
 annulations.parquet     (19 résultats agrégés)       (11 graphiques)     (fin du notebook)
```

**Environnement Docker** (`docker-compose.yml`), 5 conteneurs :

| Conteneur | Rôle | Interface web |
|---|---|---|
| `namenode` | HDFS : annuaire des fichiers (qui contient quoi, où) | http://localhost:9870 |
| `datanode` | HDFS : stocke réellement les blocs de données | |
| `spark-master` | répartit le travail entre les workers | http://localhost:8090 |
| `spark-worker` | exécute les tâches (2 cœurs, 1,5 Go) | |
| `jupyter` | le « driver » : exécute le notebook et envoie le travail au master | http://localhost:8888, et Spark UI sur 4040 |

## 3. Rôle de chaque fichier

### Racine du projet

| Fichier | Rôle |
|---|---|
| `README.md` | Mode d'emploi : versions, installation, commandes (local et Docker), chemins configurables, ordre d'exécution |
| `requirements.txt` | Bibliothèques Python avec **versions figées** (pyspark 4.0.4, pandas 2.3.3, matplotlib 3.9.4…), pour que l'environnement soit reproductible |
| `docker-compose.yml` | Décrit les 5 conteneurs (HDFS + Spark + Jupyter), leurs ports, leurs volumes et leurs variables d'environnement |
| `.gitignore` | Exclut de git les données (volumineuses et téléchargeables), les fichiers temporaires et les binaires Windows |
| `.dockerignore` | Exclut les données et les résultats du « contexte » envoyé au build Docker, pour un build plus rapide |

### `docker/`

| Fichier | Rôle |
|---|---|
| `Dockerfile` | Construit **une seule image** à partir de `apache/spark:4.0.4-python3` et y installe `requirements.txt`. Elle sert au master, au worker et à Jupyter : même version de Spark et même Python partout, sinon le driver et les executors seraient incompatibles |
| `hadoop.env` | Configuration HDFS : adresse du namenode (`fs.defaultFS`), réplication à 1 (un seul datanode), permissions désactivées (projet pédagogique) |

### `src/` : le code réutilisable

| Fichier | Rôle |
|---|---|
| `config.py` | **Point central de configuration** : tous les chemins (Excel, Parquet, HDFS, `output/`, `figures/`) et les paramètres Spark. Décide si on lit en local ou dans HDFS (`USE_HDFS=1`, `DATA_PATH`) |
| `spark_session.py` | Crée la `SparkSession` (master, mémoire du driver, 16 partitions de shuffle, fuseau UTC). Sous Windows, configure automatiquement `HADOOP_HOME` pour `winutils` |
| `00_convert.py` | **Étape 1** : extrait l'Excel du zip, lit les 2 feuilles avec Pandas, les concatène **sans nettoyer**, fixe les types (`Invoice` en texte, `Customer ID` en entier pouvant être vide, dates en microsecondes) et écrit le Parquet |
| `01_verif_lecture.py` | Vérifie que Spark lit bien le Parquet, en local comme depuis HDFS : schéma, nombre de lignes, partitions, dates min/max |
| `nettoyage.py` | Fonctions de nettoyage : liste des **codes non commerciaux**, détection des annulations, normalisation des textes, **rapprochement vente ↔ annulation**, et classe `SuiviNettoyage` qui compte les lignes avant/après chaque étape |
| `io_utils.py` | Sauvegarde des résultats : chaque agrégat est écrit en **CSV et en Parquet** dans `output/` ; les jeux de données complets sont écrits en plusieurs fichiers Parquet |
| `visualisation.py` | Les 11 graphiques (matplotlib/seaborn) avec une charte commune : bleu = série principale, orange = comparaison, rouge = baisse ; couleurs lisibles par les daltoniens |

### `notebooks/`

| Fichier | Rôle |
|---|---|
| `analyse_ventes.ipynb` | **Notebook principal** : sections 0 à 8 (chargement, nettoyage, analyses, RFM, comparaison 2010/2011, performance, graphiques, recommandations), avec un texte explicatif avant chaque étape. Exécuté en mode local |
| `analyse_ventes_cluster.ipynb` | Le **même notebook exécuté sur le cluster Docker** (lecture/écriture HDFS, calcul sur le worker). Il prouve que le code tourne dans les deux modes, avec les mêmes chiffres |

### Dossiers de données et de résultats

| Dossier | Contenu |
|---|---|
| `data/raw/` | Le zip téléchargé et le fichier `online_retail_II.xlsx` (non versionnés) |
| `data/processed/` | `online_retail_II.parquet` (données brutes converties), `ventes_propres.parquet` (ventes nettoyées), `annulations.parquet` (factures annulées isolées) |
| `output/csv/` et `output/parquet/` | Les **19 résultats agrégés**, chacun en CSV et en Parquet (voir section 5) |
| `figures/` | Les **11 graphiques PNG** |
| `tools/hadoop/bin/` | `winutils.exe` et `hadoop.dll` : nécessaires à Spark pour **écrire** des fichiers sous Windows (mode local uniquement) |

## 4. Ce qu'on a fait, étape par étape

### Phase 1 : environnement et conversion

1. **Conversion Excel → Parquet** (`00_convert.py`). Spark ne lit pas nativement le `.xlsx`, donc Pandas le lit une
   seule fois. Résultat : 525 461 + 541 910 = **1 067 371 lignes**, soit un Parquet de 7,2 Mo (contre 45 Mo pour l'Excel).
   Le Parquet est un format **colonnaire et compressé** : Spark ne lit que les colonnes utiles.
2. **Environnement Docker** : HDFS + Spark + Jupyter, avec les versions figées.
3. **Dépôt dans HDFS** :
   ```
   hdfs dfs -mkdir -p /data/online_retail
   hdfs dfs -put -f /data-host/raw/online_retail_II.xlsx         /data/online_retail/
   hdfs dfs -put -f /data-host/processed/online_retail_II.parquet /data/online_retail/
   ```
4. **Vérification** (`01_verif_lecture.py`) : mêmes chiffres en local et depuis HDFS (1 067 371 lignes,
   53 628 factures, 5 942 clients, 43 pays).

Constat important pour la suite : les deux feuilles Excel **se chevauchent du 1er au 9 décembre 2010**.

### Phase 2 : nettoyage (section 2 du notebook)

On a d'abord **mesuré** les anomalies (audit), puis appliqué 10 étapes, chacune justifiée et comptée :

| Étape | Lignes retirées | Restantes | Justification |
|---|---:|---:|---|
| 0. Données brutes | | 1 067 371 | |
| 1. Normalisation (espaces, `StockCode` en majuscules) | 0 | 1 067 371 | « 85123a » et « 85123A » sont le même article |
| 2. Doublons exacts | 34 335 | 1 033 036 | dont 22 844 venant du chevauchement des deux feuilles |
| 3. Factures annulées (« C ») | 19 104 | 1 013 932 | isolées dans un DataFrame à part, puis exclues des ventes |
| 4. Description manquante | 4 275 | 1 009 657 | toutes à prix 0 et sans client : mouvements de stock |
| 5. Quantité ≤ 0 | 760 | 1 008 897 | ajustements d'inventaire (« damaged », « lost »…) |
| 6. Prix ≤ 0 | 984 | 1 007 913 | articles offerts, ajustements comptables |
| 7. Codes non commerciaux | 4 573 | 1 003 340 | POST, DOT, M, BANK CHARGES, AMAZONFEE… : frais, pas des produits |
| 8. Ventes annulées ensuite | 5 989 | **997 351** | vente suivie d'une annulation exacte : CA réel nul |
| 9. Ajout de `Revenue = Quantity × Price` | 0 | 997 351 | |
| 10. Sans `Customer ID` | (226 761) | 770 590 | **gardées pour le CA**, exclues **seulement** du RFM |

Points à expliquer à l'oral :
- **Pourquoi les doublons en premier ?** Sinon le chevauchement des deux feuilles gonfle le taux d'annulation.
- **Annulations** : 8 292 factures annulées, soit un **taux d'annulation de 15,46 %**, pour un montant annulé de
  716 426 £ en marchandises (3,65 % du CA brut).
- **Étape 8** : exclure les lignes « C » ne suffit pas, car la vente d'origine reste. Par exemple, une vente de
  80 995 unités (168 k£) a été annulée 12 minutes plus tard. On rapproche donc chaque annulation de sa vente :
  même client, même article, même prix et quantité opposée. Une règle complémentaire traite les annulations
  manuelles « M » du même montant dans l'heure.
- **Contrôles finaux** : plus aucune quantité ni aucun prix ≤ 0, plus aucune annulation, plus aucun doublon (vérifié
  par des `assert`). Les prix aberrants restants ont été mesurés (0,08 % du CA) et conservés.

### Phase 3 : analyses, RFM, comparaison et performance (sections 3 à 6)

**KPI globaux** :

| Indicateur | Valeur |
|---|---:|
| CA total | **19 063 026 £** |
| Commandes | 39 263 |
| Clients | 5 839 |
| Panier moyen | **485,52 £** |
| Taux d'annulation | 15,46 % |

**Analyses** :
- **CA par mois** (écrit en **Spark SQL**) : record en novembre 2011 (1,44 M£), plus faible en février 2011 (505 k£).
- **CA par pays** : le Royaume-Uni fait 85,4 % du CA ; les pays suivants sont l'Irlande, les Pays-Bas et l'Allemagne.
- **Top 10 produits** :
  - en CA : REGENCY CAKESTAND 3 TIER (323 k£) ;
  - en quantité : WORLD WAR 2 GLIDERS (105 755 unités).
- **Concentration** : 20 % des produits font 77,8 % du CA ; 1 % des clients (58) font 31 % du CA identifié.

**RFM** (Récence, Fréquence, Montant) :
- Date de référence = dernière date du dataset + 1 jour, soit le 10/12/2011.
- Scores de 1 à 5 :
  - R et F avec `approxQuantile`, car il y a beaucoup d'ex-aequo (27 % des clients n'ont commandé qu'une fois) ;
  - M avec `ntile(5)`.
- 6 segments lisibles :

| Segment | Clients | Part du CA |
|---|---:|---:|
| Champions | 1 391 (23,8 %) | **69,8 %** |
| Fidèles | 1 181 | 14,5 % |
| À risque | 703 | 8,2 % (1,36 M£) |
| Perdus | 1 632 | 4,4 % |
| Nouveaux / Prometteurs | 511 | 1,7 % |
| À surveiller | 421 | 1,4 % |

**Comparaison 2010 vs 2011**, sur des exercices de 12 mois (décembre → novembre) :
- CA **+1,5 %**, commandes −3,9 %, panier moyen **+5,6 %** ;
- saisonnalité très marquée : le 4e trimestre fait environ 35 % du CA ;
- croissance par pays : Australie +107 k£, France +63 k£ ; Irlande −90 k£.

**Performance** : section 6, détaillée en section 6 de cette fiche.

### Phase 4 : visualisations, recommandations, documentation (sections 7 et 8)

- **11 graphiques PNG** dans `figures/`. Spark relit les agrégats sauvegardés, et `toPandas()` ne transfère que
  quelques dizaines de lignes.

  | Figure | Contenu |
  |---|---|
  | 01 | lignes retirées par étape du nettoyage |
  | 02 | CA mensuel |
  | 03 | 2010 vs 2011, mois par mois |
  | 04 | CA par jour et par heure |
  | 05 | top 10 pays hors Royaume-Uni |
  | 06 | croissance par pays |
  | 07 | top 10 produits (CA et quantité) |
  | 08 | concentration du CA |
  | 09 | segments RFM |
  | 10 | grille Récence × Fréquence |
  | 11 | effet du cache |

- **8 recommandations commerciales chiffrées** :
  1. protéger les Champions ;
  2. reconquérir les clients « À risque » ;
  3. fidéliser après le premier achat ;
  4. préparer la saison septembre–novembre ;
  5. développer l'international (panier moyen presque double) ;
  6. réduire la dépendance à quelques grands comptes ;
  7. réduire les annulations ;
  8. identifier les clients (13,5 % du CA est fait sans identifiant).
- **README** complet, et **exécution du notebook sur le cluster Docker** : 61 cellules de code, 0 erreur, mêmes chiffres qu'en local.

## 5. Résultats sauvegardés dans `output/` (CSV + Parquet)

| Résultat | Contenu |
|---|---|
| `nettoyage_recapitulatif` | tableau avant/après du nettoyage |
| `kpi_annulations` | taux et montants annulés |
| `codes_non_commerciaux` | frais et ajustements écartés |
| `kpi_globaux` | CA, commandes, clients, panier moyen… |
| `ca_par_mois` | CA par dimension |
| `ca_par_pays` | |
| `ca_par_produit` | |
| `ca_jour_heure` | |
| `top10_pays` | classements |
| `top10_produits_ca` | |
| `top10_produits_quantite` | |
| `top10_clients` | |
| `rfm_clients` | scores RFM de chaque client |
| `rfm_segments` | synthèse par segment |
| `rfm_grille_r_f` | grille Récence × Fréquence |
| `kpi_2010_vs_2011` | comparaison des deux exercices |
| `comparaison_mensuelle_2010_2011` | |
| `croissance_pays_2010_2011` | |
| `performance_cache` | mesures sans / avec cache |

## 6. Notions Spark démontrées (section 6 du notebook)

| Notion | Ce qu'on a montré |
|---|---|
| **Partitions** | 4 partitions en local (2 sur le cluster). `repartition(8)` donne 8 partitions équilibrées. `repartition(8, "Country")` donne une partition de 922 669 lignes, car le Royaume-Uni domine : c'est le **déséquilibre de données (data skew)** |
| **`coalesce`** | Réduit le nombre de partitions **sans shuffle**. Utilisé pour écrire un seul fichier CSV par résultat |
| **`explain()`** | Lecture des plans physiques : `HashAggregate` partiel puis final, `Exchange` (= shuffle), `InMemoryTableScan` (lecture du cache) |
| **Shuffles** | Comptés par requête : 0 pour `filter`/`withColumn` (transformations étroites), 1 pour un `groupBy`, 2 pour `groupBy` + `orderBy`. Une **jointure broadcast** évite le shuffle de la grande table |
| **`spark.sql.shuffle.partitions`** | 200 partitions : 0,61 s ; 16 : 0,08 s ; 4 : 0,03 s. L'optimisation adaptative (**AQE**) ramène automatiquement 200 partitions à 1 |
| **`cache()`** | En local : 4 requêtes en 16,8 s **sans** cache, 2,7 s **avec** (×6). Sur le cluster : 35,1 s → 2,1 s (×16) |
| **Optimiseur Catalyst** | Il supprime de lui-même un dédoublonnage inutile : c'est pourquoi « clients distincts » gagne peu avec le cache |
| **Tolérance aux pannes** | Sur le cluster, le worker a cessé de répondre pendant 60 s (`Lost executor`). Spark a **relancé automatiquement** les tâches perdues et le notebook s'est terminé sans erreur |

## 7. Problèmes rencontrés et solutions

| Problème | Solution |
|---|---|
| Spark 4 exige Java 17, absent du PATH | utilisation d'un JDK 17 déjà présent sur le PC (`JAVA_HOME`) |
| Sous Windows, Spark ne peut pas **écrire** de fichiers sans `winutils.exe` | binaires placés dans `tools/hadoop/bin`, et `HADOOP_HOME` réglé automatiquement par `spark_session.py` |
| Sous Windows avec Python 3.9, les « workers Python » de PySpark plantent | aucune UDF Python ni `createDataFrame(liste)` : uniquement des fonctions natives Spark, qui sont aussi plus rapides |
| Timestamps Parquet en nanosecondes, illisibles par Spark | conversion en microsecondes dans `00_convert.py` |
| Port 8080 déjà pris (Oracle XE) | interface du master Spark déplacée sur le port 8090 |
| Spark 4 en mode ANSI : une division par zéro lève une erreur | `F.when(... > 0, ...)` pour les pays sans CA en 2010 |
| Mise en veille du PC pendant l'exécution | Spark est suspendu puis reprend ; les résultats ne changent pas |

## 8. Limites

- Les données s'arrêtent au 09/12/2011 : décembre 2011 est incomplet et exclu des comparaisons.
- Pas de coûts ni de marges : on mesure le **chiffre d'affaires**, pas la rentabilité.
- Les annulations partielles (quantité différente) ne sont pas rapprochées de leur vente d'origine.
- Le « cluster » tourne sur un seul PC (1 worker) : il montre l'architecture distribuée, mais pas un vrai gain de
  vitesse. Sur cette machine, le mode local est plus rapide.
