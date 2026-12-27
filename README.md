# Pipeline de pré-dépistage du diabète avec Apache Spark

Pipeline de données massives construit sur l'enquête **BRFSS 2015** du CDC (441 456 répondants) : ingestion dans HDFS, nettoyage en architecture médaillon, analyses avec Spark, modèle MLlib, notation des patients en temps réel avec Kafka et Spark Structured Streaming, et application Streamlit publiée sur Docker Hub.

Projet réalisé par **Berthold Neville** dans le cadre du cours IFM30522 « Bases de données massives avancées » (évaluation UA3, décembre 2026).

![Prévalence du diabète selon le cumul des facteurs de risque](notebooks/figures/q3_facteurs.png)

## Question d'affaires

**Qui dépister en priorité pour le diabète ?** Le pipeline répond à quatre questions :

| | Question | Réponse |
|---|---|---|
| Q1 | À partir de quel âge le risque augmente-t-il ? | Dès 40 ans : de 0,9 % (18-24 ans) à 21,9 % (70-74 ans) |
| Q2 | Quels États et régions sont les plus touchés ? | Territoires (18,3 %) et Sud (15,7 %), contre 11,0 % à l'Ouest |
| Q3 | Quel profil de facteurs concentre les cas ? | De 2,3 % sans facteur à 46,9 % avec cinq facteurs ; hypertension × 3,94 |
| Q4 | Le revenu compte-t-il, à âge égal ? | Oui : de 22,6 % à 7,4 % ; l'écart persiste à âge égal (× 1,6 à × 5,1) |

Prévalence d'ensemble : **13,0 %**. Cible prioritaire : les adultes dès 40 ans qui cumulent hypertension, cholestérol élevé ou obésité, au Sud et à faible revenu.

## Architecture

Six conteneurs Docker sur le réseau `reseau-diabete` :

| Conteneur | Rôle | Ports (Windows) |
|---|---|---|
| `diabete-master` | NameNode HDFS, ResourceManager YARN, JobHistoryServer | 9870, 8088, 19888 |
| `diabete-worker1`, `diabete-worker2` | DataNode et NodeManager (1 792 Mo et 2 cœurs YARN chacun) | — |
| `diabete-jupyter` | JupyterLab, Driver Spark | 8889 |
| `diabete-kafka` | Apache Kafka 3.8.0 en mode KRaft (un broker) | 9094 |
| `diabete-app` | Application Streamlit | 8501 |

Logiciels : Hadoop 3.3.6, Spark 3.5.3 sur YARN, Java 11, Kafka 3.8.0, Python et Streamlit.

**Données dans HDFS (`/diabete`), en Parquet :**

- **Bronze** : copie fidèle du CSV brut, sans interprétation (541 Mo de CSV → 45,9 Mo de Parquet).
- **Silver** : données typées et recodées (codes 77/99 en valeurs nulles, code 88 en 0, IMC ÷ 100), 439 624 lignes.
- **Quarantaine** : 1 832 lignes rejetées, avec leur motif (cible inconnue, IMC aberrant).
- **Gold** : tables de résultats qui répondent aux questions Q1 à Q4.

Contrôle de conservation : Silver + quarantaine = Bronze, aucune ligne perdue.

**Circuit temps réel :** formulaire Streamlit → sujet Kafka `dossiers-patients` → Spark Structured Streaming (micro-lots de 5 s, modèle appliqué) → sujet `scores-risque` → application. Un dossier est noté en 2,6 s environ. Grâce au checkpoint dans HDFS, le flux reprend après une panne sans perdre ni dupliquer de dossier.

## Principaux choix techniques

- **Cluster Docker plutôt que Databricks** : l'édition gratuite de Databricks ne permet ni les RDD ni le streaming continu.
- **Spark sur YARN plutôt que Standalone** : un seul gestionnaire de ressources tient dans les 7,6 Go disponibles.
- **Fichier brut plutôt que la version nettoyée** : il présente de vrais problèmes de qualité à traiter et contient la colonne d'État nécessaire à la jointure.
- **8 partitions de shuffle au lieu de 200** : 0,41 s au lieu de 2,49 s pour le même regroupement.
- **DataFrame plutôt que RDD** : même résultat, environ 3 fois plus rapide grâce à l'optimiseur Catalyst.
- **Régression logistique pondérée** : explicable, avec une AUC de 0,833 et un rappel de 78,1 %.

## Contenu du dépôt

```
docker-compose.yml   les 6 services du cluster
notebooks/           pipeline, dans l'ordre d'exécution
  01 à 03            Bronze, Silver et quarantaine, Gold (Q1 à Q4)
  04                 compréhension et optimisation de Spark
  05                 KPI et visualisations (figures dans notebooks/figures/)
  06                 modèle MLlib
  07_streaming       notation en temps réel (Kafka + Spark Structured Streaming)
  08_Producteur      envoi de dossiers de patients fictifs
  09_export_app      export des résultats Gold et du modèle pour l'application
app/                 application Streamlit (Dockerfile, app.py, données exportées)
docs/                documents de conception, dictionnaire de données
```

Le fichier de données BRFSS 2015 (541 Mo) n'est pas versionné. Il est disponible sur Kaggle (publication du CDC) et doit être déposé dans HDFS sous `/diabete/brut/brfss`.

## Lancer le projet

**Prérequis :** Docker Desktop (WSL2) avec au moins 8 Go de mémoire.

Démarrer le cluster, depuis le dossier du projet :

```
docker compose up -d
docker compose ps
```

Les 6 conteneurs doivent être à l'état `Up`. Interfaces :

- HDFS : http://localhost:9870
- YARN : http://localhost:8088
- JupyterLab : http://localhost:8889
- Application : http://localhost:8501

Exécuter ensuite les notebooks dans l'ordre, **un seul noyau Jupyter à la fois** (`spark.stop()` puis *Shut Down Kernel* en fin de notebook). Pour le temps réel, lancer le flux du notebook 07, puis évaluer un patient dans l'application.

Arrêter le cluster (les données HDFS et Kafka sont conservées) :

```
docker compose stop
```

## Application seule, sans cluster

L'image est publiée sur Docker Hub. En mode démonstration, l'application affiche le tableau de bord et calcule les scores avec le modèle exporté, sans Spark ni Kafka :

```
docker pull lenevsky237/diabete-app:1.0
docker run -d -p 8501:8501 --name diabete-app lenevsky237/diabete-app:1.0
```

Puis ouvrir http://localhost:8501. Pour l'arrêter : `docker rm -f diabete-app`.

## Limites

- Les prévalences ne sont pas pondérées (poids d'enquête `_LLCPWT` du CDC).
- Une seule année et des données déclaratives : les résultats montrent des associations, pas des causalités.
- Le cluster tourne sur une seule machine, avec un seul broker Kafka.
- Le modèle est un outil de priorisation ; il n'est pas validé cliniquement.
