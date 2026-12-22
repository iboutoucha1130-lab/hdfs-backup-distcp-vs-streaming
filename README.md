# Benchmark de sauvegarde HDFS : DistCp vs Streaming WebHDFS (Apache Hadoop 3)

## Presentation du projet

Ce depot presente une etude comparative experimentale entre deux strategies de sauvegarde et de reprise apres sinistre sur **Apache Hadoop 3** :

1. **Replication inter-clusters native (`DistCp`)** executee via MapReduce/YARN vers un second cluster HDFS (`BKP`).
2. **Sauvegarde par flux continu vers un stockage externe (`WebHDFS`)**, mise en oeuvre en Python (`backup_flux.py` / `restore_flux.py`) avec compression Gzip a la volee et catalogue versionne (`catalog.json`), en s'inspirant des travaux de Faria et al. (CLOSER 2018) bases sur le plugin Bacula `bpipe`.

L'objectif est de demontrer que la replication native HDFS (facteur 2 en laboratoire, 3 en production) assure la tolerance aux pannes materielles, mais ne protege pas contre les erreurs logiques (telles qu'une suppression accidentelle `hdfs dfs -rm -r -skipTrash`), les corruptions applicatives ou la perte physique d'un site.

---

## Architecture et environnement de test

Le banc d'essai repose sur **9 conteneurs Docker Compose** deployes sur un hote unique :

- **Cluster `PROD`** : NameNode (`nn-prod`) et DataNodes de production hebergeant le corpus source (`hdfs://nn-prod:8020/data/logs`).
- **Cluster `BKP`** : second cluster HDFS cible pour la replication `DistCp` (`hdfs://nn-bkp:8020/backup/logs`), configure avec un facteur de replication `R=2`.
- **Orchestrateur `YARN`** : partage pour l'execution des jobs MapReduce `DistCp` (calibre a 1 536 Mo).
- **Noeud `admin`** : point d'execution des scripts d'administration et du moteur Python, relie au volume externe `/stockage` monte sur l'hote Windows (`D:\bigdata\distcp\stockage`).

### Corpus de donnees

Les tests portent sur un jeu de donnees **Loghub** heterogene d'environ **6,26 Go** logiques (**6 718 709 978 octets**), compose de **3 863 a 3 865 fichiers** selon l'etat (fichiers journaux HDFS volumineux et **3 852 petits fichiers Spark**).

### Structure du depot

```text
hdfs-backup-distcp-vs-streaming/
├── docker-compose.yml
├── .gitignore
├── README.md
├── screenshots/
│   ├── 01_bkp_distcp_verification.png
│   ├── 02_stockage_externe.png
│   ├── 03_prod_apres_restauration.png
│   └── 04_verification_checksums_fc.png
└── scripts/
    ├── 00_distcp_full.sh
    ├── 01_distcp_full.sh
    ├── 02_checksums.sh
    ├── 03_distcp_inc0.sh
    ├── 04_distcp_inc1.sh
    ├── 04b_distcp_inc1_clean.sh
    ├── 05_flux_gz_et_diff.sh
    ├── 06_sinistre_et_restore_distcp.sh
    ├── 06b_restore_distcp_only.sh
    ├── 07_sinistre_et_restore_flux.sh
    ├── backup_flux.py
    ├── restore_flux.py
    └── install_python3.sh
