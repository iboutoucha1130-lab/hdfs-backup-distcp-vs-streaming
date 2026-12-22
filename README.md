# Benchmark de sauvegarde HDFS : DistCp vs Streaming WebHDFS (Apache Hadoop 3)

## Présentation du projet

Ce dépôt présente une étude comparative expérimentale entre deux stratégies de sauvegarde et de reprise après sinistre sur **Apache Hadoop 3** :

1. **Réplication inter-clusters native (`DistCp`)** exécutée via MapReduce/YARN vers un second cluster HDFS (`BKP`).
2. **Sauvegarde par flux continu vers un stockage externe (`WebHDFS`)**, implémentée en Python (`backup_flux.py` et `restore_flux.py`) avec compression Gzip à la volée et catalogue versionné (`catalog.json`), en s'inspirant des travaux de Faria et al. (CLOSER 2018) basés sur le plugin Bacula `bpipe`.

L'objectif est de montrer que la réplication native HDFS (facteur 2 en laboratoire, 3 en production) assure la tolérance aux pannes matérielles, mais ne protège pas contre les erreurs logiques (telles qu'une suppression accidentelle `hdfs dfs -rm -r -skipTrash`), les corruptions applicatives ou la perte physique d'un site.

---

## Architecture et environnement de test

Le banc d'essai repose sur **9 conteneurs Docker Compose** déployés sur un hôte unique :

- **Cluster `PROD`** : NameNode (`nn-prod`) et DataNodes de production hébergeant le corpus source (`hdfs://nn-prod:8020/data/logs`).
- **Cluster `BKP`** : second cluster HDFS cible pour la réplication `DistCp` (`hdfs://nn-bkp:8020/backup/logs`), configuré avec un facteur de réplication `R=2`.
- **Orchestrateur `YARN`** : partagé pour l'exécution des jobs MapReduce `DistCp` (calibré à 1 536 Mo).
- **Nœud `admin`** : point d'exécution des scripts d'administration et du moteur Python, relié au volume externe `/stockage` monté sur l'hôte Windows (`D:\bigdata\distcp\stockage`).

### Corpus de données

Les tests portent sur un jeu de données **Loghub** hétérogène d'environ **6,26 Go** logiques (**6 718 709 978 octets**), composé de **3 863 à 3 865 fichiers** selon l'état (fichiers journaux HDFS volumineux et **3 852 petits fichiers Spark**).

### Structure du dépôt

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
```

*Note : le répertoire `stockage/` ainsi que les données brutes et fichiers journaux volumineux sont exclus du dépôt via `.gitignore`.*

---

## Méthodes comparées

### 1. Réplication inter-clusters via DistCp

Commande de référence :

```bash
hadoop distcp -update -p -m 4 hdfs://nn-prod:8020/data/logs hdfs://nn-bkp:8020/backup/logs
```

- Exécution distribuée via YARN/MapReduce (conteneurs JVM plafonnés à `-Xmx384m`).
- Conservation des attributs HDFS (`-p`) et contrôle d'intégrité natif CRC32C.
- Double écriture sur `BKP` (`R=2`) et écrasement en place (`-update`) sans historique multi-versions (hors mécanisme explicite de *HDFS Snapshots*).

### 2. Sauvegarde par flux continu (WebHDFS + Python)

Implémentation : `scripts/backup_flux.py` et `scripts/restore_flux.py`.

- **Inventaire unique** : une seule commande `hdfs dfs -ls -R` (JVM plafonnée à `-Xmx256m`) pour collecter chemins, tailles, horodatages (`mtime`) et droits POSIX.
- **Streaming HTTP sans fichier tampon (`zero-staging`)** : lecture via l'API REST WebHDFS (`http://nn-prod:9870/webhdfs/v1<chemin>?op=OPEN`) avec suivi automatique de la redirection HTTP `307` vers le DataNode (`:9864`), par tampons de **64 Ko**. Repli automatique sur `hdfs dfs -cat` en cas d'erreur HTTP.
- **Parallélisme léger** : `ThreadPoolExecutor` (4 threads), sans allocation de conteneurs YARN.
- **Compression à la volée** : option `--compress` (Gzip `compresslevel=6`) appliquée directement sur le flux avant écriture.
- **Catalogue versionné** : création d'un dossier horodaté par exécution et mise à jour de `catalog.json` (index des versions, métadonnées et historique des jobs) ainsi que de `derniere_sauvegarde.txt`.
- **Restauration indépendante de YARN** : rejeu chronologique des sauvegardes (`full` puis `diff`), décompression Gzip à la volée et réinjection directe via WebHDFS.

---

## Résultats expérimentaux

| Indicateur | DistCp (`-update -p -m 4`, `R=2`) | Flux Python brut (WebHDFS) | Flux Python Gzip (WebHDFS) |
| :--- | :--- | :--- | :--- |
| Durée sauvegarde complète (Full) | 56 min 30 s (1,89 MiB/s) | 5 min 08 s (20,81 MiB/s) | 2 min 11 s (~48,9 MiB/s brut) |
| Espace disque occupé | 12,5 Go (`BKP`, `R=2`) | 6,26 Go (`/stockage`) | 358,95 MiB (~369 Mo sur disque, -94,4 %) |
| Sauvegarde différentielle / incrémentale | 2 min 50,45 s | 3,55 s (+2 fichiers) | - |
| Coût fixe à vide (`inc_0`, 0 copie) | 2 min 55 s | - | - |
| Restauration complète (RTO) | 35 min 35 s | 7 min 41 s (sans YARN) | - |
| Historique multi-versions (RPO) | Non (`-update` sur place) | Oui (`catalog.json`) | Oui (`catalog.json`) |
| Charge YARN sur `PROD` | Oui (conteneurs MapReduce) | Aucune | Aucune |
| Vérification d'intégrité | CRC32C natif HDFS | 30/30 checksums MD5/CRC32C OK | Conforme |

*Note : la durée `7 min 41 s` mesure le transfert pur de restauration (environ `8 min 09 s` au total avec l'inventaire initial).*

---

## Preuves d'exécution et vérifications

### 1. État de la sauvegarde DistCp sur le cluster `BKP`

Vérification du nombre de fichiers, de l'espace consommé sur `BKP` et de la présence du fichier delta après réplication incrémentale `DistCp` :

```bash
docker compose exec admin bash -c "hdfs dfs -count -h hdfs://nn-bkp:8020/backup/logs && hdfs dfs -du -s -h hdfs://nn-bkp:8020/backup/logs && hdfs dfs -ls hdfs://nn-bkp:8020/backup/logs/hdfs/ | grep delta"
```

![Vérification du cluster BKP après DistCp](screenshots/01_bkp_distcp_verification.png)

### 2. Volume externe `/stockage` (méthode par flux Python)

Contenu du support de stockage externe monté sur l'hôte (`D:\bigdata\distcp\stockage`). Il regroupe les trois sauvegardes horodatées (`full_20261213_080028`, `full_gz_20261213_080737` et `diff_20261213_080955`), le catalogue d'indexation `catalog.json` et le résumé `derniere_sauvegarde.txt` :

![Contenu du dossier externe stockage](screenshots/02_stockage_externe.png)

### 3. État du cluster `PROD` après simulation de sinistre et restauration par flux

Vérification du nombre de fichiers et du volume restauré sur `PROD` après suppression complète (`-skipTrash`) et exécution de `restore_flux.py` :

```bash
docker compose exec admin bash -c "hdfs dfs -count hdfs://nn-prod:8020/data/logs && hdfs dfs -du -s -h hdfs://nn-prod:8020/data/logs"
```

![Vérification de PROD après restauration par flux](screenshots/03_prod_apres_restauration.png)

### 4. Contrôle d'intégrité bit-à-bit des empreintes

Comparaison des fichiers d'empreintes de référence (`checksums_ref_v3.txt`) et après restauration par flux (`checksums_restored_flux.txt`) :

```cmd
cmd /c fc D:\bigdata\distcp\preuves\checksums_ref_v3.txt D:\bigdata\distcp\preuves\checksums_restored_flux.txt
```

![Comparaison des fichiers checksums via fc](screenshots/04_verification_checksums_fc.png)

---

## Limites du banc de test et mise en perspective industrielle

### Biais de laboratoire vs littérature

Les mesures locales ont été réalisées sur une machine unique (**8 Go de RAM**, WSL 2 plafonné à **3,754 GiB**, un seul disque `D:` hébergeant le disque virtuel `ext4.vhdx` et le volume NTFS). Le facteur **x11** observé en mode brut est donc amplifié par :

- la contention disque entre les lectures `PROD`, YARN et les doubles écritures `BKP` sur `ext4.vhdx` ;
- l'amplification d'écriture HDFS (`12,5 Go` en `R=2` contre `6,26 Go` en copie unique) et les appels RPC associés aux 3 852 petits fichiers Spark ;
- le surcoût fixe d'initialisation YARN (~2 min 55 s) et la mémoire limitée des JVM (`-Xmx384m`).

Sur un matériel mieux dimensionné (32 Go de RAM, deux SSD dédiés, VM VirtualBox de 4 Go, corpus de 52 Go *Bolsa Família*), **Faria et al. (2018)** observent un gain structurel du même sens mais d'un ordre de grandeur plus modéré : **67,97 MB/s** via Bacula `bpipe` contre **33,55 MB/s** via `DistCp` (environ **x2**, soit 51 % plus rapide, 75 % d'espace disque en moins et une restauration 19 % plus rapide).

### Passage à l'échelle et production réelle

| Critère | Laboratoire (1 PC) | Production réelle (multi-nœuds) |
| :--- | :--- | :--- |
| Avantage vitesse | Flux Python (pas de contention disque ni surcoût YARN) | DistCp (parallélisme multi-nœuds ; un nœud passerelle unique sature) |
| Stockage et TCO | 12,5 Go (`R=2`) vs 6,26 Go brut / 358,95 MiB Gzip | 18,9 Go pour 6,3 Go (`R=3`) : coût d'un 2e cluster complet vs NAS RAID, bandes LTO ou objet S3 |
| Gouvernance et outils | Prototype Python + `catalog.json` | Solution industrielle type Bacula (`Director`, `Storage Daemon`, `Catalog` SQL) |

### Architecture cible recommandée (règle 3-2-1)

Les deux approches sont complémentaires. En environnement d'entreprise, une stratégie résiliente combine :

1. **Haute disponibilité locale** : réplication HDFS native (`R=3`) pour la tolérance aux pannes matérielles.
2. **Réplication chaude** : `distcp -diff` couplé aux *HDFS Snapshots* vers un second cluster distant pour les données critiques exigeant un basculement rapide.
3. **Sauvegarde externe immuable et versionnée** : flux externalisés (ordonnanceur industriel type Bacula) compressés et chiffrés vers un stockage redondant (RAID, bandes LTO ou stockage objet S3 avec *Object Lock*) afin de couvrir les erreurs humaines, rançongiciels et pertes de site.

---

## Utilisation des scripts

```bash
# Exécution des sauvegardes par flux (compression Gzip + différentielle)
docker compose exec admin bash /scripts/05_flux_gz_et_diff.sh

# Ou appel direct du moteur Python
docker compose exec admin python3 -u /scripts/backup_flux.py full 4
docker compose exec admin python3 -u /scripts/backup_flux.py full 4 --compress
docker compose exec admin python3 -u /scripts/backup_flux.py diff 4

# Restauration complète depuis le catalogue
docker compose exec admin python3 -u /scripts/restore_flux.py
```

*Adapter le chemin de montage des scripts (`/scripts/` ou `/tp/scripts/`) selon votre configuration `docker-compose.yml`.*

---

## Référence bibliographique

Faria, H., Hagstrom, R., Reis, M., G. S. Costa, B., Ribeiro, E., Holanda, M., Barreto, P., & Araújo, A. (2018). *A Hadoop Open Source Backup Software Solution*. Proceedings of the 8th International Conference on Cloud Computing and Services Science (CLOSER 2018), pp. 651-657. SCITEPRESS. DOI : `10.5220/0008069206510657`.

---

## Auteur

Ismail Boutoucha (`iboutoucha1130-lab`)
