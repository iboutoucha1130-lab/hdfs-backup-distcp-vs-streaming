#!/bin/bash
export PROD=hdfs://nn-prod:8020
export BKP=hdfs://nn-bkp:8020

echo "=== 1. Nettoyage du residu delta_jour.log sur PROD et BKP ==="
hdfs dfs -rm -f $PROD/data/logs/hdfs/delta_jour.log $BKP/backup/logs/hdfs/delta_jour.log

echo "=== 2. Ajout d'un nouveau fichier + modification d'un fichier existant ==="
echo "[INFO] 2026-12-12 Nouvel evenement de production (test Q14)" > /tmp/delta_jour_20261212.log
hdfs dfs -put -f /tmp/delta_jour_20261212.log $PROD/data/logs/hdfs/delta_jour_20261212.log

echo "[APPEND] 2026-12-12 Mise a jour du journal README" > /tmp/append_readme.txt
hdfs dfs -appendToFile /tmp/append_readme.txt $PROD/data/logs/hdfs/README.md

echo "=== 3. Relance DistCp incremental (-update) ==="
{ time hadoop distcp \
  -Dmapreduce.map.memory.mb=512 -Dmapreduce.map.java.opts=-Xmx384m \
  -Dyarn.app.mapreduce.am.resource.mb=512 -Dyarn.app.mapreduce.am.command-opts=-Xmx384m \
  -update -p -m 4 $PROD/data/logs $BKP/backup/logs ; } 2>&1 | tee /tp/preuves/distcp_inc_1_clean.log

echo "=== 4. Compteurs Q14 et reference v2 (30 checksums) ==="
grep -E "Files Copied=|Bytes Copied=|Files Skipped=|Bytes Skipped=|DIR_COPY=|real|completed" /tp/preuves/distcp_inc_1_clean.log
hdfs dfs -ls -R $PROD/data/logs | awk '/^-/ {print $8}' > /tp/preuves/liste_fichiers_prod_v2.txt
head -n 30 /tp/preuves/liste_fichiers_prod_v2.txt | xargs hdfs dfs -checksum > /tp/preuves/checksums_ref_v2.txt
wc -l /tp/preuves/liste_fichiers_prod_v2.txt /tp/preuves/checksums_ref_v2.txt