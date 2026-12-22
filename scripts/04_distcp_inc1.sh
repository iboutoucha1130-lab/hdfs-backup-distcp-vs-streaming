#!/bin/bash
export PROD=hdfs://nn-prod:8020
export BKP=hdfs://nn-bkp:8020

echo "=== 0. Archivage protege de la baseline (v1) ==="
cp -n /tp/preuves/liste_fichiers_prod.txt /tp/preuves/liste_fichiers_prod_baseline.txt
cp -n /tp/preuves/checksums_ref.txt /tp/preuves/checksums_ref_baseline.txt
wc -l /tp/preuves/liste_fichiers_prod_baseline.txt /tp/preuves/checksums_ref_baseline.txt

echo "=== 1. Simulation d'activite quotidienne sur PROD ==="
echo "[INFO] 2026-12-12 Nouvel evenement critique de production" > /tmp/delta_jour.log
hdfs dfs -put -f /tmp/delta_jour.log $PROD/data/logs/hdfs/delta_jour.log
TARGET_FILE=$(head -n 1 /tp/preuves/liste_fichiers_prod_baseline.txt)
echo "Fichier modifie par appendToFile : $TARGET_FILE"
hdfs dfs -appendToFile /tmp/delta_jour.log "$TARGET_FILE"

echo "=== 2. DistCp incremental (-update) apres modification ==="
{ time hadoop distcp \
  -Dmapreduce.map.memory.mb=512 -Dmapreduce.map.java.opts=-Xmx384m \
  -Dyarn.app.mapreduce.am.resource.mb=512 -Dyarn.app.mapreduce.am.command-opts=-Xmx384m \
  -update -p -m 4 $PROD/data/logs $BKP/backup/logs ; } 2>&1 | tee /tp/preuves/distcp_inc_1.log

echo "=== 3. Compteurs et generation des references v2 (post-delta) ==="
grep -E "Files Copied=|Bytes Copied=|Files Skipped=|Bytes Skipped=|DIR_COPY=|real|completed" /tp/preuves/distcp_inc_1.log
hdfs dfs -ls -R $PROD/data/logs | awk '/^-/ {print $8}' > /tp/preuves/liste_fichiers_prod_v2.txt
head -n 20 /tp/preuves/liste_fichiers_prod_v2.txt | xargs hdfs dfs -checksum > /tp/preuves/checksums_ref_v2.txt
wc -l /tp/preuves/liste_fichiers_prod_v2.txt /tp/preuves/checksums_ref_v2.txt

echo "=== 4. Verification des differences d'empreintes (v1 vs v2) ==="
diff -u /tp/preuves/checksums_ref_baseline.txt /tp/preuves/checksums_ref_v2.txt || true