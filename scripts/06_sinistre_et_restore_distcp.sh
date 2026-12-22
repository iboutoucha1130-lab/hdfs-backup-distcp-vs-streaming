#!/bin/bash
set -e
export PROD=hdfs://nn-prod:8020
export BKP=hdfs://nn-bkp:8020

echo "=== 1. Simulation de sinistre sur PROD (suppression totale sans corbeille) ==="
hdfs dfs -rm -r -skipTrash $PROD/data/logs
hdfs dfs -ls $PROD/data || echo "CONFIRME : /data/logs supprime de PROD"

echo "=== 2. Restauration Methode 1 : DistCp depuis BKP vers PROD (Q16/Q17) ==="
{ time hadoop distcp \
  -Dmapreduce.map.memory.mb=512 -Dmapreduce.map.java.opts=-Xmx384m \
  -Dyarn.app.mapreduce.am.resource.mb=512 -Dyarn.app.mapreduce.am.command-opts=-Xmx384m \
  -p -m 4 $BKP/backup/logs $PROD/data/logs ; } 2>&1 | tee /tp/preuves/restore_distcp.log

echo "=== 3. Compteurs restauration DistCp ==="
grep -E "Files Copied=|Bytes Copied=|DIR_COPY=|real|completed" /tp/preuves/restore_distcp.log

echo "=== 4. Audit d'integrite post-restauration DistCp (vs checksums_ref_v2.txt) ==="
hdfs dfs -ls -R $PROD/data/logs | awk '/^-/ {print $8}' > /tp/preuves/liste_fichiers_restored_distcp.txt
head -n 30 /tp/preuves/liste_fichiers_restored_distcp.txt | xargs hdfs dfs -checksum > /tp/preuves/checksums_restored_distcp.txt
wc -l /tp/preuves/liste_fichiers_restored_distcp.txt /tp/preuves/checksums_restored_distcp.txt

if diff -u /tp/preuves/checksums_ref_v2.txt /tp/preuves/checksums_restored_distcp.txt; then
  echo "AUDIT INTEGRITE DISTCP : 100% IDENTIQUE (30/30 CHECKSUMS VALIDES)"
else
  echo "ALERTE : DIVERGENCE DETECTEE SUR LES CHECKSUMS"
fi