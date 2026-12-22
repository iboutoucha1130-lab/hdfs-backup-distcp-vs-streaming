#!/bin/bash
set -e
export PROD=hdfs://nn-prod:8020

echo "=== 1. Test C.2 : Sauvegarde complete compressee (Gzip, 4 flux) ==="
{ time python3 -u /tp/scripts/backup_flux.py full 4 --compress ; } 2>&1 | tee /tp/preuves/flux_full_gz.log

echo "=== 2. Simulation delta sur PROD (ajout + modification) ==="
echo "[INFO] 2026-12-13 Evenement delta pour test sauvegarde differentielle" > /tmp/delta_flux_20261213.log
hdfs dfs -put -f /tmp/delta_flux_20261213.log $PROD/data/logs/hdfs/delta_flux_20261213.log
hdfs dfs -appendToFile /tmp/delta_flux_20261213.log $PROD/data/logs/hdfs/README.md

echo "=== 3. Test C.3 : Sauvegarde differentielle par flux (Q15) ==="
{ time python3 -u /tp/scripts/backup_flux.py diff 4 ; } 2>&1 | tee /tp/preuves/flux_diff.log

echo "=== 4. Empreintes de reference v3 (3865 fichiers, 30 checksums) ==="
hdfs dfs -ls -R $PROD/data/logs | awk '/^-/ {print $8}' > /tp/preuves/liste_fichiers_prod_v3.txt
head -n 30 /tp/preuves/liste_fichiers_prod_v3.txt | xargs hdfs dfs -checksum > /tp/preuves/checksums_ref_v3.txt
wc -l /tp/preuves/liste_fichiers_prod_v3.txt /tp/preuves/checksums_ref_v3.txt

echo "=== 5. Empreinte disque globale dans /stockage ==="
du -sh /stockage/*