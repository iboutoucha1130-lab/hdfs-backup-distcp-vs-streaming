#!/bin/bash
set -e
export PROD=hdfs://nn-prod:8020

echo "=== 1. Second sinistre sur PROD (suppression totale sans corbeille) ==="
hdfs dfs -rm -r -skipTrash $PROD/data/logs
hdfs dfs -ls $PROD/data || echo "CONFIRME : /data/logs supprime de PROD"

echo "=== 2. Restauration Methode 2 : Flux Python sans argument (Q16/Q17) ==="
{ time python3 -u /tp/scripts/restore_flux.py ; } 2>&1 | tee /tp/preuves/restore_flux.log

echo "=== 3. Verification du fichier delta et audit d'integrite v3 (3865 fichiers, 30 checksums) ==="
hdfs dfs -cat $PROD/data/logs/hdfs/delta_flux_20261213.log
hdfs dfs -ls -R $PROD/data/logs | awk '/^-/ {print $8}' > /tp/preuves/liste_fichiers_restored_flux.txt
head -n 30 /tp/preuves/liste_fichiers_restored_flux.txt | xargs hdfs dfs -checksum > /tp/preuves/checksums_restored_flux.txt
wc -l /tp/preuves/liste_fichiers_restored_flux.txt /tp/preuves/checksums_restored_flux.txt

if diff -u /tp/preuves/checksums_ref_v3.txt /tp/preuves/checksums_restored_flux.txt; then
  echo "AUDIT INTEGRITE FLUX PYTHON : 100% IDENTIQUE (30/30 CHECKSUMS VALIDES)"
else
  echo "ALERTE : DIVERGENCE DETECTEE SUR LES CHECKSUMS"
fi