#!/bin/bash
export PROD=hdfs://nn-prod:8020
export BKP=hdfs://nn-bkp:8020
echo "=== Compteurs DistCp Full ==="
grep -E "COPY=|BYTESCOPIED=|SKIP=" /tp/preuves/distcp_full.log
echo "=== Liste et Checksums de reference ==="
hdfs dfs -ls -R $PROD/data/logs | awk '/^-/ {print $8}' > /tp/preuves/liste_fichiers_prod.txt
head -n 20 /tp/preuves/liste_fichiers_prod.txt | xargs hdfs dfs -checksum > /tp/preuves/checksums_ref.txt
wc -l /tp/preuves/liste_fichiers_prod.txt /tp/preuves/checksums_ref.txt
head -n 5 /tp/preuves/checksums_ref.txt