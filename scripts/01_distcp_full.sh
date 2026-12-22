#!/bin/bash
# 01 - DistCp : sauvegarde complète PROD -> BKP (4 maps, 512 Mo par map)
PROD=hdfs://nn-prod:8020
BKP=hdfs://nn-bkp:8020
LOG_DIR=/tp/preuves
LOG=$LOG_DIR/distcp_full.log
mkdir -p $LOG_DIR

# Réglages mémoire validés par l'encadrant
AM_MB=512
AM_XMX=384m
MAP_MB=512
MAP_XMX=384m

echo "== Vérifications =="
hdfs dfsadmin -fs $PROD -safemode get
hdfs dfsadmin -fs $BKP -safemode get
yarn node -list 2>/dev/null | grep -E "Total Nodes|RUNNING" || { echo "NodeManager absent, arrêt"; exit 1; }
hdfs dfs -count -h $PROD/data/logs

echo "== Nettoyage =="
for app in $(yarn application -list 2>/dev/null | grep -E "ACCEPTED|RUNNING" | awk '{print $1}'); do
  yarn application -kill $app
done
hdfs dfs -rm -r -skipTrash $BKP/backup/logs 2>/dev/null
hdfs dfs -mkdir -p $BKP/backup

echo "== DistCp complet =="
date +%T > $LOG_DIR/distcp_full.debut
{ time hadoop distcp \
  -Dyarn.app.mapreduce.am.resource.mb=$AM_MB \
  -Dyarn.app.mapreduce.am.command-opts=-Xmx$AM_XMX \
  -Dmapreduce.map.memory.mb=$MAP_MB \
  -Dmapreduce.map.java.opts=-Xmx$MAP_XMX \
  -update -p -m 4 $PROD/data/logs $BKP/backup/logs ; } > $LOG 2>&1
date +%T > $LOG_DIR/distcp_full.fin

echo "== Résultats =="
grep -E "Launched (map|reduce)|Number of paths|COPY|SKIP|FAIL|BYTESCOPIED|BYTESEXPECTED|Map input|Map output|real|completed successfully" $LOG
hdfs dfs -count -h $PROD/data/logs $BKP/backup/logs
hdfs dfs -du -s -h $PROD/data/logs $BKP/backup/logs