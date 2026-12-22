#!/bin/bash
# 00 - Tests DistCp : validation du circuit et du parallélisme (4 maps)
PROD=hdfs://nn-prod:8020
BKP=hdfs://nn-bkp:8020
LOG_DIR=/tp/preuves
mkdir -p $LOG_DIR

# Réglages mémoire validés par l'encadrant
AM_MB=1024
AM_XMX=768m
MAP_MB=512
MAP_XMX=384m

echo "== Nettoyage de la destination de test =="
hdfs dfs -rm -r -skipTrash $BKP/backup_test 2>/dev/null
hdfs dfs -mkdir -p $BKP/backup_test

# ============================================================
# TEST A : Petit dossier (validation du circuit)
# ============================================================
echo "== TEST A : application_1472621869829_0081 =="
SRC_A=$PROD/data/logs/spark/application_1472621869829_0081
DST_A=$BKP/backup_test/testA
LOG_A=$LOG_DIR/testA.log

hdfs dfs -ls $SRC_A

{ time hadoop distcp \
  -Dyarn.app.mapreduce.am.resource.mb=$AM_MB \
  -Dyarn.app.mapreduce.am.command-opts=-Xmx$AM_XMX \
  -Dmapreduce.map.memory.mb=$MAP_MB \
  -Dmapreduce.map.java.opts=-Xmx$MAP_XMX \
  -update -p -m 4 $SRC_A $DST_A ; } > $LOG_A 2>&1

echo "== Résultats Test A =="
grep -E "Launched (map|reduce)|COPY|SKIP|FAIL|BYTESCOPIED|BYTESEXPECTED|real|completed successfully" $LOG_A
hdfs dfs -ls $DST_A

# Vérification checksum (sur le premier fichier trouvé)
FIRST_FILE=$(hdfs dfs -ls $SRC_A | awk 'NR>1 {print $8; exit}')
if [ -n "$FIRST_FILE" ]; then
    FNAME=$(basename $FIRST_FILE)
    echo "== Checksums pour $FNAME =="
    hdfs dfs -checksum $SRC_A/$FNAME
    hdfs dfs -checksum $DST_A/$FNAME
fi

# ============================================================
# TEST B : Dossier ~400 Mo (validation du parallélisme 4 maps)
# ============================================================
echo "== TEST B : application_1485248649253_0132 =="
SRC_B=$PROD/data/logs/spark/application_1485248649253_0132
DST_B=$BKP/backup_test/testB
LOG_B=$LOG_DIR/testB.log

hdfs dfs -ls $SRC_B | head -5

{ time hadoop distcp \
  -Dyarn.app.mapreduce.am.resource.mb=$AM_MB \
  -Dyarn.app.mapreduce.am.command-opts=-Xmx$AM_XMX \
  -Dmapreduce.map.memory.mb=$MAP_MB \
  -Dmapreduce.map.java.opts=-Xmx$MAP_XMX \
  -update -p -m 4 $SRC_B $DST_B ; } > $LOG_B 2>&1

echo "== Résultats Test B =="
grep -E "Launched (map|reduce)|COPY|SKIP|FAIL|BYTESCOPIED|BYTESEXPECTED|real|completed successfully" $LOG_B
hdfs dfs -count -h $SRC_B $DST_B

echo "== Nettoyage final =="
hdfs dfs -rm -r -skipTrash $BKP/backup_test
echo "Tests terminés. Vérifiez l'UI YARN (localhost:8088) pour voir les 5 conteneurs RUNNING (1 AM + 4 maps) pendant le Test B."