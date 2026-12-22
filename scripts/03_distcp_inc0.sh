#!/bin/bash
export PROD=hdfs://nn-prod:8020
export BKP=hdfs://nn-bkp:8020
{ time hadoop distcp \
  -Dmapreduce.map.memory.mb=512 -Dmapreduce.map.java.opts=-Xmx384m \
  -Dyarn.app.mapreduce.am.resource.mb=512 -Dyarn.app.mapreduce.am.command-opts=-Xmx384m \
  -update -p -m 4 $PROD/data/logs $BKP/backup/logs ; } 2>&1 | tee /tp/preuves/distcp_inc_0.log
echo "=== Resultats DistCp Incremental a vide ==="
grep -E "COPY=|SKIP=|BYTESCOPIED=|real|completed" /tp/preuves/distcp_inc_0.log