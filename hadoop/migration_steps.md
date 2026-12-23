\# HDFS to Databricks migration



The Land Registry 2024 file plays the part of an old Hadoop archive.



Start HDFS (one namenode, one datanode):

docker compose up -d



Load the file into HDFS:

docker cp pp-2024.csv hadoop-namenode-1:/tmp/pp-2024.csv

docker compose exec namenode hdfs dfs -mkdir -p /archive/land\_registry/year=2024

docker compose exec namenode hdfs dfs -put -f /tmp/pp-2024.csv /archive/land\_registry/year=2024/



Export it again:

docker compose exec namenode hdfs dfs -get /archive/land\_registry/year=2024/pp-2024.csv /tmp/export.csv

docker cp hadoop-namenode-1:/tmp/export.csv data/migration/pp-2024.csv



Checks:

\- SHA-256 of the original and the exported file match

\- 932,974 rows and a price total of 373,791,414,867 in both HDFS and Databricks

\- every transaction id is unique



The file was uploaded to the volume raw/land\_registry\_archive/year=2024 and loaded

by databricks/migrate\_land\_registry\_ucr.ipynb into bronze\_land\_registry\_archive.

