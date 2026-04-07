FROM apache/spark:3.4.1

USER root

RUN pip install --no-cache-dir \
    pandas \
    pyarrow \
    pymongo \
    python-dotenv \
    delta-spark==2.4.0

WORKDIR /opt/spark/app
COPY spark_job.py .
RUN chmod -R 777 /opt/spark/app

CMD ["/opt/spark/bin/spark-submit", \
     "--master", "local[*]", \
     "--packages", \
     "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1,io.delta:delta-core_2.12:2.4.0", \
     "--conf", "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension", \
     "--conf", "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog", \
     "spark_job.py"]