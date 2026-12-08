FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

# Kafka bağlantı kütüphaneleri image'a gömülür (çalışırken internetten indirilmez)
ARG M=https://repo1.maven.org/maven2
ADD --chmod=644 ${M}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar /opt/spark/jars/
ADD --chmod=644 ${M}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar /opt/spark/jars/
ADD --chmod=644 ${M}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar /opt/spark/jars/
ADD --chmod=644 ${M}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/

WORKDIR /app
COPY job.py /app/job.py

CMD ["/bin/sh", "-c", "/opt/spark/bin/spark-submit --master ${SPARK_MASTER:-local[2]} --driver-memory ${SPARK_DRIVER_MEMORY:-1g} --conf spark.sql.shuffle.partitions=${SPARK_SHUFFLE_PARTITIONS:-4} --conf spark.ui.enabled=false /app/job.py"]