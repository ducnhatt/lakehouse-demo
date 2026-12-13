FROM apache/spark:3.5.8-scala2.12-java17-python3-r-ubuntu

USER root

ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.10.0/iceberg-spark-runtime-3.5_2.12-1.10.0.jar /opt/spark/jars/

ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.10.0/iceberg-aws-bundle-1.10.0.jar /opt/spark/jars/

ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.11/postgresql-42.7.11.jar /opt/spark/jars/

RUN chmod 644 \
    /opt/spark/jars/iceberg-spark-runtime-3.5_2.12-1.10.0.jar \
    /opt/spark/jars/iceberg-aws-bundle-1.10.0.jar \
    /opt/spark/jars/postgresql-42.7.11.jar

COPY --chmod=644 start-thrift.py /opt/spark/start-thrift.py

USER spark