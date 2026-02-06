FROM apache/airflow:2.7.1-python3.9

USER root

# 1. Java Install
RUN apt-get update && \
    apt-get install -y default-jdk procps && \
    apt-get clean

# 2. Java Path Set
ENV JAVA_HOME=/usr/lib/jvm/default-java

USER airflow

# 3. FIX: Constraints ke saath install kar rahe hain taaki Airflow corrupt na ho
RUN pip install "apache-airflow-providers-apache-spark" "mysql-connector-python" "pyspark" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.7.1/constraints-3.9.txt"