FROM apache/airflow:2.7.1-python3.10

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir "apache-airflow==2.7.1" -r /tmp/requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.7.1/constraints-3.10.txt"

# Named volumes наследуют владельца этих каталогов при первом создании
RUN mkdir -p /opt/airflow/data /opt/airflow/logs
