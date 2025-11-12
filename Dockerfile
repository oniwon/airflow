FROM apache/airflow:2.7.2-python3.8

USER airflow
RUN pip install --no-cache-dir pymysql

# 기본 Airflow는 ㅡMysql에 대한 연결 기능 X
