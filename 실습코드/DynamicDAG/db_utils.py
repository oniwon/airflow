import pymysql
import logging

def get_mysql_connection():
    return pymysql.connect(
        host='mysql',
        user='airflow',
        password='airflow',
        database='airflow',
        port=3306,
        charset='utf8mb4'
    )

def execute_query(query, params=None):
    """쿼리 실행하고 결과 반환"""
    connection = None
    try:
        connection = get_mysql_connection()
        with connection.cursor() as cursor:
            if params:
                cursor.execute(query, params)
            else:
                cursor.execute(query)
            result = cursor.fetchall()
            connection.commit()
            return result
    except Exception as e:
        logging.error(f"DB 오류: {str(e)}")
        raise
    finally:
        if connection:
            connection.close()