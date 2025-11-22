import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from db_utils import execute_query


def log_task_start(message):
    logging.info(f"[START] {message}")

def log_task_end(message):
    logging.info(f"[END] {message}")

# 분석할 주식 종목 리스트 (설정으로 관리)
STOCK_SYMBOLS = ['AAPL', 'GOOGL', 'MSFT', 'AMZN', 'TSLA']

default_args = {
    'owner': 'data-team',
    'depends_on_past': False,   # 이전 실행 성공 여부에 따라 현재 dag의 실행 여부 결정(False면 이전 실행 여부 무시)
    'start_date': datetime(2024, 1, 1),    # dag를 시작할 날짜 지정(실제 실행 날짜를 의미하는 건 아님)
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5)
}

def analyze_stock_data(symbol, **context):
    """주식 종목에 대해서, 최근 30일간의 주식 데이터를 분석"""
    log_task_start(f"주식 분석 - {symbol}")

    query = """
    SELECT
        symbol,
        AVG(price) as avg_price,
        MAX(price) as max_price,
        MIN(price) as min_price,
        SUM(volume) as total_volume,
        COUNT(*) as trading_days
    FROM stock_prices
    WHERE symbol = %s
    AND trade_date >= DATE_SUB(CURDATE(), INTERVAL 30 DAY)
    GROUP BY symbol
    """

    result = execute_query(query, [symbol])

    if result:
        data = result[0]
        print(f"{symbol} 분석 결과:")
        print(f"   평균 가격: ${data[1]:.2f}")
        print(f"   최고 가격: ${data[2]:.2f}")
        print(f"   최저 가격: ${data[3]:.2f}")
        print(f"   총 거래량: {data[4]:,}")
        print(f"   거래일수: {data[5]}일")

    log_task_end(f"주식 분석 - {symbol}")
    return result

def create_stock_dag(symbol):
    """개별 주식에 대한 DAG 생성 함수"""

    dag_id = f'stock_analysis_{symbol.lower()}'

    dag = DAG(
        dag_id,
        default_args=default_args,
        description=f'{symbol} 주식 데이터 분석 DAG',
        schedule='@daily',  # dag 실행주기
        catchup=False,
        tags = ['dynamic', 'stock', 'analysis', symbol]
    )

    # 데이터 품질 체크 태스크
    def check_data_quality(**context):
        query = """
                SELECT COUNT(*) as count
                FROM stock_prices
                WHERE symbol = %s
                  AND trade_date = CURDATE() - INTERVAL 1 DAY \
                """
        result = execute_query(query, [symbol])
        logging.info(f"{symbol} 데이터 품질 체크: {result[0][0] if result else 0}건")
        return result

    data_quality_check = PythonOperator(
        task_id=f'check_data_quality_{symbol.lower()}',
        python_callable=check_data_quality,
        dag=dag
    )

    # 주식 분석 테스크
    analyze_task = PythonOperator(
        task_id=f'analyze_{symbol.lower()}',
        python_callable=analyze_stock_data,
        op_kwargs={'symbol': symbol},
        dag=dag
    )

    # 결과 저장 태스크
    def save_results(**context):
        query = """
                INSERT INTO daily_stats (symbol, summary_date, avg_price, total_volume, trade_count)
                SELECT %s, \
                       CURDATE() - INTERVAL 1 DAY, AVG (price), SUM (volume), COUNT (*)
                FROM stock_prices
                WHERE symbol = %s
                  AND trade_date = CURDATE() - INTERVAL 1 DAY
                ON DUPLICATE KEY \
                UPDATE \
                    avg_price = \
                VALUES (avg_price), total_volume = \
                VALUES (total_volume), trade_count = \
                VALUES (trade_count) \
                """
        result = execute_query(query, [symbol, symbol])
        logging.info(f"{symbol} 분석 결과 저장 완료")
        return result

    save_results = PythonOperator(
        task_id=f'save_analysis_{symbol.lower()}',
        python_callable=save_results,
        dag=dag
    )

    # 태스크 의존성 설정
    data_quality_check >> analyze_task >> save_results

    return dag

# Dynamic DAG 생성
# 각 주식 종목에 대해 별도의 DAG 생성
for symbol in STOCK_SYMBOLS:
    dag_id = f'stock_analysis_{symbol.lower()}'
    globals()[dag_id] = create_stock_dag(symbol)
