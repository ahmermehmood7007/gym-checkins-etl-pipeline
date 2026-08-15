from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd


def extract_data(**kwargs):
    df = pd.read_csv('/opt/airflow/data/gym_checkins.csv')
    print("Extracted rows:", len(df))
    print(df.head())
    return df.to_json()


def transform_data(**kwargs):
    ti = kwargs['ti']
    json_data = ti.xcom_pull(task_ids='extract_task')
    df = pd.read_json(json_data)

    df['member_name'] = df['member_name'].fillna('Unknown')
    df = df.drop_duplicates()

    df = df[(df['duration_minutes'] >= 0) | (df['duration_minutes'].isna())]
    avg_duration = df['duration_minutes'].mean()
    df['duration_minutes'] = df['duration_minutes'].fillna(avg_duration)

    def get_intensity(duration):
        if duration < 40:
            return 'Low'
        elif duration <= 70:
            return 'Medium'
        else:
            return 'High'

    df['intensity_level'] = df['duration_minutes'].apply(get_intensity)

    branch_summary = df.groupby('branch').agg(
        total_checkins=('checkin_id', 'count'),
        avg_duration=('duration_minutes', 'mean')
    ).reset_index()

    print("Cleaned rows:", len(df))
    print(branch_summary)

    ti.xcom_push(key='clean_data', value=df.to_json())
    ti.xcom_push(key='summary_data', value=branch_summary.to_json())


def load_data(**kwargs):
    from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

    ti = kwargs['ti']
    clean_json = ti.xcom_pull(task_ids='transform_task', key='clean_data')
    summary_json = ti.xcom_pull(task_ids='transform_task', key='summary_data')

    df_clean = pd.read_json(clean_json)
    df_summary = pd.read_json(summary_json)

    hook = SnowflakeHook(snowflake_conn_id='Snowflake_Connection')
    conn = hook.get_conn()
    cursor = conn.cursor()

    for _, row in df_clean.iterrows():
        cursor.execute(
            """INSERT INTO MY_LEARNING_DB.MY_SCHEMA.gym_checkins_clean
               (checkin_id, member_name, branch, workout_type, duration_minutes, trainer_assigned, checkin_date, intensity_level)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
            (row['checkin_id'], row['member_name'], row['branch'], row['workout_type'],
             row['duration_minutes'], row['trainer_assigned'], row['checkin_date'], row['intensity_level'])
        )

    for _, row in df_summary.iterrows():
        cursor.execute(
            """INSERT INTO MY_LEARNING_DB.MY_SCHEMA.branch_summary
               (branch, total_checkins, avg_duration)
               VALUES (%s, %s, %s)""",
            (row['branch'], row['total_checkins'], row['avg_duration'])
        )

    conn.commit()
    cursor.close()
    print(f"Loaded {len(df_clean)} rows into gym_checkins_clean")
    print(f"Loaded {len(df_summary)} rows into branch_summary")


with DAG(
    dag_id='gym_pipeline_dag',
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
) as dag:

    extract_task = PythonOperator(
        task_id='extract_task',
        python_callable=extract_data,
    )

    transform_task = PythonOperator(
        task_id='transform_task',
        python_callable=transform_data,
    )

    load_task = PythonOperator(
        task_id='load_task',
        python_callable=load_data,
    )

    extract_task >> transform_task >> load_task