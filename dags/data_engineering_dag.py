from datetime import datetime
from io import BytesIO

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import dag, task

_POSTGRES_CONN_ID = 'postgres_default'
_S3_CONN_ID = 'minio_default'

@dag(dag_id='data_engineering_dag',
     schedule=None,
     start_date=datetime(2023, 4, 1))
def data_engineering_dag():

    raw_sources = ['include/data/yellow_tripdata_sample_2019_01.csv', 'include/data/yellow_tripdata_sample_2019_02.csv']

    @task
    def load_file(path: str, if_exists: str):
        import pandas as pd

        engine = PostgresHook(postgres_conn_id=_POSTGRES_CONN_ID).get_sqlalchemy_engine()
        pd.read_csv(path).to_sql('taxi_raw', engine, schema='public', if_exists=if_exists, index=False)

    _load_jan = load_file.override(task_id=f'load_{raw_sources[0].split("/")[-1]}')(raw_sources[0], 'replace')
    _load_feb = load_file.override(task_id=f'load_{raw_sources[1].split("/")[-1]}')(raw_sources[1], 'append')

    _transform = SQLExecuteQueryOperator(task_id='transform',
                                         conn_id=_POSTGRES_CONN_ID,
                                         sql="""
        drop table if exists taxi_transformed;
        create table taxi_transformed as
        select
            pickup_location_id::text,
            dropoff_location_id::text,
            extract(hour from (pickup_datetime::timestamp))::text as hour_of_day,
            trip_distance,
            extract(epoch from (dropoff_datetime::timestamp - pickup_datetime::timestamp)) as trip_duration_seconds
        from taxi_raw;
        """)

    @task(task_id='feature_eng')
    def feature_engineering():
        from sklearn.preprocessing import MaxAbsScaler
        import pandas as pd

        hook = PostgresHook(postgres_conn_id=_POSTGRES_CONN_ID)
        taxidf = hook.get_df('select * from taxi_transformed')

        cat_cols = pd.get_dummies(taxidf[['pickup_location_id', 'dropoff_location_id', 'hour_of_day']])

        num_cols = pd.DataFrame(MaxAbsScaler().fit_transform(taxidf[['trip_distance']]),
                                columns=['trip_distance_scaled'])

        taxidf = pd.concat([taxidf, cat_cols, num_cols], axis=1)

        taxidf.to_sql('taxi_data', hook.get_sqlalchemy_engine(), schema='public', if_exists='replace', index=False)

    @task(task_id='export')
    def export_file():
        taxidf = PostgresHook(postgres_conn_id=_POSTGRES_CONN_ID).get_df('select * from taxi_data')
        buffer = BytesIO()
        taxidf.to_parquet(buffer, index=False)
        S3Hook(aws_conn_id=_S3_CONN_ID).load_bytes(buffer.getvalue(),
                                                   key='taxi_features.parquet',
                                                   bucket_name='taxi-data',
                                                   replace=True)

    _feature_file = export_file()
    _load_jan >> _load_feb >> _transform >> feature_engineering() >> _feature_file

    # _trigger_train = TriggerDagRunOperator(task_id='trigger_metaflow_train', 
    #                                        trigger_dag_id='TrainTripDurationFlow',
    #                                        reset_dag_run=True,
    #                                        wait_for_completion=True,
    #                                        deferrable=True)
    
    # _trigger_pred = TriggerDagRunOperator(task_id='trigger_metaflow_predict', 
    #                                       trigger_dag_id='PredictTripDurationFlow',
    #                                       reset_dag_run=True,
    #                                       wait_for_completion=True,
    #                                       deferrable=True)
    # _feature_file \
    #     >> _trigger_train \
    #         >> _trigger_pred
    
data_engineering_dag()