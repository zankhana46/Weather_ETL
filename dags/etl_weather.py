from airflow import DAG
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.decorators import task
from datetime import datetime, timedelta
import requests
import json

LATITUDE='42.3555'
LONGITUDE='71.0565'
POSTGRES_CONN_ID='postgres_default'
API_CONN_ID='open_meteo_api'

default_args={
    'owner':'airflow',
    "start_date": datetime(2025, 1, 1),   # pick a fixed date
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

#DAG
with DAG(
    dag_id='weather_etl_pipeline',
    default_args=default_args,
    schedule='@daily',
    catchup=False
) as dags:
    
    @task()
    def extract_weather_data():
        # extract weather data from openmeteoapi using airflow connection
        # using hhtp hook to get weather data and connection info

        http_hook=HttpHook(http_conn_id=API_CONN_ID,method='GET')

        # building api endpoint
        # https://api.open-meteo.com/v1/forecast?latitude=42.3555&longitude=71.0565&current_weather=true
        endpoint=f'/v1/forecast?latitude={LATITUDE}&longitude={LONGITUDE}&current_weather=true'

        # make req via http hook
        response=http_hook.run(endpoint)

        if response.status_code == 200:
            return response.json()
        else:
            raise Exception(f"Failed to fetch weather data: {response.status_code}")

    @task()
    def transform_weather_data(weather_data):
        # Transform the extracted weather data
        current_weather = weather_data['current_weather']
        transformed_data = {
            'latitude': LATITUDE,
            'longitude': LONGITUDE,
            'temperature': current_weather['temperature'],
            'windspeed': current_weather['windspeed'],
            'winddirection': current_weather['winddirection'],
            'weathercode': current_weather['weathercode']
        }
        return transformed_data
    
    @task
    def load_weather_data(transformed_data):
        # loading tranformed data into PostgreSQL
        pg_hook=PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        conn=pg_hook.get_conn()
        cursor=conn.cursor()

        # create table if not exists

        cursor.execute("""
        CREATE TABLE IF NOT EXISTS weather_data(
                       latitude FLOAT,
                       longitude FLOAT,
                       temperature FLOAT,
                       windspeed FLOAT,
                       winddirection FLOAT,
                       weathercode INT,
                       timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                       );                       
        """)

        #insert data in table
        cursor.execute("""
        INSERT INTO weather_data(latitude, longitude, temperature, windspeed, winddirection, weathercode)
        VALUES (%s, %s, %s, %s, %s, %s)
        """, (
            transformed_data['latitude'],
            transformed_data['longitude'],
            transformed_data['temperature'],
            transformed_data['windspeed'],
            transformed_data['winddirection'],
            transformed_data['weathercode']
        ))

        conn.commit()
        cursor.close()

    # DAG flow
    weather_data=extract_weather_data()
    transformed_data=transform_weather_data(weather_data)
    load_weather_data(transformed_data)