-- runs once when the warehouse container is first created
create user airflow with password 'airflow';
create database airflow owner airflow;
