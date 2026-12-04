from airflow import DAG
import pendulum
from datetime import datetime, timedelta
from airflow.models import Variable
from api.video_stats import get_playlist_id, get_video_id, extract_video_data, save_to_json
from datawarehouse.data_warehouse import staging_table, core_table

local_tz = pendulum.timezone("Asia/Kolkata")

default_args = {
    "owner": "personal_project",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "email": "test@abc.com",
    "max_active_runs": 1,
    "dagrun_timeout": timedelta(hours=1),
    "start_date": datetime(2025, 1, 1, tzinfo=local_tz)
}


with DAG(
    dag_id='produce_json',
    default_args=default_args,
    description='Dag to produce raw yt api data in json',
    schedule='0 14 * * *',
    catchup=False
) as dag:

    # Get variables from Airflow
    API_KEY = Variable.get("API_KEY")
    CHANNEL_HANDLE = Variable.get("CHANNEL_HANDLE")

    # Create task dependencies
    playlist_id = get_playlist_id(API_KEY, CHANNEL_HANDLE)
    video_ids = get_video_id(playlist_id, API_KEY)
    extract_data = extract_video_data(video_ids, API_KEY)
    save_to_json_task = save_to_json(extract_data)

    # Set task dependencies
    playlist_id >> video_ids >> extract_data >> save_to_json_task


with DAG(
    dag_id='load_db',
    default_args=default_args,
    description='Dag to process json and load data to staging and core tables in db',
    schedule='0 15 * * *',
    catchup=False
) as dag:

    # Create task dependencies
    update_staging = staging_table()
    update_core = core_table()

    # Set task dependencies
    update_staging >> update_core