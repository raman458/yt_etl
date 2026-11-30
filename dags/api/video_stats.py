import requests
import json
#import os
#from dotenv import load_dotenv
#load_dotenv(dotenv_path="./.env")
from datetime import datetime
from airflow.decorators import task
from airflow.models import Variable 


API_KEY = Variable.get("API_KEY")
CHANNEL_HANDLE = Variable.get("CHANNEL_HANDLE")
maxresults = 50

@task
def get_playlist_id(API_KEY, CHANNEL_HANDLE):
    try:
        url = f"https://youtube.googleapis.com/youtube/v3/channels?part=contentDetails&forHandle={CHANNEL_HANDLE}&key={API_KEY}"
        response = requests.get(url)
        response.raise_for_status()
        data = response.json()
        # print(json.dumps(data, indent=4))
        channel_items = data["items"][0]
        channel_playlistId = channel_items["contentDetails"]["relatedPlaylists"]["uploads"]
        print(API_KEY)
        print(channel_playlistId)
        return channel_playlistId
    except requests.exceptions.RequestException as e:
        raise e


@task
def get_video_id(playlistId, API_KEY):
    video_ids = []
    pageToken = None
    base_url = f"https://youtube.googleapis.com/youtube/v3/playlistItems?part=contentDetails&maxResults={maxresults}&playlistId={playlistId}&key={API_KEY}"
    try:
        while True:
            url = base_url
            if pageToken:
                url += f"&pageToken={pageToken}"
            response = requests.get(url)
            response.raise_for_status()
            data = response.json()

            for item in data.get('items', []):
                video_id = item['contentDetails']['videoId']
                video_ids.append(video_id)
            pageToken = data.get('nextPageToken')

            if not pageToken:
                break
        return video_ids
    except requests.exceptions.RequestException as e:
        raise e


@task
def extract_video_data(video_ids, API_KEY):
    extracted_data = []

    def batch_list(video_id_lst, batch_size):
        for video_id_index in range(0, len(video_id_lst), batch_size):
            yield video_id_lst[video_id_index : video_id_index + batch_size]
    try:
        for batch in batch_list(video_ids, maxresults):
            video_ids_str = ",".join(batch)
            url = f"https://youtube.googleapis.com/youtube/v3/videos?part=contentDetails&part=snippet&part=statistics&id={video_ids_str}&key={API_KEY}"
            response = requests.get(url)
            response.raise_for_status()
            data = response.json()

            for item in data.get('items', []):
                video_id = item['id']
                snippet = item['snippet']
                contentDetails = item['contentDetails']
                statistics = item['statistics']

                video_data = {
                    "video_id": video_id,
                    "title": snippet['title'],
                    "publishedAt": snippet['publishedAt'],
                    "duration": contentDetails['duration'],
                    "viewCount": statistics.get('viewCount', None),
                    "likeCount": statistics.get('likeCount', None),
                    "commentCount": statistics.get('commentCount', None),
                }     

                extracted_data.append(video_data)
        return extracted_data

    except requests.exceptions.RequestException as e:
        raise e


@task
def save_to_json(extracted_data):
    timestamp = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
    file_path = f"./data/yt_data_files/YT_data_{timestamp}.json"
    with open(file_path, "w", encoding="utf-8") as json_output_file:
        json.dump(extracted_data, json_output_file, indent=4, ensure_ascii=False)


if __name__ == "__main__":
    playlistId = get_playlist_id(API_KEY, CHANNEL_HANDLE)
    video_ids = get_video_id(playlistId, API_KEY)
    video_data = extract_video_data(video_ids, API_KEY)
    save_to_json(video_data)
