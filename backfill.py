import requests
import os
import json
from multiprocessing import Pool

def upload(audio_file):
    try:
        with open(audio_file.replace('.m4a', '.json'), 'r') as df:
            data = json.load(df)
        print(audio_file)
        print(data)
        files = {'call': open(audio_file, 'rb')}
        formdata = {
            'api_key': '',
            'talkgroup_num': data['talkgroup'],
            'historical': True,
            'start_time': data['start_time'],
            'stop_time': data['stop_time'],
            'freq': data['freq'],
            'emergency': data['emergency'],
            'source_list': json.dumps(data['srcList']),
            'freq_list': json.dumps(data['freqList']),
        }
        r = requests.post('https://clearcutradio.app/api/v1/upload', files=files, data=formdata)
        print(r)
        return
    except Exception as e:
        print(e)

dir_list = os.listdir()

pool = Pool(64)

audio_files = [f for f in dir_list if f.endswith('.m4a')]

pool.map(upload, audio_files)
