# FireWatch

Adwait Bapat  
CSCI 5253, Datacenter Scale Computing

FireWatch searches recent wildfire detections and alerts users when a new detection falls within a saved radius. This course prototype runs on one computer and uses replay fixtures for detections and weather.

[Video presentation](https://youtu.be/eTjVr8YoKZw)

## Run FireWatch

Install Python 3.11 or newer. From the repository root, run:

```sh
python -m firewatch.server --db outputs/firewatch-demo.sqlite3 --seed
```

Open http://localhost:8765. Keep the terminal running while you use the dashboard. Press Ctrl+C to stop the service. Use a new database filename to start a clean demo. The service binds to loopback and requires no additional Python packages or API keys.

## Show the demo

1. Search for **Boulder** at **10 km**, then click **Save location**.
2. Click **Replay radius test**. Once **Pending** reaches zero, check that the inbox has one alert for the detection about 5 km away. The queue also records one duplicate and one rejection.
3. Search again at **25 km**. The detection about 20 km away appears in the search results. The saved subscription is still 10 km, so the inbox still shows one alert.
4. Click **Test retry**. The retry count increases by one, and the newly processed detection creates one alert with unavailable weather.

## Test queue recovery

1. Open **Queue activity** and click **Test dead letter**. FireWatch queues one healthy event and one event that simulates a persistent failure.
2. The healthy event completes while the other waits. The failed event retries after 1 and 2 seconds. After the third failed attempt, **Dead letter** appears.
3. Select the failed event to see its audit history. Click **Redrive** to clear the simulated failure and requeue the record. The worker processes it and adds exactly one alert for a matching subscription.

The API rejects an entire batch with HTTP 429 when accepting it would exceed the pending limit. The default is 2,000 pending records, including delayed retries. Pass `--queue-limit` to change it. Queue activity shows up to 15 records, prioritizing dead letters.

## Run the checks

```sh
python -m firewatch.check --output outputs/firewatch-validation.json
```

The check starts a local server with a temporary database. It verifies queue persistence, radius matching, duplicate handling, invalid coordinates, retry and missing weather. It also verifies that delayed retries survive a process restart, healthy work can proceed, redrive creates one alert, and a 513-record batch receives HTTP 429 under a 512-record cap. The load test replays 500 events alongside 50 simultaneous search requests.

## How it works

The browser sends replay batches to the Python API. The API writes inputs to SQLite and returns HTTP 202. A background worker validates records, checks for duplicates, and uses Haversine distance to match saved locations. It saves detections, alerts, and processing status in one transaction. The browser reads the results and inbox through the API.

Retry deadlines and queue history are stored in SQLite. Retried work becomes eligible when its deadline passes, so it does not hold up later ready records. The worker retains failed records for operator redrive. The audit history survives redrive. The tested deployment uses one worker and a local SQLite file. Live satellite and weather feeds and the proposed Google Cloud rollout are future work.

The linked video shows the original Boulder replay. The queue recovery controls and 500-event workload test were added afterward.
