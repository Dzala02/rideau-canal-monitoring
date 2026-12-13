# Real-time Monitoring System for the Rideau Canal Skateway

A real-time data streaming and visualization system that watches ice conditions at three points on the Rideau Canal Skateway in Ottawa. Simulated IoT sensors send readings to Azure IoT Hub. Azure Stream Analytics summarizes them every 5 minutes and decides whether each location is Safe, Caution or Unsafe. Results go to Azure Cosmos DB for the live dashboard and to Azure Blob Storage as a historical archive.

## 1. Student Information

- **Name:** Dhruvansh Zala
- **Student ID:** 041214130
- **Course:** CST8916 – Remote Data and Real-time Applications, Fall 2026

| Repository | Link |
|---|---|
| Documentation (this repo) | https://github.com/Dzala02/rideau-canal-monitoring |
| Sensor simulation | https://github.com/Dzala02/rideau-canal-sensor-simulation |
| Web dashboard | https://github.com/Dzala02/rideau-canal-dashboard |

## 2. Scenario Overview

**Problem.** The Skateway is about 7.8 km of natural ice. Conditions change quickly with temperature and snow, and unsafe ice is a real risk to skaters. The National Capital Commission (NCC) needs to see the condition of the ice at key locations continuously, not just through occasional manual checks.

**Objectives.**
1. Collect ice thickness, surface temperature, snow accumulation and external temperature from Dow's Lake, Fifth Avenue and the NAC every 10 seconds.
2. Process the stream in real time with 5-minute windows and calculate a safety status per location.
3. Store the latest results for fast dashboard queries (Cosmos DB) and keep a historical archive (Blob Storage).
4. Show live conditions, safety badges, an overall status and one-hour trends on a web dashboard hosted on Azure App Service.

## 3. System Architecture

![Architecture diagram](architecture/architecture-diagram.png)

**Data flow**

1. **Sensors → IoT Hub.** Three simulated devices (`dows-lake`, `fifth-avenue`, `nac`) each send one JSON message every 10 seconds using the Azure IoT Device SDK.
2. **IoT Hub → Stream Analytics.** The job reads the hub's built-in endpoint (`$Default` consumer group) as the input `iothub-input`. It uses `TIMESTAMP BY [timestamp]` so windows follow the sensor's time.
3. **Stream Analytics.** Groups by location in **5-minute tumbling windows**. It calculates avg/min/max ice thickness, avg/min/max surface temperature, max snow, average external temperature and the reading count, then assigns a safety status.
4. **Stream Analytics → Cosmos DB** (`cosmos-output`): one document per location per window, id `{location}-{timestamp}`, partition key `/location`.
5. **Stream Analytics → Blob Storage** (`blob-output`): the same rows as line-separated JSON under `historical-data/aggregations/{date}/{time}`.
6. **Cosmos DB → App Service → browser.** The Node.js/Express API queries Cosmos DB. The browser calls the API every 30 seconds and redraws the cards and charts.

**Azure services used**

| Service | Role | Tier used |
|---|---|---|
| Azure IoT Hub | Device registry and ingestion (Canada Central) | F1 Free |
| Azure Stream Analytics | Windowed aggregation and safety logic | Standard, 1 streaming unit (V2) |
| Azure Cosmos DB for NoSQL | Fast storage for dashboard queries | Free tier / serverless |
| Azure Blob Storage | Historical archive | Standard LRS |
| Azure App Service | Hosts the dashboard | Linux, Node 20, F1 |

IoT Hub runs in **Canada Central** (IoT Hub isn't offered in Sweden Central). The other services run in **Sweden Central**. Both regions are allowed by the student subscription's region policy.

## 4. Implementation Overview

### IoT Sensor Simulation
Repository: [rideau-canal-sensor-simulation](https://github.com/Dzala02/rideau-canal-sensor-simulation).
The Python script `sensor_simulator.py` runs three async device clients at once. Each `Sensor` object drifts its values around a baseline from `config/sensor_config.json` (a random walk with a pull back to the baseline). Readings look realistic, and each location tends to show a different status (Dow's Lake Safe, Fifth Avenue Caution, NAC Unsafe). Each message sets `content_type=application/json` so Stream Analytics parses it correctly.

Example message:
```json
{"location": "dows-lake", "iceThickness": 34.46, "surfaceTemperature": -4.79, "snowAccumulation": 4.01, "externalTemperature": -8.55, "timestamp": "2026-12-12T04:40:40+00:00"}
```

### Azure IoT Hub configuration
- IoT Hub (F1 Free) with three devices: `dows-lake`, `fifth-avenue`, `nac` (symmetric key authentication).
- Each device's primary connection string goes in the simulator's `.env` file.
- Stream Analytics reads the built-in Event Hub-compatible endpoint using consumer group `$Default`.

### Stream Analytics job
Input `iothub-input` (IoT Hub, JSON, UTF-8). Outputs `cosmos-output` and `blob-output`. Full query in [stream-analytics/query.sql](stream-analytics/query.sql):

```sql
WITH Aggregations AS (
    SELECT
        location,
        System.Timestamp() AS windowEnd,
        AVG(iceThickness)        AS avgIceThickness,
        MIN(iceThickness)        AS minIceThickness,
        MAX(iceThickness)        AS maxIceThickness,
        AVG(surfaceTemperature)  AS avgSurfaceTemperature,
        MIN(surfaceTemperature)  AS minSurfaceTemperature,
        MAX(surfaceTemperature)  AS maxSurfaceTemperature,
        MAX(snowAccumulation)    AS maxSnowAccumulation,
        AVG(externalTemperature) AS avgExternalTemperature,
        COUNT(*)                 AS readingCount
    FROM [iothub-input] TIMESTAMP BY [timestamp]
    GROUP BY location, TumblingWindow(minute, 5)
),
WithStatus AS (
    SELECT
        CONCAT(location, '-', CAST(windowEnd AS nvarchar(max))) AS id,
        location, windowEnd,
        avgIceThickness, minIceThickness, maxIceThickness,
        avgSurfaceTemperature, minSurfaceTemperature, maxSurfaceTemperature,
        maxSnowAccumulation, avgExternalTemperature, readingCount,
        CASE
            WHEN avgIceThickness >= 30 AND avgSurfaceTemperature <= -2 THEN 'Safe'
            WHEN avgIceThickness >= 25 AND avgSurfaceTemperature <= 0  THEN 'Caution'
            ELSE 'Unsafe'
        END AS safetyStatus
    FROM Aggregations
)
SELECT * INTO [cosmos-output] FROM WithStatus
SELECT * INTO [blob-output]   FROM WithStatus
```

Design notes:
- A **tumbling** window is used because each reading should belong to exactly one 5-minute summary. Overlapping windows would double-count readings.
- The safety status uses the **window averages**, so a single noisy reading doesn't flip the status.
- The status checks run from strictest to loosest (Safe, then Caution), so the first match wins.
- The `WITH` steps calculate the result once, and it is sent to both outputs.

### Cosmos DB setup
- Account: Azure Cosmos DB for NoSQL.
- Database `RideauCanalDB`, container `SensorAggregations`, partition key `/location`.
- The Stream Analytics output uses **Document id = `id`**, so each document id is `{location}-{timestamp}`, for example `dows-lake-2026-12-12T04:35:00.0000000Z`. A re-run of the same window updates the document instead of duplicating it.
- Partitioning by location makes the dashboard's "latest per location" query a cheap single-partition query.

### Blob Storage configuration
- Storage account (Standard LRS), container `historical-data`.
- Stream Analytics output path pattern `aggregations/{date}/{time}`, format **JSON, line separated**.
- Files are grouped by date and hour, which makes it easy to load one day of history later.

### Web Dashboard
Repository: [rideau-canal-dashboard](https://github.com/Dzala02/rideau-canal-dashboard).
Node.js + Express backend with `@azure/cosmos`. Endpoints: `/api/latest` (newest window per location), `/api/history?minutes=60` (one-hour trend), `/api/status` (overall status) and `/health`. The frontend (`public/`) uses plain HTML/CSS/JS and Chart.js. It shows 3 location cards with safety badges, an overall status banner, and ice thickness and surface temperature charts for the last hour, and it refreshes every 30 seconds.

### Azure App Service deployment
- Linux Web App, Node 20 LTS, Free F1 plan.
- App settings: `COSMOS_ENDPOINT`, `COSMOS_KEY`, `COSMOS_DATABASE`, `COSMOS_CONTAINER`, `SCM_DO_BUILD_DURING_DEPLOYMENT=true`.
- Deployed with `az webapp up --runtime "NODE:20-lts" --sku F1`. App Service runs `npm start`.

## 5. Repository Links

- Sensor simulation: https://github.com/Dzala02/rideau-canal-sensor-simulation
- Web dashboard: https://github.com/Dzala02/rideau-canal-dashboard
- Live dashboard: https://rideau-dashboard-temr7v.azurewebsites.net

## 6. Video Demonstration

[Watch the demo on YouTube](https://youtu.be/RU3Ilboqubc)

## 7. Setup Instructions

**Prerequisites:** an Azure subscription, Python 3.10+, Node.js 18+, Azure CLI, Git.

**Option A – one command (Infrastructure as Code).** [infra/main.bicep](infra/main.bicep) creates every resource (IoT Hub, Cosmos DB with database and container, storage with `historical-data`, the Stream Analytics job with its input, outputs and query, and the App Service with its settings). Copy `stream-analytics/query.sql` next to it, then run:

```bash
az group create -n rg-rideau-canal -l swedencentral
az deployment group create -g rg-rideau-canal -f main.bicep
for d in dows-lake fifth-avenue nac; do az iot hub device-identity create -n <hub-name> -d $d; done
```

**Option B – portal, high-level steps**
1. Create a resource group.
2. Create an **IoT Hub** (F1) and register devices `dows-lake`, `fifth-avenue`, `nac`.
3. Create a **Cosmos DB for NoSQL** account, database `RideauCanalDB` and container `SensorAggregations` with partition key `/location`.
4. Create a **storage account** and the container `historical-data`.
5. Create a **Stream Analytics job**. Add input `iothub-input` (IoT Hub, JSON), output `cosmos-output` (Cosmos DB, document id `id`) and output `blob-output` (Blob, path `aggregations/{date}/{time}`, JSON line separated). Paste `stream-analytics/query.sql`, save, and start the job.
6. Run the simulator. See the [sensor simulation README](https://github.com/Dzala02/rideau-canal-sensor-simulation#readme).
7. Run the dashboard locally, then deploy it to App Service. See the [dashboard README](https://github.com/Dzala02/rideau-canal-dashboard#readme).
8. Let it run for at least 30 minutes, then check Cosmos DB, Blob Storage and the dashboard.

## 8. Results and Analysis

### Screenshots

| # | Evidence | Screenshot |
|---|---|---|
| 1 | IoT Hub with 3 registered devices | ![](screenshots/01-iot-hub-devices.png) |
| 2 | IoT Hub metrics showing messages received | ![](screenshots/02-iot-hub-metrics.png) |
| 3 | Stream Analytics query editor | ![](screenshots/03-stream-analytics-query.png) |
| 4 | Stream Analytics job running | ![](screenshots/04-stream-analytics-running.png) |
| 5 | Cosmos DB Data Explorer with documents | ![](screenshots/05-cosmos-db-data.png) |
| 6 | Blob Storage archived files | ![](screenshots/06-blob-storage-files.png) |
| 7 | Dashboard running locally | ![](screenshots/07-dashboard-local.png) |
| 8 | Dashboard on Azure App Service | ![](screenshots/08-dashboard-azure.png) |

### Sample output

One Cosmos DB document (one location, one 5-minute window):

```json
{
  "id": "dows-lake-2026-12-12T04:35:00.0000000Z",
  "location": "dows-lake",
  "windowEnd": "2026-12-12T04:35:00.0000000Z",
  "avgIceThickness": 34.2, "minIceThickness": 33.1, "maxIceThickness": 35.0,
  "avgSurfaceTemperature": -4.9, "minSurfaceTemperature": -5.6, "maxSurfaceTemperature": -4.1,
  "maxSnowAccumulation": 4.6, "avgExternalTemperature": -8.8,
  "readingCount": 30, "safetyStatus": "Safe"
}
```

### Data analysis
- **Reading count.** Each device sends every 10 seconds, so a full 5-minute window has **30 readings** per location. The first window after starting the simulator has fewer because it starts mid-window. This confirms that no messages are lost between IoT Hub and Stream Analytics.
- **Safety by location.** The sensor baselines put Dow's Lake around 34 cm ice and −5 °C surface (**Safe**), Fifth Avenue around 28 cm and −1 °C (**Caution**), and NAC around 23 cm and +0.5 °C (**Unsafe**). The overall banner shows **Unsafe** because the worst location sets the overall status. Fifth Avenue sits close to the 0 °C Caution limit, so some windows switch it between Caution and Unsafe. That shows the status reacting to changing conditions.
- **Averages vs. single readings.** Within a window, ice thickness varies by about ±1 cm (min vs. max) while the average stays stable. Basing the status on averages prevents the badge from flickering when one reading crosses a threshold.
- **Snow vs. ice.** Higher snow at NAC goes with warmer surface temperatures in the simulation, matching the real situation where snow insulates and slows freezing.

### System performance observations
- A window's result appears in Cosmos DB within a few seconds after the window closes, so the dashboard is at most about 5 minutes plus 30 seconds behind the sensors.
- IoT Hub F1 allows 8,000 messages per day, and the simulator sends about 1,080 per hour, so the simulator should only run during testing (about 7 hours fits in a day).
- The partition key `/location` keeps the "latest" queries single-partition and cheap. The one-hour history query crosses partitions but returns only about 36 small documents.

## 9. Challenges and Solutions

| Challenge | Solution |
|---|---|
| Stream Analytics showed no input or failed to parse messages | Set `content_type = "application/json"` and `content_encoding = "utf-8"` on every IoT Hub message. |
| Cosmos DB needed the id format `{location}-{timestamp}` | Built `id` in the query with `CONCAT(location, '-', CAST(windowEnd AS nvarchar(max)))` and set the output's document id to `id`. |
| Windows used arrival time instead of sensor time | Added `TIMESTAMP BY [timestamp]` on the input. |
| Student subscription only allows 5 regions, and IoT Hub is not offered in Sweden Central | Checked the subscription's allowed-locations policy and put IoT Hub in Canada Central, with the rest in Sweden Central. Stream Analytics reads across regions without changes. |
| App Service region and quota limits on the student subscription | Used a region allowed by the subscription and the Free F1 plan. Kept the app from crashing on startup so it doesn't burn the free CPU quota. |
| Keeping secrets out of GitHub | All keys live in `.env` (git-ignored) or App Service settings. Each repo has a `.env.example` with placeholders. |

## 10. AI Tools Disclosure

- **Tool used:** Claude (Anthropic), used as a coding and setup assistant throughout the project.
- **What the AI did:** Generated most of the code (Python sensor simulator, Stream Analytics query, Express API and dashboard frontend), the Bicep template that created the Azure resources, and first drafts of the README files. It also ran the Azure deployment commands in Cloud Shell and captured the six Azure portal screenshots, working through my browser at my request.
- **What I did:** I directed the project and made the decisions along the way, for example running IoT Hub in Canada Central after hitting the student subscription's region restrictions. I ran and tested the simulator and dashboard on my own machine and fixed problems as they came up (installing Node.js, a device connection conflict, terminal path issues). I checked the results in the Azure portal and on the live dashboard, created and pushed the three GitHub repositories, took the dashboard screenshots, and recorded and narrated the demo video, where I explain each component, the windowing query and the safety logic.
- **Learning:** Working through the system end to end, I learned how IoT Hub, Stream Analytics tumbling windows, Cosmos DB partitioning and App Service fit together, and I can explain and modify any part of the code.

## 11. References

- Azure IoT Hub documentation – https://learn.microsoft.com/azure/iot-hub/
- Azure IoT Device SDK for Python (`azure-iot-device`) – https://github.com/Azure/azure-iot-sdk-python
- Stream Analytics windowing functions – https://learn.microsoft.com/azure/stream-analytics/stream-analytics-window-functions
- Stream Analytics output to Cosmos DB – https://learn.microsoft.com/azure/stream-analytics/azure-cosmos-db-output
- Azure Cosmos DB JavaScript SDK (`@azure/cosmos`) – https://learn.microsoft.com/azure/cosmos-db/nosql/sdk-nodejs
- Express – https://expressjs.com/
- Chart.js – https://www.chartjs.org/
- python-dotenv, dotenv (npm)
