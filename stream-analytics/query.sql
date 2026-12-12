-- Rideau Canal Skateway - Stream Analytics query
-- Input alias:  iothub-input  (IoT Hub, JSON, consumer group $Default)
-- Outputs:      cosmos-output (Cosmos DB RideauCanalDB/SensorAggregations, document id field: id)
--               blob-output   (Blob container historical-data, path aggregations/{date}/{time}, JSON line separated)
-- AI disclosure: drafted with help from Claude (Anthropic); reviewed and tested by the student.

WITH Aggregations AS (
    SELECT
        location,
        System.Timestamp() AS windowEnd,                   -- end of the 5-minute window
        AVG(iceThickness)        AS avgIceThickness,
        MIN(iceThickness)        AS minIceThickness,
        MAX(iceThickness)        AS maxIceThickness,
        AVG(surfaceTemperature)  AS avgSurfaceTemperature,
        MIN(surfaceTemperature)  AS minSurfaceTemperature,
        MAX(surfaceTemperature)  AS maxSurfaceTemperature,
        MAX(snowAccumulation)    AS maxSnowAccumulation,
        AVG(externalTemperature) AS avgExternalTemperature,
        COUNT(*)                 AS readingCount
    FROM [iothub-input] TIMESTAMP BY [timestamp]      -- use the sensor's own time
    GROUP BY location, TumblingWindow(minute, 5)
),
WithStatus AS (
    SELECT
        CONCAT(location, '-', CAST(windowEnd AS nvarchar(max))) AS id,  -- {location}-{timestamp}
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

-- Fast access for the dashboard
SELECT * INTO [cosmos-output] FROM WithStatus

-- Historical archive
SELECT * INTO [blob-output] FROM WithStatus
