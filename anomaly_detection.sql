-- =====================================================================
-- Azure Stream Analytics — Real-Time Anomaly Detection Query
-- =====================================================================
--
-- Reads a live sensor stream from an Event Hub input (EventHubInput),
-- scores every reading with the built-in machine-learning function
-- AnomalyDetection_SpikeAndDip over a 120-second sliding window, and
-- writes only the flagged anomalies (IsAnomaly = 1) to the Blob output
-- (BlobOutput) as JSON.
--
-- Inputs  : EventHubInput  (Azure Event Hub)
-- Outputs : BlobOutput     (Azure Blob Storage)
-- =====================================================================

-- Step 1: score every reading for spikes and dips.
WITH AnomalyStep AS
(
    SELECT
        EventEnqueuedUtcTime           AS event_time,
        sensor_id,
        CAST(temperature AS float)     AS temperature,

        -- SpikeAndDip parameters:
        --   temperature          -> the value being monitored
        --   95                   -> confidence level (%)
        --   120                  -> history size (events used to learn "normal")
        --   'spikesanddips'      -> detect both sudden rises and sudden drops
        AnomalyDetection_SpikeAndDip(
            CAST(temperature AS float), 95, 120, 'spikesanddips'
        ) OVER (LIMIT DURATION(second, 120)) AS scores
    FROM EventHubInput
)

-- Step 2: extract the score and flag, keep only genuine anomalies.
SELECT
    event_time,
    sensor_id,
    temperature,
    CAST(GetRecordPropertyValue(scores, 'Score')     AS float)  AS anomaly_score,
    CAST(GetRecordPropertyValue(scores, 'IsAnomaly')  AS bigint) AS is_anomaly
INTO BlobOutput
FROM AnomalyStep
WHERE CAST(GetRecordPropertyValue(scores, 'IsAnomaly') AS bigint) = 1;
