"""
IoT sensor data producer for Azure Event Hub.

Generates simulated sensor readings (temperature, pressure) as JSON and sends
them to an Azure Event Hub. Roughly 10% of readings are deliberately pushed
outside the normal temperature range to simulate anomalies that the downstream
Stream Analytics job will detect.

Credentials are read from environment variables — never hard-code connection
strings in source code.
"""

import json
import os
import random
import time

from azure.eventhub import EventHubProducerClient, EventData

# --- Configuration (read from environment — do not hard-code secrets) ---
CONNECTION_STR = os.environ["EVENTHUB_CONNECTION_STR"]
EVENTHUB_NAME = os.environ.get("EVENTHUB_NAME", "iot-data")

# Normal operating ranges
NORMAL_TEMP_MIN, NORMAL_TEMP_MAX = 20, 49
ANOMALY_TEMP_MIN, ANOMALY_TEMP_MAX = 51, 80
ANOMALY_RATE = 0.10  # ~10% of readings are anomalous


def generate_reading():
    """Generate a single simulated sensor reading as a dict."""
    # ~10% of readings are deliberately anomalous (temperature > 50)
    if random.random() < ANOMALY_RATE:
        temperature = round(random.uniform(ANOMALY_TEMP_MIN, ANOMALY_TEMP_MAX), 2)
    else:
        temperature = round(random.uniform(NORMAL_TEMP_MIN, NORMAL_TEMP_MAX), 2)

    return {
        "sensor_id": random.randint(1, 10),
        "temperature": temperature,
        "pressure": round(random.uniform(90, 110), 2),
        "timestamp": int(time.time()),
    }


def main():
    """Continuously generate readings and send them to the Event Hub."""
    producer = EventHubProducerClient.from_connection_string(
        conn_str=CONNECTION_STR,
        eventhub_name=EVENTHUB_NAME,
    )

    print(f"Sending events to '{EVENTHUB_NAME}'. Press Ctrl+C to stop.")

    try:
        with producer:
            while True:
                reading = generate_reading()

                event_batch = producer.create_batch()
                event_batch.add(EventData(json.dumps(reading)))
                producer.send_batch(event_batch)

                flag = "  <-- ANOMALY" if reading["temperature"] > 50 else ""
                print(f"Sent: {reading}{flag}")

                time.sleep(1)  # one reading per second
    except KeyboardInterrupt:
        print("\nStopped by user.")


if __name__ == "__main__":
    main()
