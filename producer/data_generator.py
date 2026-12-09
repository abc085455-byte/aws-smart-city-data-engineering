
import json
import random
import time
import uuid

from datetime import datetime, timezone
from confluent_kafka import Producer


# 1. Kafka Configuration

producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "client.id": "smart-city-producer",
    "acks": "all",
    "enable.idempotence": True
})


# 2. Smart City Configuration

CITY = "Lahore"

LOCATIONS = [
    "Gulberg",
    "Johar Town",
    "Model Town",
    "DHA",
    "Mall Road",
    "Canal Road",
    "Liberty Market"
]

VEHICLE_TYPES = [
    "Car", "Bus", "Truck", "Motorcycle"
]

WEATHER_CONDITIONS = [
    "Sunny", "Cloudy", "Rainy", "Foggy"
]

INCIDENT_TYPES = [
    "Accident",
    "Fire",
    "Road Block",
    "Medical Emergency"
]


# 3. Common Functions

def get_timestamp():
    return datetime.now(timezone.utc).isoformat()


def get_event_id():
    return str(uuid.uuid4())


# 4. Vehicle Data Generator

def generate_vehicle_data():

    return {
        "event_id": get_event_id(),
        "vehicle_id": f"VEH-{random.randint(1, 100):03d}",
        "city": CITY,
        "vehicle_type": random.choice(VEHICLE_TYPES),
        "speed": random.randint(0, 120),
        "fuel_level": random.randint(10, 100),
        "location": random.choice(LOCATIONS),
        "timestamp": get_timestamp()
    }


# 5. GPS Data Generator

def generate_gps_data(vehicle):

    return {
        "event_id": get_event_id(),
        "vehicle_id": vehicle["vehicle_id"],
        "city": CITY,
        "latitude": round(random.uniform(31.40, 31.60), 6),
        "longitude": round(random.uniform(74.20, 74.45), 6),
        "speed": vehicle["speed"],
        "location": vehicle["location"],
        "timestamp": vehicle["timestamp"]
    }


# 6. Traffic Data Generator

def generate_traffic_data():

    count = random.randint(10, 500)

    if count < 100:
        congestion = "Low"
    elif count < 300:
        congestion = "Medium"
    else:
        congestion = "High"

    return {
        "event_id": get_event_id(),
        "camera_id": f"CAM-{random.randint(1, 20):03d}",
        "city": CITY,
        "location": random.choice(LOCATIONS),
        "vehicle_count": count,
        "congestion_level": congestion,
        "timestamp": get_timestamp()
    }


# 7. Weather Data Generator

def generate_weather_data():

    return {
        "event_id": get_event_id(),
        "sensor_id": f"WTH-{random.randint(1, 10):03d}",
        "city": CITY,
        "temperature": round(random.uniform(10, 45), 2),
        "humidity": random.randint(20, 95),
        "wind_speed": round(random.uniform(0, 40), 2),
        "weather_condition": random.choice(
            WEATHER_CONDITIONS
        ),
        "timestamp": get_timestamp()
    }


# 8. Emergency Data Generator

def generate_emergency_data():

    return {
        "incident_id": get_event_id(),
        "city": CITY,
        "incident_type": random.choice(INCIDENT_TYPES),
        "location": random.choice(LOCATIONS),
        "severity": random.choice([
            "Low", "Medium", "High", "Critical"
        ]),
        "timestamp": get_timestamp()
    }


# 9. Kafka Delivery Report

def delivery_report(error, message):

    if error:
        print(f"Delivery failed: {error}")

    else:
        print(
            f"Delivered: {message.topic()} | "
            f"Partition: {message.partition()} | "
            f"Offset: {message.offset()}"
        )


# 10. Send Data to Kafka

def send_to_kafka(topic, data):

    key = (
        data.get("vehicle_id")
        or data.get("camera_id")
        or data.get("sensor_id")
        or data.get("incident_id")
    )

    producer.produce(
        topic=topic,
        key=key,
        value=json.dumps(data).encode("utf-8"),
        callback=delivery_report
    )

    producer.poll(0)


# 11. Continuous Streaming

def main():

    print("Smart City Real-Time Producer Started")
    print("Kafka Broker: localhost:9092")
    print("-" * 60)

    try:

        while True:

            vehicle = generate_vehicle_data()
            gps = generate_gps_data(vehicle)
            traffic = generate_traffic_data()
            weather = generate_weather_data()

            send_to_kafka("vehicle_data", vehicle)
            send_to_kafka("gps_data", gps)
            send_to_kafka("traffic_data", traffic)
            send_to_kafka("weather_data", weather)

            # Emergency events: 10% probability

            if random.random() < 0.10:

                emergency = generate_emergency_data()

                send_to_kafka(
                    "emergency_data", emergency
                )

            producer.poll(0)

            time.sleep(2)

    except KeyboardInterrupt:

        print("\nStopping Producer...")

    finally:

        remaining = producer.flush(10)

        print("Undelivered messages:", remaining)
        print("Producer stopped.")


if __name__ == "__main__":
    main()
