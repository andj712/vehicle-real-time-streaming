#!/usr/bin/env python3
# producer.py
import json
import time
import argparse
import csv
from kafka import KafkaProducer

def parse_row(row):
    # simple type conversions - prilagodi poljima tvoj CSV
    def to_float(x):
        try:
            return float(x)
        except:
            return None
    def to_int(x):
        try:
            return int(x)
        except:
            return None

    # očekuje header: TachoDate,TachoTime,Asset,Driver,Type,GPSAccuracy,GPSDirection,GPSDirectionValue,GPSPosition,Ignition,Odometer,RPM1,Speed,DriverSeatBelt,PanicButton,PowerMeter,G
    payload = {
        "tacho_date": row.get("TachoDate"),
        "tacho_time": row.get("TachoTime"),
        "asset": row.get("Asset"),
        "driver": row.get("Driver"),
        "type": row.get("Type"),
        "gps_accuracy": to_int(row.get("GPSAccuracy")),
        "gps_direction": row.get("GPSDirection"),
        "gps_direction_value": to_int(row.get("GPSDirectionValue")),
        "gps_position": row.get("GPSPosition"),
        "ignition": to_int(row.get("Ignition")),
        "odometer": to_float(row.get("Odometer")),
        "rpm1": to_int(row.get("RPM1")),
        "speed": to_int(row.get("Speed")),
        "driver_seatbelt": to_int(row.get("DriverSeatBelt")),
        "panic_button": to_int(row.get("PanicButton")),
        "power_meter": to_float(row.get("PowerMeter")),
        "g": to_float(row.get("G"))
    }
    return payload

def main(csv_file, bootstrap, topic, rate):
    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        linger_ms=10
    )

    with open(csv_file, newline='', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for row in reader:
            msg = parse_row(row)
            producer.send(topic, msg)
            print("Sent:", msg)
            time.sleep(1.0/ rate if rate>0 else 0)
    producer.flush()

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--file", required=True, help="CSV file path")
    parser.add_argument("--bootstrap", default="localhost:9092", help="Kafka bootstrap server")
    parser.add_argument("--topic", default="vehicle.telemetry", help="Kafka topic")
    parser.add_argument("--rate", type=float, default=1.0, help="messages per second")
    args = parser.parse_args()
    main(args.file, args.bootstrap, args.topic, args.rate)
