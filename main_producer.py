import json
import sys
from confluent_kafka import Producer
from datetime import datetime as dt
from datetime import timedelta as td
import pandas as pd
import database as db
from data_pipeline import fetch_site_weather

# so that print statement is not buffered
sys.stdout.reconfigure(line_buffering=True)

TOPIC = "weather_sensor_data"
INITIAL_FETCH_DATE = dt(2026, 11, 1)  # arbitrary date to start fetching data from

conf = {"bootstrap.servers": "localhost:9092"}
producer = Producer(conf)


def delivery_report(err, msg):
    site_code = msg.key().decode("utf-8")
    if err is not None:
        print(f"Delivery failed for key={site_code}: {err}")

    else:
        print(f"""
        Delivered key={msg.key()} 
        to topic={msg.topic()} partition={msg.partition()}
        at offset={msg.offset()}
        """)


def produce_weather_data(path):
    df = pd.read_csv(path)
    if df.empty:
        print("No sites to process. Please produce metadata first.")
        return

    # Register all sites in the tracker table with an initial fetch date
    # This ensures that the foreign key constraint is satisfied when we insert weather data for a site
    db.register_sites(df["site_code"], INITIAL_FETCH_DATE)

    # only process sites that are in the tracker table and have not been processed yet
    tracker = db.get_sites_to_process()
    mask = df["site_code"].isin(tracker["site_code"])
    df = df.loc[mask]  # skip already-done sites

    for row in df.itertuples(index=False):
        site_code = row.site_code
        lat = row.latitude
        lon = row.longitude
        start_date = tracker.loc[
            tracker["site_code"] == site_code, "last_published_date"
        ].values[
            0
        ]  # fetching last published date from tracker table for the site
        end_date = dt.now() + td(days=1)  # fetch data up to yesterday

        result_json = fetch_site_weather(
            site_code=site_code,
            latitude=lat,
            longitude=lon,
            start_date=start_date,
            end_date=end_date,
        )

        if result_json is not None:
            producer.produce(
                topic=TOPIC,
                key=row.site_code.encode("utf-8"),
                value=json.dumps(result_json).encode("utf-8"),
                callback=delivery_report,
            )
            db.update_last_published_date(site_code, result_json["date"][-1])

        else:
            print(f"[Site_Failed] {row.site_code} — no data returned")

        producer.poll(0)

    producer.flush()  # blocks until every message is confirmed delivered


if __name__ == "__main__":
    db.create_tracking_table()
    db.create_weather_table()
    db.create_power_mix_table()
    produce_weather_data("meta_data.csv")
