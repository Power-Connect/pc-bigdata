"""
PowerConnect Big Data Pipeline — Synthetic Meter Readings Generator
Generates 90 days of realistic 15-minute smart meter data for 200 meters
and publishes each reading to the Kafka topic "meter.readings.raw".

Volume: 200 meters × 90 days × 96 intervals/day ≈ 1,728,000 readings
        (minus OFFLINE gap intervals for 10 unreliable meters)
"""

import json
import math
import os
import random
from datetime import datetime, timedelta

from confluent_kafka import Producer, KafkaException

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = "meter.readings.raw"
LOG_EVERY = 10_000
RANDOM_SEED = 42

# Simulation window: 90 days ending on 2026-06-12 (EAT naive datetimes)
SIM_END = datetime(2026, 6, 12, 23, 45, 0)
SIM_DAYS = 90
SIM_START = SIM_END - timedelta(days=SIM_DAYS - 1)
INTERVAL_MINUTES = 15

# ---------------------------------------------------------------------------
# Region definitions
# ---------------------------------------------------------------------------

REGIONS = [
    {
        "name": "Dar es Salaam",
        "count": 80,
        "lat_center": -6.7924,
        "lon_center": 39.2083,
        "lat_jitter": 0.25,
        "lon_jitter": 0.25,
    },
    {
        "name": "Dodoma",
        "count": 40,
        "lat_center": -6.1630,
        "lon_center": 35.7516,
        "lat_jitter": 0.30,
        "lon_jitter": 0.30,
    },
    {
        "name": "Arusha",
        "count": 30,
        "lat_center": -3.3869,
        "lon_center": 36.6830,
        "lat_jitter": 0.20,
        "lon_jitter": 0.20,
    },
    {
        "name": "Mwanza",
        "count": 30,
        "lat_center": -2.5164,
        "lon_center": 32.9175,
        "lat_jitter": 0.20,
        "lon_jitter": 0.20,
    },
    {
        "name": "Mbeya",
        "count": 20,
        "lat_center": -8.9094,
        "lon_center": 33.4608,
        "lat_jitter": 0.25,
        "lon_jitter": 0.25,
    },
]

# Residence type pool: 130 RESIDENTIAL, 50 COMMERCIAL, 20 INDUSTRIAL (sums to 200)
RESIDENCE_POOL = (
    ["RESIDENTIAL"] * 130
    + ["COMMERCIAL"] * 50
    + ["INDUSTRIAL"] * 20
)

# ---------------------------------------------------------------------------
# Anomaly meter assignments (deterministic, disjoint)
# ---------------------------------------------------------------------------
# Meters 1-4   → THEFT  (indices 0-3)
# Meters 5-14  → OFFLINE (indices 4-13)
THEFT_IDS = {f"TZ-DSM-{i:03d}" for i in range(1, 5)}
OFFLINE_IDS = {f"TZ-DSM-{i:03d}" for i in range(5, 15)}


def offline_gap_ranges(meter_id: str) -> list[tuple[datetime, datetime]]:
    """Return 2-3 random offline gaps (start_dt, end_dt) for an unreliable meter."""
    rng = random.Random(meter_id + "_offline")
    num_gaps = rng.randint(2, 3)
    gaps = []
    day_range = SIM_DAYS - 3  # keep gaps inside the window
    chosen_days = sorted(rng.sample(range(2, day_range), num_gaps))
    for start_day in chosen_days:
        gap_len = rng.randint(2, 3)  # 2-3 day gap
        gap_start = SIM_START + timedelta(days=start_day)
        gap_end = gap_start + timedelta(days=gap_len)
        gaps.append((gap_start, gap_end))
    # Merge overlapping gaps
    merged: list[tuple[datetime, datetime]] = []
    for gs, ge in gaps:
        if merged and gs < merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], ge))
        else:
            merged.append((gs, ge))
    return merged


def is_in_offline_gap(ts: datetime, gaps: list[tuple[datetime, datetime]]) -> bool:
    for gs, ge in gaps:
        if gs <= ts < ge:
            return True
    return False


# ---------------------------------------------------------------------------
# Meter configuration builder
# ---------------------------------------------------------------------------

def build_meters() -> list[dict]:
    """Build deterministic configuration for all 200 meters."""
    rng = random.Random(RANDOM_SEED)

    # Shuffle residence pool deterministically
    pool = RESIDENCE_POOL[:]
    rng.shuffle(pool)

    meters: list[dict] = []
    idx = 0  # global meter index 0..199

    for region in REGIONS:
        for _ in range(region["count"]):
            meter_id = f"TZ-DSM-{idx + 1:03d}"
            lat = region["lat_center"] + rng.uniform(
                -region["lat_jitter"], region["lat_jitter"]
            )
            lon = region["lon_center"] + rng.uniform(
                -region["lon_jitter"], region["lon_jitter"]
            )
            residence_type = pool[idx]
            anomaly_label = (
                "THEFT" if meter_id in THEFT_IDS
                else "OFFLINE" if meter_id in OFFLINE_IDS
                else None
            )
            # Starting energy accumulator (kWh) — pre-seeded so meters aren't all zero
            starting_energy = rng.uniform(500.0, 5000.0)
            # Starting remaining units (prepaid LUKU)
            starting_units = rng.uniform(20.0, 200.0)

            offline_gaps = offline_gap_ranges(meter_id) if meter_id in OFFLINE_IDS else []

            meters.append(
                {
                    "meterId": meter_id,
                    "region": region["name"],
                    "residenceType": residence_type,
                    "latitude": round(lat, 6),
                    "longitude": round(lon, 6),
                    "anomaly_label": anomaly_label,
                    "energy_kwh": starting_energy,
                    "remaining_units": starting_units,
                    "offline_gaps": offline_gaps,
                }
            )
            idx += 1

    return meters


# ---------------------------------------------------------------------------
# Power consumption model
# ---------------------------------------------------------------------------

def target_power_kw(residence_type: str, ts: datetime, meter_rng: random.Random) -> float:
    """Return instantaneous target power in kW given residence type and EAT local hour."""
    hour = ts.hour + ts.minute / 60.0  # fractional EAT hour

    if residence_type == "RESIDENTIAL":
        base = 0.10
        # Morning ramp 06:00-09:00
        morning = 0.5 * _bell(hour, center=7.5, width=1.5)
        # Evening peak 18:00-22:00
        evening = 0.8 * _bell(hour, center=20.0, width=2.0)
        power = base + morning + evening
        noise = meter_rng.gauss(0, 0.02)

    elif residence_type == "COMMERCIAL":
        base = 0.30
        # Business hours 08:00-18:00 trapezoid
        if 8.0 <= hour <= 18.0:
            business = 1.2 * _trapezoid(hour, rise_start=8.0, rise_end=9.0,
                                         fall_start=17.0, fall_end=18.0)
        else:
            business = 0.0
        power = base + business
        noise = meter_rng.gauss(0, 0.05)

    else:  # INDUSTRIAL
        base = 1.50
        # Production hours 07:00-19:00
        if 7.0 <= hour <= 19.0:
            production = 3.0 * _trapezoid(hour, rise_start=7.0, rise_end=8.0,
                                           fall_start=18.0, fall_end=19.0)
        else:
            production = 0.0
        # Random demand spike (10% chance per interval)
        spike = meter_rng.uniform(0.5, 1.5) if meter_rng.random() < 0.10 else 0.0
        power = base + production + spike
        noise = meter_rng.gauss(0, 0.15)

    return max(0.0, power + noise)


def _bell(x: float, center: float, width: float) -> float:
    """Gaussian bell curve, normalised to peak 1.0."""
    return math.exp(-0.5 * ((x - center) / width) ** 2)


def _trapezoid(x: float, rise_start: float, rise_end: float,
               fall_start: float, fall_end: float) -> float:
    """Trapezoid shape in [0, 1]."""
    if x < rise_start or x > fall_end:
        return 0.0
    if x < rise_end:
        return (x - rise_start) / (rise_end - rise_start)
    if x > fall_start:
        return 1.0 - (x - fall_start) / (fall_end - fall_start)
    return 1.0


# ---------------------------------------------------------------------------
# Reading builder
# ---------------------------------------------------------------------------

def build_reading(meter: dict, ts: datetime, meter_rng: random.Random) -> dict | None:
    """
    Build one JSON-serialisable reading for a meter at the given timestamp.
    Returns None if the meter is in an OFFLINE gap (no reading emitted).
    """
    if meter["offline_gaps"] and is_in_offline_gap(ts, meter["offline_gaps"]):
        return None

    is_theft = meter["anomaly_label"] == "THEFT"
    residence_type = meter["residenceType"]

    voltage = round(meter_rng.gauss(225.5, 3.0), 2)
    frequency = round(meter_rng.gauss(50.0, 0.15), 2)

    if is_theft:
        # THEFT: low power factor, near-zero energy delta, voltage still present
        power_factor = round(meter_rng.uniform(0.30, 0.50), 3)
        power_kw = meter_rng.uniform(0.001, 0.010)  # effectively zero load
    else:
        power_factor = round(meter_rng.uniform(0.88, 0.99), 3)
        power_kw = target_power_kw(residence_type, ts, meter_rng)

    power_w = round(power_kw * 1000.0, 2)

    # current = P / (V * pf)
    if voltage > 0 and power_factor > 0:
        current = round(power_w / (voltage * power_factor), 3)
    else:
        current = 0.0

    # Energy accumulator (kWh) — 15-minute interval = 0.25 h
    delta_kwh = power_kw * 0.25
    meter["energy_kwh"] += delta_kwh
    energy = round(meter["energy_kwh"], 4)

    # Remaining LUKU units decrease proportionally to consumption
    meter["remaining_units"] = max(0.0, meter["remaining_units"] - delta_kwh)
    remaining_units = round(meter["remaining_units"], 3)

    temperature = round(meter_rng.gauss(28.0, 3.0), 1)
    signal_strength = meter_rng.randint(-90, -50)
    battery_level = meter_rng.randint(70, 100)
    power_status = "ON" if power_w > 0.5 else "OFF"

    return {
        "meterId": meter["meterId"],
        "voltage": voltage,
        "current": current,
        "power": power_w,
        "energy": energy,
        "remainingUnits": remaining_units,
        "powerFactor": power_factor,
        "frequency": frequency,
        "temperature": temperature,
        "signalStrength": signal_strength,
        "batteryLevel": battery_level,
        "powerStatus": power_status,
        "timestamp": ts.strftime("%Y-%m-%dT%H:%M:%S"),
        "region": meter["region"],
        "residenceType": meter["residenceType"],
        "latitude": meter["latitude"],
        "longitude": meter["longitude"],
        "anomaly_label": meter["anomaly_label"],
        "source": "generator",
    }


# ---------------------------------------------------------------------------
# Kafka producer helpers
# ---------------------------------------------------------------------------

def make_producer() -> Producer:
    conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "queue.buffering.max.messages": 1_000_000,
        "queue.buffering.max.kbytes": 512_000,
        "batch.num.messages": 10_000,
        "linger.ms": 50,
        "compression.type": "lz4",
    }
    return Producer(conf)


def delivery_error_callback(err, msg):
    if err:
        print(f"[ERROR] Delivery failed for {msg.topic()}/{msg.partition()}: {err}")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    random.seed(RANDOM_SEED)

    print(f"Building meter configurations...")
    meters = build_meters()

    # Pre-build per-meter RNGs (seeded deterministically) and offline gaps already
    # embedded in each meter dict.
    meter_rngs = {m["meterId"]: random.Random(m["meterId"]) for m in meters}

    print(f"Connecting to Kafka at {KAFKA_BOOTSTRAP_SERVERS} ...")
    producer = make_producer()

    # Build the full list of timestamps: every 15 minutes for SIM_DAYS
    intervals_per_day = (24 * 60) // INTERVAL_MINUTES  # 96
    total_intervals = SIM_DAYS * intervals_per_day      # 8640
    timestamps = [
        SIM_START + timedelta(minutes=INTERVAL_MINUTES * i)
        for i in range(total_intervals)
    ]

    published = 0
    skipped_offline = 0

    print(
        f"Starting generation: {len(meters)} meters × {total_intervals} intervals "
        f"= up to {len(meters) * total_intervals:,} readings"
    )

    for ts in timestamps:
        for meter in meters:
            meter_rng = meter_rngs[meter["meterId"]]
            reading = build_reading(meter, ts, meter_rng)
            if reading is None:
                skipped_offline += 1
                continue

            payload = json.dumps(reading, ensure_ascii=False).encode("utf-8")

            # Produce with BufferError retry
            while True:
                try:
                    producer.produce(
                        TOPIC,
                        value=payload,
                        key=meter["meterId"].encode("utf-8"),
                        on_delivery=delivery_error_callback,
                    )
                    break
                except KafkaException as exc:
                    # BufferError: local queue full — poll to drain then retry
                    producer.poll(1)
                    _ = exc  # will retry

            published += 1

            # Poll periodically to serve delivery callbacks and drain internal queue
            if published % 5_000 == 0:
                producer.poll(0)

            if published % LOG_EVERY == 0:
                print(f"  Published {published:,} messages (skipped offline: {skipped_offline:,})")

    print("Flushing remaining messages to Kafka...")
    producer.flush()

    print(
        f"\nDone. Total messages published: {published:,} | "
        f"Skipped (OFFLINE gaps): {skipped_offline:,}"
    )


if __name__ == "__main__":
    main()
