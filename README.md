# MQTT IoT Messaging System

This project demonstrates an MQTT-style publish/subscribe workflow for IoT sensor data. It simulates multiple sensors, routes messages through an in-memory broker, aggregates the received data, and exports both performance metrics and message samples.

[Read the full project report](report.pdf)

## What This Repo Includes

- `main.py` for sensor simulation, broker logic, analytics, and plotting
- `requirements.txt` for dependencies
- `mqtt_results.json` with analytics and summary statistics
- `mqtt_messages.json` with exported message samples
- `mqtt_analytics.png` with system metrics and sensor summaries
- `report.tex` and `report.pdf` for the written report

## Results Snapshot

- Sensors simulated: 6
- Topics used: 6
- Messages published: 120
- Runtime in the latest run: about 2.07 seconds
- Throughput in the latest run: about 57.91 messages/second

## Techniques Used

- in-memory MQTT-style broker and subscriber logic
- repeated sensor reading simulation
- per-topic aggregation and descriptive statistics
- throughput reporting
- dashboard-style plotting with Matplotlib

## Visualization

![MQTT analytics](mqtt_analytics.png)

## How To Run

```bash
python -m pip install -r requirements.txt
python main.py
```

## Output Files

- `mqtt_results.json`
- `mqtt_messages.json`
- `mqtt_analytics.png`
- `report.pdf`

## Notes

This project uses a local broker simulation rather than an external MQTT server so the full workflow stays self-contained and easy to run as a portfolio piece.
