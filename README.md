# Real-Time Air Quality Alerting — Spark Streaming + Personalized LLM Alerts

![Real-Time Air Quality Alerting](realtime-airquality-alerting.svg)

A real-time streaming pipeline that watches air quality across five Chicago-area cities and sends short, personalized health alerts — written in plain language by a small language model — whenever the air turns unhealthy, with a live Plotly dashboard to watch it happen.

## What it does

Two simulated sensor feeds stream AQI readings into PySpark Structured Streaming. The pipeline windows the readings, flags locations where the air crosses health thresholds, and a language model turns each flag into a short, friendly alert tailored to a person (a child with a respiratory condition, for example) — saved to `alerts.csv` and shown on a live auto-refreshing dashboard.

## How it works

**1. Mocked streaming sources.** Two folders (`src_a`, `src_b`) act as live feeds. A generator writes JSON events — `{location, pm25, aqi, timestamp}` — for Northbrook, Chicago, Evanston, Glenview and Schaumburg, with PM2.5 drawn around a mean of 35 and AQI derived from it.

**2. Spark Structured Streaming.** A `SparkSession` reads both folders as streams, unions them, and computes 5-minute tumbling-window aggregates per location (average AQI, max AQI, average PM2.5, event count) with a 2-minute watermark. A location is flagged when average AQI ≥ 100 or average PM2.5 ≥ 55.

**3. Personalized LLM alerts.** Each flagged window goes through `process_batch`, which calls a Hugging Face text-generation model (`openai/gpt-oss-20b` in the main flow) with a prompt built from the readings and a personalization profile (`profile.json`: name, age, whether the person is a child, whether they have a respiratory condition, city). Risk is tiered Moderate → Elevated → High from the thresholds, and bumped one level for children or people with respiratory conditions. The model replies with a short alert (under 2 sentences, 1–2 concrete actions, e.g. limit outdoor time, use a purifier). Alerts are appended to `alerts.csv`.

**4. Live dashboard.** Plotly charts auto-refresh every few seconds: an AQI time series per location with threshold lines at 100 and 150, a stacked bar of alerts by location and risk, and a table of the latest alerts.

**5. One-cell version.** The last cell is a self-contained version of the whole pipeline (install → stream → window → alert → chart) that runs for 90 seconds with a 1-minute window and the smaller CPU-friendly `Qwen/Qwen2.5-0.5B-Instruct` model.

## How to run it

Open `RealTimeAirQualityAlerting.ipynb` in Google Colab (or Jupyter) and run the cells top to bottom. It installs `pyspark`, `transformers`, `accelerate`, `datasets`, `sentencepiece` and `plotly`. The main flow uses a 20B model with `device_map="auto"`, so a GPU (Colab) is recommended; the one-cell version at the end uses the 0.5B Qwen model and runs on CPU.

## Notes

- The sensor data is **simulated**, not a live air-quality feed — the point is the streaming + alerting pipeline, so any real feed can replace the generator by writing the same JSON shape into the source folders.
- Thresholds (AQI 100 / PM2.5 55, or 90 / 40 in the one-cell version), window size and the model are all tunable at the top of the notebook / the one-cell settings block.

## Origin

This project was split out of the [shilpathota/AI_ML](https://github.com/shilpathota/AI_ML) collection, where it lived as `RealTimeAirQualityAlerting.ipynb`.
