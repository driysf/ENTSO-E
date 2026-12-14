{{ config(unique_key=["zone", "ts_utc"]) }}

{{ zone_weather(source("bronze", "weather_observed")) }}
