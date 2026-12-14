{{ config(unique_key=["zone", "lead_days", "ts_utc"]) }}

{{ zone_weather(source("bronze", "weather_forecast"), keys=["lead_days"]) }}
