# Woolf University. Data Engineering Course. Homework – Spark Streaming

Practice real-time data processing using Apache Spark Structured Streaming and Kafka.

## Topic

Build a streaming data processing pipeline using:

- Spark Structured Streaming
- Kafka integration
- Sliding window aggregation
- Watermarking
- Configurable alert conditions

## Main Logic

The app should demonstrate:

- Consuming IoT sensor data from Kafka
- Calculating average temperature and humidity
- Applying sliding windows and watermarks
- Loading alert conditions from a CSV file
- Evaluating alert conditions using cross joins and filtering
- Publishing generated alerts to a Kafka topic

## Streaming Configuration

- Window duration: 1 minute
- Sliding interval: 30 seconds
- Watermark duration: 10 seconds

## Verification

Document sensor data generation and alert publishing with execution screenshots.
