# DESIGN.md


## 1. Data validation

### Rules to accept / reject / mark as suspicious


- Field Count: Line contain exactly 4 comma-separated values (timestamp_ms, device_id, channel, value)

- Timestamp: is long.

- Value: is double 

- Device/Channel ID: not empty


### Tracking valid/invalid per upload

The server uses the UploadStatus class to maintain an atomic record of data quality for each client upload:

AcceptedSamples: Incremented for every successfully parsed and validated SensorSample.

RejectedLines: Incremented for every line that fails any validation rule within the try-catch block inside ProcessCsvContentAsync.

TotalLines: Set upon completion as the sum of AcceptedSamples and RejectedLines.

### Reporting/monitoring data quality

-   invalid ratio, suspicious ratio, per‑client stats.
-   show invalid % over time.
-   alerts on thresholds.
-   logging sampled invalid lines with reasons.

------------------------------------------------------------------------

## 2. Concurrency & processing model

### Ensuring quick "send data" return

Producer-Consumer Pattern via the System.Threading.Channels.Channel<T>:

When a client calls POST /api/upload, the controller receives the CSV payload.

The EnqueueUpload method immediately wraps the data into a QueueItem and writes it to the _channel.

The method then returns Results.Accepted (HTTP 202) before any CPU-intensive work (like CSV parsing or aggregation) begins.

This ensures the HTTP request lifecycle is extremely short, guaranteeing a quick response regardless of the data size or current server load.

### Multiple clients sending simultaneously

-   Stateless ingestion.
-   Concurrent workers pop jobs from a shared queue.

Concurrency: uploads are immediately accepted and queued in the _channel. 
The DataProcessorService's ProcessQueueAsync runs on a single background thread, consuming items sequentially.

Safety: used ConcurrentDictionary and thread-safe operations (Interlocked class).

### One heavy client

other jobs will be blocked until big one completes its processing so  response time for smaller, later jobs increases, 
even though the overall system throughput remains consistent.

### Preventing system lag

not sure, may be create more server instances
------------------------------------------------------------------------

## 3. Transfer rates, buffering, and backpressure

Assume ~5000 samples/sec per client.

### Chunk/message sizes

-   Stream in 1k--5k sample chunks.
-   Server processes in batches (e.g., 1000 lines).

### Internal buffer sizes

-   Per‑worker batch buffer.
-   Aggregation map keyed by `(upload_id, device_id, channel)`.

### Per-client in-flight limits

-   Max concurrent uploads.
-   Max upload size.
-   Max simultaneous requests.

### Effects

-   Larger chunks: higher throughput, more memory, higher latency.
-   Smaller chunks: lower latency, higher overhead.

------------------------------------------------------------------------

## 4. Response time (100 ms p95)

### Sources of latency

-   Network, queueing delays.
-   Parsing, aggregation, serialization.
-   Storage reads.
-   Lock contention.
-   GC pauses.

### Changes to meet the condition


To consistently meet a 100 ms (p95) response time for statistics:

Separate Read/Write Path (CQS/CQRS):

Write Path: Keep the background processing model as is, but change where results are stored.

Read Path: The background processor should write finalized statistics into a high-speed, in-memory cache, separate from the primary application memory structure.

Partial Aggregation & Caching: For the "recent data" requirement, implement an aggregation pipeline that runs every 10 seconds and saves the latest aggregate to a dedicated cache. 
The API endpoint would query this cache directly, bypassing the large, per-upload UploadStatus object.


------------------------------------------------------------------------

## 5. Scaling out (multiple servers)

### Routing & processing

Client Routing: The load balancer should use sticky sessions (based on Client IP or a dedicated session cookie)
to route all requests from a single client to the same server instance. 

This is necessary because the UploadStatus for a job is currently stored in-memory (_uploads) on a specific instance.

How to keep statistics consistent when different instances might handle different uploads?

Stateless API: The web server instances (A, B, C) become entirely stateless.

Shared Queue: The Channel<QueueItem> must be replaced by a Shared Message Broker (e.g., Kafka or RabbitMQ). 
        All instances enqueue messages to this central queue.

Shared Storage: The _uploads ConcurrentDictionary must be replaced by a Distributed Database.
All instances read/write job status and results to this shared database.

------------------------------------------------------------------------

## 6. Logging & observability

Error,
Warning,
Information,
Debug

    Which metrics would you track to understand: processing performance, backlog size, error rates, per-client load?

use the built-in diagnostic counters like

_totalSamplesProcessed  (rate over time)

_channel.Reader.Count

_totalInvalidLines / _totalSamplesReceived (rate over time)

api_status_p95_latency_ms

samples_received_by_device_id


How would you use these metrics to detect: that the system is overloaded, that a particular client is misbehaving, that data quality has degraded?

    System Overload:

when queue_depth is consistently increasing, and samples_processed_total rate is stagnant or decreasing.

Action: Trigger autoscaling to spin up new worker instances.

    Client Misbehavior:

 High values for samples_received_by_device_id for one specific device ID, coupled with a high rejection_rate only for that device.

Action: Alert operations team to rate-limit or temporarily suspend the client device.

    Data Quality Degradation:

 rejection_rate suddenly spikes from 0% to >5% globally, or across a specific group of devices.

Action: Alert developers, review the Warning logs, 
    and potentially implement an automatic rollback/quarantine of incoming data until the parsing bug or device issue is fixed.