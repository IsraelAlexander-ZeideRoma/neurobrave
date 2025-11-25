using System.Collections.Concurrent;
using System.Text.Json;
using System.Globalization;
using System.Threading.Channels;

// Data structure

//Represents a single sensor reading from the CSV file.
public record SensorSample(long TimestampMs, string DeviceId, string Channel, double Value);

//Stores the aggregated statistics for a specific device and channel
public record AggregatedStats(
    int Count,
    double Min,
    double Max,
    double Average,
    double Sum,
    string DeviceId,
    string Channel
);

//Tracks the status and results of a client data upload.
public class UploadStatus
{
    public Guid UploadId { get; } = Guid.NewGuid();
    public string Status { get; set; } = "PENDING";
    public DateTime UploadTime { get; } = DateTime.UtcNow;
    public int TotalLines { get; set; } = 0;
    public int AcceptedSamples { get; set; } = 0;
    public int RejectedLines { get; set; } = 0;
    public ConcurrentDictionary<(string DeviceId, string Channel), AggregatedStats> Results { get; set; } = new();

    public bool IsComplete => Status == "COMPLETED" || Status == "FAILED";
}

//Data structure for an item placed in the processing queue.
public record QueueItem(
    Guid UploadId,
    string CsvContent,
    UploadStatus StatusReference
);

// components

// managing client uploads, background processing, and results.
public class DataProcessorService : IHostedService
{
    //  queue for work items 
    private readonly Channel<QueueItem> _channel = Channel.CreateUnbounded<QueueItem>();

    // Storage for all upload statuses and results, indexed by UploadId
    private readonly ConcurrentDictionary<Guid, UploadStatus> _uploads = new();

    // Storage for runtime diagnostics
    private long _totalSamplesReceived = 0;
    private long _totalSamplesProcessed = 0;
    private long _totalInvalidLines = 0;

    private Task _processorTask;
    private readonly CancellationTokenSource _cancellationTokenSource = new();
    private readonly ILogger<DataProcessorService> _logger;

    public DataProcessorService(ILogger<DataProcessorService> logger)
    {
        _logger = logger;
    }

    //Gets the current diagnostics.
    public object GetDiagnostics() => new
    {
        TotalSamplesReceived = Interlocked.Read(ref _totalSamplesReceived),
        TotalSamplesProcessed = Interlocked.Read(ref _totalSamplesProcessed),
        TotalInvalidLines = Interlocked.Read(ref _totalInvalidLines),
        PendingWorkItems = _channel.Reader.Count,
        ActiveUploads = _uploads.Count,
    };

    //Accepts data from the client, queues it for processing, returns the Upload ID
    public Guid EnqueueUpload(string csvContent)
    {
        var status = new UploadStatus();
        _uploads[status.UploadId] = status;

        var item = new QueueItem(status.UploadId, csvContent, status);
        _channel.Writer.TryWrite(item);

        _logger.LogInformation("Enqueued new upload {UploadId}. Pending: {Count}", status.UploadId, _channel.Reader.Count);
        return status.UploadId;
    }

    //Retrieves the status for a given Upload ID
    public UploadStatus GetUploadStatus(Guid id)
    {
        _uploads.TryGetValue(id, out var status);
        return status;
    }

    //background processing 

    public Task StartAsync(CancellationToken cancellationToken)
    {
        _processorTask = Task.Run(async () => await ProcessQueueAsync(_cancellationTokenSource.Token));
        return Task.CompletedTask;
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        _cancellationTokenSource.Cancel();
        await Task.WhenAny(_processorTask, Task.Delay(Timeout.Infinite, cancellationToken));
    }

    private async Task ProcessQueueAsync(CancellationToken cancellationToken)
    {
        await foreach (var item in _channel.Reader.ReadAllAsync(cancellationToken))
        {
            _logger.LogInformation("Starting processing for upload {UploadId}", item.UploadId);
            item.StatusReference.Status = "PROCESSING";

            try
            {
                // Core processing call
                var (stats, accepted, rejected) = await ProcessCsvContentAsync(item.CsvContent, cancellationToken);

                // Update status and results
                item.StatusReference.Results = stats;
                item.StatusReference.AcceptedSamples = accepted;
                item.StatusReference.RejectedLines = rejected;
                item.StatusReference.TotalLines = accepted + rejected;
                item.StatusReference.Status = "COMPLETED";

                // Update server diagnostics
                Interlocked.Add(ref _totalSamplesProcessed, accepted);
                Interlocked.Add(ref _totalInvalidLines, rejected);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to process upload {UploadId}", item.UploadId);
                item.StatusReference.Status = "FAILED";
            }
            _logger.LogInformation("Finished processing for upload {UploadId}", item.UploadId);
        }
    }

    // Processes the CSV content, extracts samples, computes stats, and handles errors.
    // background worker.
    private async Task<(ConcurrentDictionary<(string, string), AggregatedStats>, int accepted, int rejected)>
        ProcessCsvContentAsync(string csvContent, CancellationToken cancellationToken)
    {
        // Simulate background work delay
        await Task.Delay(500, cancellationToken);

        var samplesByGroup = new ConcurrentDictionary<(string DeviceId, string Channel), List<double>>();
        var lines = csvContent.Split(new[] { '\r', '\n' }, StringSplitOptions.RemoveEmptyEntries);

        // Skip header line 
        if (lines.Length > 0 && lines[0].Contains("timestamp_ms"))
        {
            lines = lines.Skip(1).ToArray();
        }

        int acceptedCount = 0;
        int rejectedCount = 0;

        foreach (var line in lines)
        {
            try
            {
                //  parsing
                var parts = line.Split(',');
                if (parts.Length != 4)
                {
                    rejectedCount++;
                    continue;
                }

                // extraction and validation
                if (!long.TryParse(parts[0], CultureInfo.InvariantCulture, out var timestampMs)) throw new FormatException("Invalid timestamp.");
                var deviceId = parts[1].Trim();
                var channel = parts[2].Trim();
                if (!double.TryParse(parts[3], NumberStyles.Float, CultureInfo.InvariantCulture, out var value)) throw new FormatException("Invalid value.");

                if (string.IsNullOrWhiteSpace(deviceId) || string.IsNullOrWhiteSpace(channel)) throw new FormatException("Missing device or channel ID.");

                // add valid  sample
                var key = (deviceId, channel);
                samplesByGroup.GetOrAdd(key, _ => new List<double>()).Add(value);
                acceptedCount++;
                Interlocked.Increment(ref _totalSamplesReceived); // Update server-wide count 

            }
            catch (Exception ex)
            {
                // Handle malformed lines gracefully without crashing the server
                _logger.LogWarning("Rejected malformed line: {Line}. Error: {Error}", line, ex.Message);
                rejectedCount++;
            }
        }

        // Compute statistics
        var finalStats = new ConcurrentDictionary<(string, string), AggregatedStats>();
        foreach (var (key, values) in samplesByGroup)
        {
            var count = values.Count;
            var min = values.Min();
            var max = values.Max();
            var sum = values.Sum();
            var average = sum / count;

            finalStats[key] = new AggregatedStats(
                count, min, max, average, sum, key.DeviceId, key.Channel
            );
        }

        return (finalStats, acceptedCount, rejectedCount);
    }
}


// init
public class Program
{
    public static void Main(string[] args)
    {
        var builder = WebApplication.CreateBuilder(args);

       
        // This forces the server to listen on the HTTP port the client is expecting.
        builder.WebHost.UseUrls("http://localhost:5000");
        // ------------------------------------------------------------------------

        // Configure services
        builder.Services.AddSingleton<DataProcessorService>();
        builder.Services.AddHostedService(provider => provider.GetRequiredService<DataProcessorService>());

        var app = builder.Build();

        app.UseDeveloperExceptionPage(); // since under development

        var processorService = app.Services.GetRequiredService<DataProcessorService>();

        // 1. Endpoint to accept data and queue processing (POST /api/upload)
        app.MapPost("/api/upload", async (HttpContext context) =>
        {
            using var reader = new StreamReader(context.Request.Body);
            var csvContent = await reader.ReadToEndAsync();

            // Quick check: must have some content
            if (string.IsNullOrWhiteSpace(csvContent))
            {
                return Results.BadRequest(new { Message = "Empty content provided." });
            }

            // Enqueue the job immediately and return the Upload ID
            var uploadId = processorService.EnqueueUpload(csvContent);
            return Results.Accepted($"/api/status/{uploadId}", new { UploadId = uploadId, Message = "Data received and queued for background processing." });
        });


        // 2. Endpoint to retrieve results and status (GET /api/status/{uploadId})
        app.MapGet("/api/status/{uploadId}", (Guid uploadId) =>
        {
            var status = processorService.GetUploadStatus(uploadId);

            if (status is null)
            {
                return Results.NotFound(new { Message = $"Upload ID '{uploadId}' not found." });
            }

            // Return different responses based on completion status
            if (status.Status == "COMPLETED")
            {
                return Results.Ok(new
                {
                    status.UploadId,
                    status.Status,
                    status.UploadTime,
                    status.TotalLines,
                    status.AcceptedSamples,
                    status.RejectedLines,
                    Results = status.Results.Values
                });
            }

            if (status.Status == "FAILED")
            {
                return Results.Problem(
                    statusCode: StatusCodes.Status500InternalServerError,
                    title: "Processing Failed",
                    detail: $"Processing for upload {uploadId} failed. Rejected lines: {status.RejectedLines}"
                );
            }

            // PENDING or PROCESSING (The server behaves sensibly if processing is still ongoing)
            return Results.Accepted($"/api/status/{uploadId}", new
            {
                status.UploadId,
                status.Status,
                Message = "Processing is still ongoing. Please check back later."
            });
        });


        // 3. Endpoint for runtime / diagnostic info (GET /api/diagnostics)
        app.MapGet("/api/diagnostics", () =>
        {
            return Results.Ok(processorService.GetDiagnostics());
        });


        app.Run();
    }
}