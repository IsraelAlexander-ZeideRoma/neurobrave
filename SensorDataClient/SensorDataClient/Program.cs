using System.Text;
using System.Text.Json;
using System.Net.Http.Json;
using System.Globalization;

// data


public record AggregatedStats(
    int Count,
    double Min,
    double Max,
    double Average,
    double Sum,
    string DeviceId,
    string Channel
);

//initial response after uploading the data
public class UploadResponse
{
    public Guid UploadId { get; set; }
    public string Message { get; set; } = string.Empty;
}

// final results/status response.
public class StatusResponse
{
    public Guid UploadId { get; set; }
    public string Status { get; set; } = string.Empty;
    public string Message { get; set; } = string.Empty;
    public DateTime? UploadTime { get; set; }
    public int TotalLines { get; set; }
    public int AcceptedSamples { get; set; }
    public int RejectedLines { get; set; }
    public List<AggregatedStats>? Results { get; set; }
}


public class SensorDataClient
{
    private const string ServerBaseUrl = "http://localhost:5000";
    private readonly HttpClient _httpClient = new HttpClient();
    private const string DataFilePath = "sensor_data.csv";
    private const int PollingDelayMs = 2000; // Poll every 2 seconds

    public static async Task Main(string[] args)
    {
        Console.Title = "Sensor Data Client";
        Console.WriteLine("--- Sensor Data Client ---");

        var client = new SensorDataClient();
        await client.RunAsync();

        Console.WriteLine("\nPress any key to exit...");
        Console.ReadKey();
    }

    public async Task RunAsync()
    {
        // Read sensor_data.csv 
        string csvContent;
        try
        {
            csvContent = File.ReadAllText(DataFilePath);
            Console.WriteLine($"1. Successfully read {DataFilePath}. Total size: {csvContent.Length} bytes.");
        }
        catch (FileNotFoundException)
        {
            Console.WriteLine($"[ERROR] File '{DataFilePath}' not found. Please ensure the file is in the same directory as the client program.");
            return;
        }
        catch (Exception ex)
        {
            Console.WriteLine($"[ERROR] Failed to read file: {ex.Message}");
            return;
        }

        //  Send the sensor data 
        Guid uploadId;
        try
        {
            Console.WriteLine("\n2. Sending data to server for processing...");

            
            var content = new StringContent(csvContent, Encoding.UTF8, "text/csv");
            var response = await _httpClient.PostAsync($"{ServerBaseUrl}/api/upload", content);

            response.EnsureSuccessStatusCode();

            var uploadResponse = await response.Content.ReadFromJsonAsync<UploadResponse>();

            if (uploadResponse?.UploadId == Guid.Empty)
            {
                Console.WriteLine("[ERROR] Server returned an invalid Upload ID.");
                return;
            }

            uploadId = uploadResponse.UploadId;
            Console.WriteLine($"   SUCCESS. Server acknowledged upload. Upload ID: {uploadId}");
            Console.WriteLine($"   Server message: {uploadResponse.Message}");
        }
        catch (Exception ex)
        {
            Console.WriteLine($"[ERROR] Failed to connect to server or send data. Is the server running at {ServerBaseUrl}? Error: {ex.Message}");
            return;
        }

        // Poll the server for results
        Console.WriteLine($"\n3. Polling server for results (ID: {uploadId})...");
        StatusResponse? finalStatus = null;

        while (finalStatus == null || finalStatus.Status == "PENDING" || finalStatus.Status == "PROCESSING")
        {
            await Task.Delay(PollingDelayMs);
            Console.Write(".");

            try
            {
                var response = await _httpClient.GetAsync($"{ServerBaseUrl}/api/status/{uploadId}");
                var jsonOptions = new JsonSerializerOptions { PropertyNameCaseInsensitive = true };
                var status = await response.Content.ReadFromJsonAsync<StatusResponse>(jsonOptions);

                if (status is null) continue;

                if (status.Status == "COMPLETED" || status.Status == "FAILED")
                {
                    finalStatus = status;
                    break;
                }
            }
            catch (HttpRequestException ex) when (ex.StatusCode.HasValue && ex.StatusCode.Value == System.Net.HttpStatusCode.Accepted)
            {
                // This  expected 202 Accepted
            }
            catch (Exception ex)
            {
                Console.WriteLine($"\n[ERROR] Polling failed: {ex.Message}");
                return;
            }
        }

        //  Display summary 
        Console.WriteLine("\n\n--- Processing Results Summary ---");
        if (finalStatus == null)
        {
            Console.WriteLine("[ERROR] Failed to retrieve final status.");
            return;
        }

        Console.WriteLine($"Upload ID: {finalStatus.UploadId}");
        Console.WriteLine($"Final Status: {finalStatus.Status}");
        Console.WriteLine($"Total Lines Sent: {finalStatus.TotalLines}");
        Console.WriteLine($"Accepted Samples: {finalStatus.AcceptedSamples}");
        Console.WriteLine($"Rejected Lines: {finalStatus.RejectedLines}");

        if (finalStatus.Status == "COMPLETED" && finalStatus.Results != null)
        {
            Console.WriteLine("\n--- Aggregated Statistics ---");
            foreach (var stats in finalStatus.Results.OrderBy(s => s.DeviceId).ThenBy(s => s.Channel))
            {
                Console.WriteLine(new string('-', 50));
                Console.WriteLine($"Device/Channel: {stats.DeviceId}/{stats.Channel}");
                Console.WriteLine($"  Count: {stats.Count}");
                Console.WriteLine($"  Min Value: {stats.Min:F4}");
                Console.WriteLine($"  Max Value: {stats.Max:F4}");
                Console.WriteLine($"  Average Value: {stats.Average:F4}");
            }
            Console.WriteLine(new string('-', 50));
        }
        else if (finalStatus.Status == "FAILED")
        {
            Console.WriteLine("\nProcessing resulted in a server-side error.");
        }

        // Optional: Diagnostic Info
        await GetDiagnosticInfoAsync();
    }

    private async Task GetDiagnosticInfoAsync()
    {
        try
        {
            Console.WriteLine("\n--- Server Diagnostics ---");
            var diagnostics = await _httpClient.GetFromJsonAsync<JsonElement>($"{ServerBaseUrl}/api/diagnostics");
            Console.WriteLine(JsonSerializer.Serialize(diagnostics, new JsonSerializerOptions { WriteIndented = true }));
        }
        catch (Exception ex)
        {
            Console.WriteLine($"[WARNING] Could not retrieve server diagnostics: {ex.Message}");
        }
    }
}