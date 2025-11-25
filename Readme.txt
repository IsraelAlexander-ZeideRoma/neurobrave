Sensor Data Processing Server and Client

This repository contains two main components:

SensorDataServer: ASP.NET Core API server that handles data uploads, queues them for background processing, and provides statistical results.

SensorDataClient: C# console application that reads a CSV file and uploads it to the server.



The system currently designed to run locally using command-line


1. Start the Server (first VS solution)

The server must be running and listening before the client attempts to connect. The server is configured to listen on http://localhost:5000.

Just start from VS and keep open

2. Run the Client (second VS solution)

The client will read the dummy sensor_data.csv file (assumed to be in the same directory)
Run from VS to open second console window (or dotnet run from the project dir).


