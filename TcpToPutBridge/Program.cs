using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;

const int DefaultPort = 8283;
const string DefaultPutUrl = "https://localhost:5001/api/messages";

int listenPort = ResolvePort(args);
string targetPutUrl = ResolveTargetUrl(args);

using CancellationTokenSource cts = new();
using HttpClient httpClient = new()
{
    Timeout = TimeSpan.FromSeconds(15)
};
TcpListener listener = new(IPAddress.Any, listenPort);

Console.CancelKeyPress += (_, eventArgs) =>
{
    eventArgs.Cancel = true;
    cts.Cancel();
};

listener.Start();
Console.WriteLine($"Escuchando TCP en 0.0.0.0:{listenPort}");
Console.WriteLine($"URL de destino para PUT: {targetPutUrl}");
Console.WriteLine("Pulsa Ctrl+C para detener.");

try
{
    while (!cts.Token.IsCancellationRequested)
    {
        TcpClient client = await listener.AcceptTcpClientAsync(cts.Token);
        _ = Task.Run(() => HandleClientAsync(client, httpClient, targetPutUrl, cts.Token), cts.Token);
    }
}
catch (OperationCanceledException)
{
    Console.WriteLine("Cancelacion solicitada. Cerrando listener...");
}
finally
{
    listener.Stop();
}

return;

async Task HandleClientAsync(
    TcpClient client,
    HttpClient clientHttp,
    string putUrl,
    CancellationToken cancellationToken)
{
    using (client)
    await using (NetworkStream networkStream = client.GetStream())
    {
        try
        {
            using StreamReader reader = new(networkStream, Encoding.UTF8, detectEncodingFromByteOrderMarks: false, bufferSize: 4096, leaveOpen: true);

            while (!cancellationToken.IsCancellationRequested)
            {
                string? line = await reader.ReadLineAsync(cancellationToken);
                if (line is null)
                {
                    break;
                }

                string receivedMessage = line.Trim();

                if (string.IsNullOrWhiteSpace(receivedMessage))
                {
                    Console.WriteLine("Mensaje TCP vacio recibido. Se ignora.");
                    continue;
                }

                Console.WriteLine($"Mensaje recibido: {receivedMessage}");

                string jsonBody = BuildJsonFromMessage(receivedMessage);
                Console.WriteLine($"JSON generado: {jsonBody}");

                await SendJsonWithPutAsync(clientHttp, putUrl, jsonBody, cancellationToken);
            }
        }
        catch (OperationCanceledException)
        {
            Console.WriteLine("Lectura de cliente cancelada.");
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Error procesando cliente TCP: {ex.Message}");
        }
    }
}

async Task SendJsonWithPutAsync(
    HttpClient clientHttp,
    string putUrl,
    string jsonBody,
    CancellationToken cancellationToken)
{
    using HttpRequestMessage request = new(HttpMethod.Put, putUrl)
    {
        Content = new StringContent(jsonBody, Encoding.UTF8, "application/json")
    };

    using HttpResponseMessage response = await clientHttp.SendAsync(request, cancellationToken);
    string responseContent = await response.Content.ReadAsStringAsync(cancellationToken);

    if (response.IsSuccessStatusCode)
    {
        Console.WriteLine($"PUT enviado correctamente ({(int)response.StatusCode}).");
    }
    else
    {
        Console.WriteLine($"PUT fallo ({(int)response.StatusCode}): {responseContent}");
    }
}

string BuildJsonFromMessage(string message)
{
    MessagePayload payload = new()
    {
        Message = message,
        ReceivedAtUtc = DateTimeOffset.UtcNow,
        Source = "TcpToPutBridge"
    };

    return JsonSerializer.Serialize(payload);
}

int ResolvePort(string[] inputArgs)
{
    string? fromArgs = ReadOptionValue(inputArgs, "--port");
    string? fromEnv = Environment.GetEnvironmentVariable("TCP_LISTEN_PORT");
    string? chosen = string.IsNullOrWhiteSpace(fromArgs) ? fromEnv : fromArgs;

    if (string.IsNullOrWhiteSpace(chosen))
    {
        return DefaultPort;
    }

    if (!int.TryParse(chosen, out int port) || port is < 1 or > 65535)
    {
        throw new ArgumentException($"Puerto no valido: {chosen}");
    }

    return port;
}

string ResolveTargetUrl(string[] inputArgs)
{
    string? fromArgs = ReadOptionValue(inputArgs, "--url");
    string? fromEnv = Environment.GetEnvironmentVariable("PUT_TARGET_URL");
    string chosen = string.IsNullOrWhiteSpace(fromArgs) ? fromEnv ?? DefaultPutUrl : fromArgs;

    if (!Uri.TryCreate(chosen, UriKind.Absolute, out Uri? uri) ||
        (uri.Scheme != Uri.UriSchemeHttp && uri.Scheme != Uri.UriSchemeHttps))
    {
        throw new ArgumentException($"URL no valida para PUT: {chosen}");
    }

    return chosen;
}

string? ReadOptionValue(string[] inputArgs, string optionName)
{
    for (int i = 0; i < inputArgs.Length - 1; i++)
    {
        if (string.Equals(inputArgs[i], optionName, StringComparison.OrdinalIgnoreCase))
        {
            return inputArgs[i + 1];
        }
    }

    return null;
}

sealed class MessagePayload
{
    public required string Message { get; init; }
    public required DateTimeOffset ReceivedAtUtc { get; init; }
    public required string Source { get; init; }
}
