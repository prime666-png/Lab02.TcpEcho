using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text;

namespace Lab02.TcpEcho.Server;

internal class Program
{
    private const int DefaultPort = 5000;
    private const int BufferSize = 4096;
    private static readonly ConcurrentDictionary<string, TcpClient> ActiveClients = new();
    private static readonly object LogLock = new();
    private static readonly string LogFilePath = "server_connections.log";
    private static volatile bool _isRunning = true;
    private static TcpListener? _listener;

    private static void Main(string[] args)
    {
        Console.OutputEncoding = Encoding.UTF8;
        Console.InputEncoding = Encoding.UTF8;

        int port = DefaultPort;
        if (args.Length > 0 && int.TryParse(args[0], out int parsedPort) && parsedPort is >= 1 and <= 65535)
        {
            port = parsedPort;
        }

        Console.WriteLine("============================================================");
        Console.WriteLine("   Lab02.TcpEcho.Server — Синхронный многопоточный TCP-сервер");
        Console.WriteLine("============================================================");
        Console.WriteLine($"Порт прослушивания: {port}");
        Console.WriteLine("Доступные команды консоли сервера:");
        Console.WriteLine("  /clients             — показать число и список активных клиентов");
        Console.WriteLine("  /broadcast <текст>   — разослать сообщение всем подключённым клиентам");
        Console.WriteLine("  /exit                — корректно остановить сервер");
        Console.WriteLine("------------------------------------------------------------");

        _listener = new TcpListener(IPAddress.Any, port);

        try
        {
            _listener.Start();
            LogEvent($"Сервер запущен на порту {port}. Ожидание подключений...");

            // Запускаем поток приёма подключений клиентов
            Thread acceptThread = new(AcceptClientsLoop)
            {
                IsBackground = true,
                Name = "AcceptClientsThread"
            };
            acceptThread.Start();

            // Цикл обработки команд администратора в консоли сервера
            while (_isRunning)
            {
                string? cmd = Console.ReadLine()?.Trim();
                if (string.IsNullOrEmpty(cmd))
                    continue;

                if (cmd.Equals("/exit", StringComparison.OrdinalIgnoreCase))
                {
                    ShutdownServer();
                    break;
                }
                else if (cmd.Equals("/clients", StringComparison.OrdinalIgnoreCase))
                {
                    Console.WriteLine($"[Сервер] Активных клиентов: {ActiveClients.Count}");
                    foreach (string ep in ActiveClients.Keys)
                    {
                        Console.WriteLine($"  - {ep}");
                    }
                }
                else if (cmd.StartsWith("/broadcast ", StringComparison.OrdinalIgnoreCase))
                {
                    string text = cmd["/broadcast ".Length..].Trim();
                    if (!string.IsNullOrEmpty(text))
                    {
                        BroadcastMessage($"[{DateTime.Now:HH:mm:ss}] [BROADCAST от сервера] {text}");
                    }
                }
                else
                {
                    Console.WriteLine("[Сервер] Неизвестная команда. Используйте /clients, /broadcast <текст> или /exit.");
                }
            }
        }
        catch (SocketException ex)
        {
            LogEvent($"[SocketException] Ошибка сокета сервера: {ex.Message} (Код: {ex.SocketErrorCode})");
        }
        catch (Exception ex)
        {
            LogEvent($"[Ошибка] Критическая ошибка сервера: {ex.Message}");
        }
        finally
        {
            ShutdownServer();
        }
    }

    private static void AcceptClientsLoop()
    {
        while (_isRunning && _listener != null)
        {
            try
            {
                TcpClient client = _listener.AcceptTcpClient();
                ThreadPool.QueueUserWorkItem(_ => HandleClient(client));
            }
            catch (SocketException) when (!_isRunning)
            {
                // Нормальное прерывание AcceptTcpClient при остановке сервера
                break;
            }
            catch (SocketException ex)
            {
                LogEvent($"[SocketException] Ошибка при принятии клиента: {ex.Message}");
            }
            catch (Exception ex)
            {
                if (_isRunning)
                    LogEvent($"[Ошибка] Исключение при приёме клиента: {ex.Message}");
            }
        }
    }

    private static void HandleClient(TcpClient client)
    {
        string clientId = client.Client.RemoteEndPoint?.ToString() ?? Guid.NewGuid().ToString();
        ActiveClients[clientId] = client;
        LogEvent($"Подключился клиент: {clientId} (Активных клиентов: {ActiveClients.Count})");

        try
        {
            using (client)
            using (NetworkStream stream = client.GetStream())
            {
                byte[] buffer = new byte[BufferSize];

                while (_isRunning && client.Connected)
                {
                    int bytesRead = stream.Read(buffer, 0, buffer.Length);
                    if (bytesRead == 0)
                    {
                        // Клиент корректно закрыл соединение
                        break;
                    }

                    string message = Encoding.UTF8.GetString(buffer, 0, bytesRead).Trim();
                    LogEvent($"Получено от [{clientId}]: {message}");

                    if (message.Equals("/exit", StringComparison.OrdinalIgnoreCase))
                    {
                        string byeResponse = $"[{DateTime.Now:HH:mm:ss}] До свидания! Соединение закрыто.";
                        SendToStream(stream, byeResponse);
                        break;
                    }

                    if (message.Equals("/clients", StringComparison.OrdinalIgnoreCase))
                    {
                        string countResponse = $"[{DateTime.Now:HH:mm:ss}] Активных клиентов на сервере: {ActiveClients.Count}";
                        SendToStream(stream, countResponse);
                        continue;
                    }

                    // Формируем ответ по требованию п. 2.2.4: [SERVER TIME] ВАШЕ СООБЩЕНИЕ
                    string serverTime = DateTime.Now.ToString("yyyy-MM-dd HH:mm:ss");
                    string response = $"[{serverTime}] {message}";
                    SendToStream(stream, response);

                    // Дополнительное задание 2.4.3: автоматическая рассылка сообщения всем остальным клиентам
                    BroadcastMessage($"[{serverTime}] [От {clientId}]: {message}", excludeClientId: clientId);
                }
            }
        }
        catch (IOException ex)
        {
            LogEvent($"[IOException] Разрыв соединения с клиентом {clientId}: {ex.Message}");
        }
        catch (SocketException ex)
        {
            LogEvent($"[SocketException] Сетевая ошибка клиента {clientId}: {ex.Message}");
        }
        catch (Exception ex)
        {
            LogEvent($"[Ошибка] Ошибка при обработке клиента {clientId}: {ex.Message}");
        }
        finally
        {
            ActiveClients.TryRemove(clientId, out _);
            LogEvent($"Клиент отключился: {clientId} (Активных клиентов: {ActiveClients.Count})");
        }
    }

    private static void SendToStream(NetworkStream stream, string text)
    {
        byte[] data = Encoding.UTF8.GetBytes(text);
        stream.Write(data, 0, data.Length);
        stream.Flush();
    }

    private static void BroadcastMessage(string message, string? excludeClientId = null)
    {
        byte[] data = Encoding.UTF8.GetBytes(message);

        foreach (var kvp in ActiveClients)
        {
            if (excludeClientId != null && kvp.Key == excludeClientId)
                continue;

            try
            {
                TcpClient targetClient = kvp.Value;
                if (targetClient.Connected)
                {
                    NetworkStream targetStream = targetClient.GetStream();
                    targetStream.Write(data, 0, data.Length);
                    targetStream.Flush();
                }
            }
            catch (Exception ex)
            {
                LogEvent($"[Предупреждение] Не удалось отправить рассылку клиенту {kvp.Key}: {ex.Message}");
            }
        }
    }

    private static void ShutdownServer()
    {
        if (!_isRunning)
            return;

        _isRunning = false;
        LogEvent("Остановка сервера и закрытие клиентских подключений...");

        try
        {
            _listener?.Stop();
        }
        catch (Exception ex)
        {
            LogEvent($"[Предупреждение] Ошибка при остановке TcpListener: {ex.Message}");
        }

        foreach (var kvp in ActiveClients)
        {
            try
            {
                kvp.Value.Close();
                kvp.Value.Dispose();
            }
            catch
            {
                // Игнорируем ошибки при закрытии сокета во время остановки
            }
        }

        ActiveClients.Clear();
        LogEvent("Сервер корректно завершил работу.");
    }

    private static void LogEvent(string text)
    {
        string logLine = $"[{DateTime.Now:yyyy-MM-dd HH:mm:ss}] {text}";
        lock (LogLock)
        {
            Console.WriteLine(logLine);
            try
            {
                File.AppendAllText(LogFilePath, logLine + Environment.NewLine, Encoding.UTF8);
            }
            catch
            {
                // В случае блокировки файла продолжаем работу без падения
            }
        }
    }
}
