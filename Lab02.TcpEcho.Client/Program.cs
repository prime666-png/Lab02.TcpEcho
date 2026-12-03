using System.Net.Sockets;
using System.Text;

namespace Lab02.TcpEcho.Client;

internal class Program
{
    private const int BufferSize = 4096;
    private static volatile bool _isRunning = true;

    private static void Main(string[] args)
    {
        Console.OutputEncoding = Encoding.UTF8;
        Console.InputEncoding = Encoding.UTF8;

        Console.WriteLine("============================================================");
        Console.WriteLine("   Lab02.TcpEcho.Client — Синхронный TCP-клиент");
        Console.WriteLine("============================================================");

        string host = "127.0.0.1";
        int port = 5000;

        if (args.Length >= 1 && !string.IsNullOrWhiteSpace(args[0]))
        {
            host = args[0];
        }
        else
        {
            Console.Write("Введите адрес сервера (Enter для 127.0.0.1): ");
            string? inputHost = Console.ReadLine()?.Trim();
            if (!string.IsNullOrWhiteSpace(inputHost))
                host = inputHost;
        }

        if (args.Length >= 2 && int.TryParse(args[1], out int argPort))
        {
            port = argPort;
        }
        else
        {
            Console.Write("Введите порт сервера (Enter для 5000): ");
            string? inputPort = Console.ReadLine()?.Trim();
            if (int.TryParse(inputPort, out int parsedPort) && parsedPort is >= 1 and <= 65535)
                port = parsedPort;
        }

        try
        {
            using TcpClient client = new();
            Console.WriteLine($"Подключение к серверу {host}:{port}...");
            client.Connect(host, port);
            Console.WriteLine("Подключение успешно установлено!");
            Console.WriteLine("Введите сообщение и нажмите Enter для отправки.");
            Console.WriteLine("Доступные команды: /clients (число активных клиентов), /exit (выход).");
            Console.WriteLine("------------------------------------------------------------");

            using NetworkStream stream = client.GetStream();

            // Отдельный фоновый поток для синхронного чтения входящих сообщений и рассылок от сервера
            Thread receiveThread = new(() => ReceiveMessagesLoop(stream))
            {
                IsBackground = true,
                Name = "ClientReceiveThread"
            };
            receiveThread.Start();

            while (_isRunning && client.Connected)
            {
                string? input = Console.ReadLine();
                if (input == null)
                    break;

                string trimmed = input.Trim();
                if (string.IsNullOrEmpty(trimmed))
                    continue;

                byte[] payload = Encoding.UTF8.GetBytes(trimmed);
                stream.Write(payload, 0, payload.Length);
                stream.Flush();

                if (trimmed.Equals("/exit", StringComparison.OrdinalIgnoreCase))
                {
                    _isRunning = false;
                    break;
                }
            }
        }
        catch (SocketException ex)
        {
            Console.WriteLine($"[SocketException] Ошибка подключения или связи ({ex.SocketErrorCode}): {ex.Message}");
        }
        catch (IOException ex)
        {
            Console.WriteLine($"[IOException] Ошибка ввода-вывода сетевого потока: {ex.Message}");
        }
        catch (Exception ex)
        {
            Console.WriteLine($"[Ошибка] {ex.Message}");
        }
        finally
        {
            _isRunning = false;
            Console.WriteLine("Работа TCP-клиента завершена.");
        }
    }

    private static void ReceiveMessagesLoop(NetworkStream stream)
    {
        byte[] buffer = new byte[BufferSize];
        try
        {
            while (_isRunning)
            {
                int bytesRead = stream.Read(buffer, 0, buffer.Length);
                if (bytesRead == 0)
                {
                    if (_isRunning)
                    {
                        Console.WriteLine("
[Инфо] Сервер закрыл соединение.");
                        _isRunning = false;
                    }
                    break;
                }

                string response = Encoding.UTF8.GetString(buffer, 0, bytesRead);
                Console.WriteLine($"Ответ сервера: {response}");
            }
        }
        catch (IOException) when (!_isRunning)
        {
            // Ожидаемое завершение чтения при выходе клиента
        }
        catch (IOException ex)
        {
            if (_isRunning)
                Console.WriteLine($"
[IOException] Соединение с сервером потеряно: {ex.Message}");
        }
        catch (SocketException ex)
        {
            if (_isRunning)
                Console.WriteLine($"
[SocketException] Ошибка сокета при чтении: {ex.Message}");
        }
        catch (ObjectDisposedException)
        {
            // Поток закрыт при выходе
        }
    }
}
