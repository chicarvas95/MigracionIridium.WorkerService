using Inmosat.MigracionIridium.WorkerService.SuperSocket;
using Inmosat.MigracionIridium.WorkerService.SuperSocket.Models;
using SuperSocket.Server.Abstractions;
using SuperSocket.Server.Host;
using System.Text;
using Inmosat.MigracionIridium.WorkerService.Services.LogicWorkers.Interfaces;
using System.Net.Sockets;
using System.Net;


namespace Inmosat.MigracionIridium.WorkerService.Workers
{
    public class TcpListenerIridium : BackgroundService
    {
        private readonly ILogger<TcpListenerIridium> _logger;
        
        private readonly ILogicTcpListenerIridium _logicTcpListenerIridium;
        private IServer _server;
        public bool[] InputBits = new bool[8];
        

        private bool[] ContentMap;


        public TcpListenerIridium(ILogger<TcpListenerIridium> logger, 
                                  ILogicTcpListenerIridium logicTcpListenerIridium
                                  )
        {
            _logicTcpListenerIridium = logicTcpListenerIridium;
            _logger                  = logger;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            TcpListener listener = new TcpListener(IPAddress.Any, 15640);
            listener.Start();
            _logger.LogInformation($"TCP Listener started on port 15640");

            while (!stoppingToken.IsCancellationRequested)
            {
                if (!listener.Pending())
                {
                    await Task.Delay(100, stoppingToken);
                    continue;
                }

                TcpClient client = await listener.AcceptTcpClientAsync(stoppingToken);
                _ = Task.Run(() => HandleClientAsync(client, stoppingToken));
            }
        }

        private async Task HandleClientAsync(TcpClient client, CancellationToken token)
        {
            using (client)
            using (NetworkStream stream = client.GetStream())
            {
                _logger.LogInformation("Recibiendo trama de IRIDIUM.");

                byte[] buffer = new byte[1024];
                int bytesRead = await stream.ReadAsync(buffer, 0, buffer.Length, token);

                byte[] data = new byte[bytesRead];
                if (bytesRead > 0)
                {
                    
                    await stream.WriteAsync(buffer.AsMemory(0, bytesRead), token);
                    Array.Copy(buffer, 0, data, 0, bytesRead);

                    StringBuilder hexBuilder = new StringBuilder();
                    foreach (byte b in data)
                    {
                        hexBuilder.AppendFormat(" 0x{0:X2}", b);
                    }

                    _logger.LogInformation("Message Data");
                    _logger.LogInformation("Length: {Length}", data.Length);
                    _logger.LogInformation("Hex: {Hex}", hexBuilder.ToString());

                    string ascii = Encoding.ASCII.GetString(data);
                    _logger.LogInformation("ASCII: {Ascii}", ascii);

                    try
                    {
                        await _logicTcpListenerIridium.processPacketIridium(data);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "Ocurrio un error durante el procesamiento de la trama que IRIDIUM envio.");
                    }
                }
                else
                {
                    _logger.LogInformation("Recibimos 0 bytes de IRIDIUM");
                }
            }
        }


        public override async Task StopAsync(CancellationToken cancellationToken)
        {
            if (_server != null)
            {
                await _server.StopAsync();
            }
            await base.StopAsync(cancellationToken);
        }
    }
}
