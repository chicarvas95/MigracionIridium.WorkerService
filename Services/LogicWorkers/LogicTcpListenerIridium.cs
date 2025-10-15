using Inmosat.MigracionIridium.WorkerService.Helpers;
using Inmosat.MigracionIridium.WorkerService.Models;
using Inmosat.MigracionIridium.WorkerService.Models.RabbitMQ;
using Inmosat.MigracionIridium.WorkerService.Models.RabbitMQ.CarFinderSat;
using Inmosat.MigracionIridium.WorkerService.Models.ResultadoMetodos;
using Inmosat.MigracionIridium.WorkerService.Repositories.Interfaces;
using Inmosat.MigracionIridium.WorkerService.Services.Email;
using Inmosat.MigracionIridium.WorkerService.Services.LogicWorkers.Interfaces;
using Inmosat.MigracionIridium.WorkerService.Services.ServiceLayerPattern.Interfaces;
using Microsoft.Extensions.Configuration.KeyPerFile;
using Microsoft.Extensions.Options;
using Org.BouncyCastle.Bcpg;
using RabbitMQ.Client;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics.X86;
using System.Text;
using System.Text.Json;
using static Inmosat.MigracionIridium.WorkerService.Structus.Structs;
using static Inmosat.MigracionIridium.WorkerService.Structus.Structs_Report;

namespace Inmosat.MigracionIridium.WorkerService.Services.LogicWorkers
{
    public class LogicTcpListenerIridium : ILogicTcpListenerIridium
    {
        private readonly ILogger<LogicTcpListenerIridium> _logLTLI;
        private readonly ICajaService _cajaService;
        private readonly ICajaRepository _repositorio;
        private readonly IRepositoryVoyager _repositorioVoyager;
        private readonly EmailService _emailService;
        private readonly IOptions<TracingOptions> _tracingOptions;
        private readonly Report _report;
        private IConnection _connection;
        private IModel _channel;
        private tDateTime xDT;
        private Task<int> marcagsmid;
        private int ModeloGsmID, epoch, totalLength, TimeofSession, index, CDRRefID, MarcaGsmId, packtLength, lat, lon, readsize, InputId2, InputId3, InputId4, InputId5, InputId6, InputId7, InputId8, MsgServerNum, cont, Port, DistribuidorId, MsgCount, sequence, sizeH,sizeRGR = 0;
        private int signo = 1;
        private string IMEI, MobileID, Type, dia2, mes2, year2, hh2, mm2, ssg2, ss2, msg, sFecha, PathFile, From, Pass, IPDest, Nombre, AirCraftID, Latitud, Longitud, Fecha, statusAIO1, statusAIO2, statusAIO3, statusAIO4, statusAIO5, statusAIO6, statusAIO7, statusAIO8, statusIO1, statusIO2, statusIO3, statusIO4, statusIO5, statusIO6, statusIO7, statusIO8, bytes = "";
        private byte Model, FlightState, MessageType, IOStates, resGIBS, PrN, MOHeaderIEI, SStatus, MOPayloadIEI, VH1, reserved, In_States, Out_States;
        private ushort OML, MOHeaderLength, MOMSN, MTMSN, MOPayloadLength, VLenghtPacket;
        private string resultClienteCaja;
        private short crs, alt, speed;
        private Task<bool> sended;
        private bool[] ContentMap, IOAntBits;
        private byte[] Payload;
        private bool[] InputBits = new bool[8];
        private bool[] OutputBits = new bool[8];
        private bool isPanic, Istatus1, Istatus2, Istatus3, Istatus4, Istatus5, Istatus6, Istatus7, Istatus8, isNewversion, withoutAltitude, bError, resSended, Activo, IsbuffCemex, Encolado = false;
        private const string ExchangeName = "ExchangeRabbitMQ";
        private const string QueueName = "QueueRabbitMQ";
        private const string RoutingKey = "rootMaster";
        public LogicTcpListenerIridium(ILogger<LogicTcpListenerIridium> logLTLI,
                                       ICajaService cajaService,
                                       ICajaRepository repositorio,
                                       IRepositoryVoyager repositorioVoyager,
                                       IOptions<TracingOptions> tracingOptions,
                                       IOptions<RabbitMQSettings> optionsRMQS)
        {
            var config = optionsRMQS.Value;
            _logLTLI = logLTLI;
            _cajaService = cajaService;
            _repositorio = repositorio;
            _repositorioVoyager = repositorioVoyager;
            _tracingOptions = tracingOptions;
            _report = new Report();

            var factory = new ConnectionFactory()
            {

                HostName    = config.HostName,
                UserName    = config.UserName,
                Password    = config.Password
            };

            _connection = factory.CreateConnection();
            _channel = _connection.CreateModel();

            //Declarar exchange
            _channel.ExchangeDeclare(exchange: ExchangeName, type: ExchangeType.Direct, durable: true);

            //Declarar cola
            _channel.QueueDeclare(queue: QueueName, durable: true, exclusive: false, autoDelete: false, arguments: null);

            //Enlazar la cola al exchange con routing key
            _channel.QueueBind(queue: QueueName, exchange: ExchangeName, routingKey: RoutingKey);

            _logLTLI.LogWarning("RabbitMQ inicializado");
        }

        public async Task processPacketIridium(byte[] data)
        {
            if (data.Length == 34)
            {
                IMEI = Encoding.ASCII.GetString(data, 10, 15);
                SendAnswerOutputSendToRabbitMQ(IMEI);
            }
            else
            {
                PrN = data[0]; //1
                OML = Convert.ToUInt16(data[1] << 4 | data[2]);//37
                MOHeaderIEI = data[3]; //65
                MOHeaderLength = Convert.ToUInt16(data[4] << 4 | data[5]); //21
                CDRRefID = Convert.ToInt32(data[9] << 24 | data[8] << 16 | data[7] << 8 | data[6]); //1141432385
                IMEI = Encoding.ASCII.GetString(data, 10, 15);
                SStatus = data[25];
                MOMSN = Convert.ToUInt16(data[26] << 4 | data[27]);//66
                MTMSN = Convert.ToUInt16(data[28] << 4 | data[29]);//10
                TimeofSession = Convert.ToInt32(data[33] << 24 | data[32] << 16 | data[31] << 8 | data[30]); //1869112155
                MOPayloadIEI = data[34];
                MOPayloadLength = Convert.ToUInt16(data[35] << 4 | data[36]);
                Payload = new byte[MOPayloadLength];
                Array.Copy(data, 37, Payload, 0, Payload.Length);
                index = Payload.Length;
                ModeloGsmID = await _repositorio.GetModeloIdByIMEIAsync(IMEI);
                ClienteCajaFromIMEI resultClienteCaja = await _repositorio.GetClienteCajaFromIMEIAsync(IMEI,ModeloGsmID);
                //var resultClienteCaja = await _repositorioVoyager.GetClienteCajaFromIMEIAsync(IMEI);

                if (Payload[0] == 0x83 && Payload[1] == 0x05)
                {
                    MobileID = GetMobileID(Payload).ToString("X");
                    //var (cajaId, clienteid) = await _repositorio.GetClienteCajaFromIMEIAsync(MobileID);
                }

                ModeloGsmID = _repositorio.GetModeloGsmId(resultClienteCaja.clienteID, resultClienteCaja.cajaID);
                VLenghtPacket = Convert.ToUInt16(data[index + 1] << 4 | data[index + 2]);
                VH1 = data[index];
                _logLTLI.LogInformation($"ModeloGsmID: {ModeloGsmID}");
                _logLTLI.LogInformation($"Protocol Revision Number: {PrN}");
                _logLTLI.LogInformation($"Overall Message Length: {OML}");
                _logLTLI.LogInformation($"MO Header IEI: {MOHeaderIEI}");
                _logLTLI.LogInformation($"MO Header Length: {MOHeaderLength}");
                _logLTLI.LogInformation($"CDR Reference (Auto ID): {CDRRefID}");
                _logLTLI.LogInformation($"IMEI: {IMEI}");
                _logLTLI.LogInformation($"Session Status: {SStatus}");
                _logLTLI.LogInformation($"MOMSN: {MOMSN}");
                _logLTLI.LogInformation($"MTMSN: {MTMSN}");
                _logLTLI.LogInformation($"Time of Session: {TimeofSession}");
                _logLTLI.LogInformation($"MO Payload IEI: {MOPayloadIEI}");
                _logLTLI.LogInformation($"MO Payload Length: {MOPayloadLength}");

                //bytes = "";
                foreach (byte b in Payload)
                {
                    bytes += " 0x" + b.ToString("X");
                }

                _logLTLI.LogInformation($"Payload packet: : {bytes}");
                _logLTLI.LogInformation("Validando si se envia a distribuidor");

                var resultCDC = await _repositorio.CheckDistClientAsync(IMEI);

                if (resultCDC != null)
                {
                    if (!string.IsNullOrEmpty(resultCDC.Nombre) && !string.IsNullOrEmpty(resultCDC.IPDest) && resultCDC.Activo && resultClienteCaja.clienteID != 227)
                    {
                        FwdPaccketsDist(data, IMEI, Nombre, IPDest, Port);
                    }
                    else
                    {
                        unsafe
                        {
                            fixed (byte* buffer = Payload)
                            {
                                //Memory<byte> buffer = Payload;

                                if (ModeloGsmID == 20)
                                {

                                }
                                else if (ModeloGsmID == 12) //Es CarFinderSatN
                                {
                                    _logLTLI.LogInformation("Los datos del dispositivo son de un CARFINDERSAT.");
                                    DecodeMessageCarfinder(IMEI, Payload, resultClienteCaja, ModeloGsmID);
                                }
                                else
                                {
                                    _logLTLI.LogInformation("Los datos del dispositivo NO son de un CARFINDERSAT, probablemente sean de un voyager.");
                                    //await preProcessPacketIridiumAsync(Payload, Payload.Length, buffer);
                                    preProcessPacketIridium(Payload, Payload.Length, buffer, IMEI);
                                }
                            }
                        }
                    }
                }
            }
        }
        public async Task DecodeMessageCarfinder(string IMEI, byte[] buffer, ClienteCajaFromIMEI resultClienteCaja, int ModeloGsmIDs)
        {
            int index = 0;
            //bool Encolado = false;
            totalLength = buffer.Length;
            MarcaGsmId = await _repositorio.GetMarcaGsmIdAsync(resultClienteCaja.clienteID, resultClienteCaja.cajaID);

            if (totalLength > 0)
            {
                _report.Gps = new GPS();
                _report.IMEI = IMEI;
                _report.ClienteId = resultClienteCaja.clienteID;
                _report.CajaId = resultClienteCaja.cajaID;
                _report.ModeloGsmId = ModeloGsmID;
                _report.MarcaGsmId = MarcaGsmId;

                Model = buffer[index];
                index++;
                packtLength++;

                if (Model >= 1 && Model <= 20) { Type = "Celular"; }
                else if (Model >= 21 && Model <= 40) { Type = "Satelital"; }
                else if (Model >= 41 && Model <= 50) { Type = "Hibrido"; }
                else { Type = "No definido"; }

                switch (Model)
                {
                    case 42:
                    case 22:
                        Encolado = true;
                        break;
                }

                ContentMap = GetBits(buffer[index]);
                index++;
                packtLength++;

                if (ContentMap[6]) //Si Incluye Reserved
                {
                    reserved = buffer[index];
                    index++;
                    packtLength++;
                }

                if ((buffer[index] >> 4) == 0xF)
                {
                    signo = -1;
                    buffer[index] = (byte)(buffer[index] & 0x0F);
                }
                else
                {
                    if ((buffer[index] >> 4) >= 0xC)
                    {
                        signo = -1;
                        buffer[index] = (byte)(buffer[index] - 0xC0);
                    }
                }
                lat = Convert.ToInt32((buffer[index] << 16 | buffer[index + 1] << 8 | buffer[index + 2]));
                _report.Latitud = Convert.ToDouble(lat / 10000.00) * signo; // aqui se quedo
                index += 3;
                packtLength += 3;

                if ((buffer[index] >> 4) == 0xF)
                {
                    signo = -1;
                    buffer[index] = (byte)(buffer[index] & 0x0F);
                }
                else
                {
                    if ((buffer[index] >> 4) >= 0xC)
                    {
                        signo = -1;
                        buffer[index] = (byte)(buffer[index] - 0xC0);
                    }
                }

                lon = Convert.ToInt32((buffer[index] << 16 | buffer[index + 1] << 8 | buffer[index + 2]));
                _report.Longitud = Convert.ToDouble(lon / 10000.00) * signo;
                index += 3;
                packtLength += 3;

                _report.Cmdkey = 0x43;  //Por default Posicion 

                if (_report.MarcaGsmId == 2 && ContentMap[0]) //Para incluir la fecha del equipo bit 0 encendido
                {
                    epoch = Convert.ToInt32((buffer[index] << 24 | buffer[index + 1] << 16 | buffer[index + 2] << 8 | buffer[index + 3]));

                    _report.FechaUTC = FromUnixTime(epoch);

                    index += 4;
                    packtLength += 4;
                }
                else { _report.FechaUTC = DateTime.UtcNow; } //Fecha sistema


                if (ContentMap[1]) // Incluye Speed 
                {
                    speed = Convert.ToInt16(buffer[index] << 8 | buffer[index + 1]);
                    _report.Velocidad = Convert.ToDouble(speed);
                    index += 2;
                    packtLength += 2;
                }
                if (ContentMap[2]) // Incluye Altitud
                {
                    alt = Convert.ToInt16(buffer[index] << 8 | buffer[index + 1]);
                    _report.Altitud = Convert.ToDouble(alt);
                    index += 2;
                    packtLength += 2;
                }
                if (ContentMap[3]) // Incluye Heading
                {
                    crs = Convert.ToInt16(buffer[index] << 8 | buffer[index + 1]);
                    _report.Heading = Convert.ToDouble(crs);
                    index += 2;
                    packtLength += 2;
                }
                if (ContentMap[4]) // Incluye Fix
                {
                    _report.Fix = buffer[index];
                    index++;
                    packtLength++;
                }
                if (ContentMap[5]) // Incluye Sat View
                {
                    _report.SatView = buffer[index];
                    index++;
                    packtLength++;
                }
                if (ContentMap[7]) //Inclute I/O
                {
                    resGIBS = await _cajaService.GetInputBackStatesAsync(_report.ClienteId, _report.CajaId);
                    IOAntBits = GetBits(resGIBS);
                    In_States = buffer[index];
                    //await _cajaService.SaveInputStatesAsync(_report.ClienteId, _report.CajaId, In_States); Descomentar posterior a las pruebas unitarias
                    InputBits = GetBits(In_States);
                    index++;
                    packtLength++;
                    Out_States = buffer[index];
                    OutputBits = GetBits(Out_States);
                    index++;
                    packtLength++;
                    //await SetReportInputChange(IOAntBits, InputBits, _report);
                }
                if (!Encolado)
                {

                }
                else
                {
                    switch (_report.Cmdkey)
                    {
                        case (byte)0x43: //GPSUniversal					
                                         //await _cajaService.InsHistoricoMensajesAsync(_report.CajaId, _report.ClienteId, _report.Gps.fechautc,
                                         //   null, null, null, _report.Gps.latitud, _report.Gps.longitud,
                                         //   _report.Gps.velocidad, _report.Gps.heading, _report.Gps.altitud, null, 0);
                            break;
                        case (byte)0x10:
                        case (byte)0x11: // Process Panico
                                         //IGPS e = (IGPS)_report.Gps;
                                         //await _cajaService.InsHistoricoMensajesAsync(_report.CajaId, _report.ClienteId, e.FechaUTC, "PÁNICO!", "PÁNICO!", null,
                                         //    e.Latitud, e.Longitud, e.Velocidad, e.Heading, e.Altitud, e.Fix, "P");
                            break;
                        case (byte)0x26:
                        case (byte)0x27:

                            break;
                        case (byte)0x51:

                            break;
                    }
                }
            }
            await _repositorio.SaveLogTramasCarFinderSat(_report, InputBits, OutputBits);
            SendInformationToRabbitMQ(_report, InputBits, OutputBits);
        }
        public async Task preProcessPacketIridiumAsync(byte[] buffer, int lenght, Memory<byte> data)
        {
            byte[] szMsg = buffer;
            double BckVolt = 0;
            int ModeloId = 12;

            var resultClienteCaja = await _repositorio.GetClienteCajaFromIMEIAsync(IMEI,ModeloId);
            MarcaGsmId            = await _repositorio.GetMarcaGsmIdAsync(resultClienteCaja.clienteID, resultClienteCaja.cajaID);
            ModeloGsmID           = await _repositorio.GetModeloGsmIdAsync(resultClienteCaja.clienteID, resultClienteCaja.cajaID);

            readsize = lenght;
            if (readsize > 340)
            {
                _logLTLI.LogWarning("Packet lenght - SBD messages are limited to 340 bytes\\n");
            }
            else if (readsize > 0)
            {
                byte ucPackedSize = 0;
                byte ucFieldFlags = 0;

                bool bError = false;

                switch (szMsg[0] & 0x07)
                {
                    case 0x01:
                        ucFieldFlags = 0x06;
                        ucPackedSize = 5;
                        isNewversion = true;
                        withoutAltitude = true;
                        break;
                    case 0x00:
                        //Tipo paquete de informacion minima (timestamp + coordinates)
                        ucFieldFlags = 0x4; //IO
                        ucPackedSize = 1;//12bytes esperados
                        break;
                    case 0x02:
                        //Informacion con precision de Segundos. Set flag.
                        ucFieldFlags = 0x01;
                        ucPackedSize = 1;
                        break;
                    case 0x04:
                        //Informacion con velocidad y altitud. Set flag.
                        ucFieldFlags = 0x02;
                        ucPackedSize = 6;
                        break;
                    case 0x06:
                        //Informacion con Velociodad, Altitud, Heading, precision de Segundos. Set flag
                        ucFieldFlags = 0x03;
                        ucPackedSize = 7; //7;
                                          //withoutAltitude=true;
                        if (((lenght - 1) % 16) == 0)//Quito esto para forzar la lectura a 16 bytes el GPS sin Altitud y Segundos.
                        {
                            withoutAltitude = true;
                            ucPackedSize = 5;
                        }
                        if (szMsg[0] == 0x26)
                        {
                            withoutAltitude = true;
                            ucPackedSize = 5;
                        }
                        break;
                    case 0x07:
                        //min data plus speed,alt,COG,seconds AND IO data!
                        ucFieldFlags = 0x07;
                        ucPackedSize = 8;
                        isNewversion = true;
                        break;
                    default:
                        //Tipo no soportado.
                        bError = true;
                        _logLTLI.LogWarning("Unsupported message type: " + (szMsg[0] & 0x07));
                        break;
                } //FIN DEL SWITCH
                if (!bError)
                {
                    float fSpeed = 0.0F, fCourse = 0.0F;
                    ushort usAlt = 0;
                    byte ucNumItems;
                    float fLong, fLat;
                    //tDateTime xDT;
                    //byte* pszMsg = data + 1;
                    Memory<byte> pszMsg = data.Slice(1);
                    byte[] bufpszMsg = pszMsg.ToArray();

                    DateTime Fecha;
                    byte ucDataItemFlags = Convert.ToByte(szMsg[0] & ~0x07);
                    readsize--;

                    //Cheko que informacion precede en el main message.
                    if (Convert.ToBoolean(ucDataItemFlags & 0x80) && (readsize >= 1))
                    {

                        //Informacion de la Bateria.
                        //float fVoltage = ((float)(*((byte*)pszMsg)) * (float)0.05) + (float)4.5; ANTERIORMENTE USADO
                        float fVoltage = ((float)bufpszMsg[0] * 0.05f) + 4.5f;
                        //Obtengo el  voltaje
                        _logLTLI.LogWarning("Terminal Voltage: " + fVoltage.ToString("#0.##"));
                        BckVolt = fVoltage;
                        //_cajaService.UpdVoltages(resultClienteCaja.clienteID, resultClienteCaja.cajaID, 0, fVoltage);
                        await _repositorio.UpdVoltagesAsync(resultClienteCaja.clienteID, resultClienteCaja.cajaID, 0, fVoltage);
                        //pszMsg++; ANTERIORMENTE USADO
                        pszMsg = pszMsg.Slice(1);
                        readsize--;
                    }

                    //check if log is included ===  ANTERIORMENTE USADO
                    //if (Convert.ToBoolean(ucDataItemFlags & 0x40) && (readsize >= *((byte*)pszMsg)))
                    //{
                    //    //extract the log file
                    //    //TODO
                    //    readsize -= *((byte*)pszMsg);
                    //    pszMsg += *((byte*)pszMsg);
                    //}

                    if (((ucDataItemFlags & 0x40) != 0) && (readsize >= bufpszMsg[0]))
                    { 
                        readsize -= bufpszMsg[0];
                        pszMsg = pszMsg.Slice(bufpszMsg[0]);
                        bufpszMsg = pszMsg.ToArray();
                    }

                    #region  Protocolo IO anterior
                    //Check for the IO state bit
                    if (Convert.ToBoolean(ucDataItemFlags & 0x20) && (readsize >= 1))
                    {
                        //resGIBS = _cajaService.GetInputBackStates(resultClienteCaja.clienteID, resultClienteCaja.cajaID); //ANTERIORMENTE USADO
                        resGIBS = await _repositorio.GetInputBackStatesAsync(resultClienteCaja.clienteID, resultClienteCaja.cajaID);
                        //byte IOS = (byte)(*pszMsg); ANTERIORMENTE USADO
                        byte IOS = bufpszMsg[0];
                        string sIOS = "0x" + IOS.ToString("X");
                        _logLTLI.LogWarning("Guardo nuevo Status: " + sIOS);
                        //_cajaService.SaveInputStates(resultClienteCaja.clienteID, resultClienteCaja.cajaID, IOS); ANTERIORMENTE USADO
                        await _repositorio.SaveInputStatesAsync(resultClienteCaja.clienteID, resultClienteCaja.cajaID, IOS);
                        #region validacion Inputs...
                        //Check IO state anterior bit 0 Entrada 1
                        statusAIO1 = Convert.ToBoolean((IOStates) & 0x01) ? "1" : "0";
                        //Check IO state anterior bit 1 Entrada 2
                        statusAIO2 = Convert.ToBoolean((IOStates) & 0x02) ? "1" : "0";
                        //Check IO state anterior bit 2 Entrada 3
                        statusAIO3 = Convert.ToBoolean((IOStates) & 0x04) ? "1" : "0";
                        //Check IO state anterior bit 3 Entrada 4
                        statusAIO4 = Convert.ToBoolean((IOStates) & 0x08) ? "1" : "0";
                        //Check IO state anterior bit 4 Entrada 5
                        statusAIO5 = Convert.ToBoolean((IOStates) & 0x010) ? "1" : "0";
                        //Check IO state anterior bit 5 Entrada 6
                        statusAIO6 = Convert.ToBoolean((IOStates) & 0x020) ? "1" : "0";
                        //Check IO state anterior bit 6 Entrada 7
                        statusAIO7 = Convert.ToBoolean((IOStates) & 0x040) ? "1" : "0";
                        //Check IO state anterior bit 7 Entrada 8
                        statusAIO8 = Convert.ToBoolean((IOStates) & 0x080) ? "1" : "0";

                        //Check IO state bit 0 Entrada 1
                        //statusIO1 = Convert.ToBoolean((*pszMsg) & 0x01) ? "1" : "0"; ANTERIORMENTE USADO
                        statusIO1 = ((bufpszMsg[0] & 0x01) != 0) ? "1" : "0";
                        //Check IO state bit 1 Entrada 2
                        //statusIO2 = Convert.ToBoolean((*pszMsg) & 0x02) ? "1" : "0"; ANTERIORMENTE USADO
                        statusIO2 = ((bufpszMsg[0] & 0x02) != 0) ? "1" : "0";
                        //Check IO state bit 2 Entrada 3
                        //statusIO3 = Convert.ToBoolean((*pszMsg) & 0x04) ? "1" : "0";ANTERIORMENTE USADO
                        statusIO3 = ((bufpszMsg[0] & 0x04) != 0) ? "1" : "0";
                        //Check IO state bit 3 Entrada 4
                        //statusIO4 = Convert.ToBoolean((*pszMsg) & 0x08) ? "1" : "0"; ANTERIORMENTE USADO
                        statusIO4 = ((bufpszMsg[0] & 0x08) != 0) ? "1" : "0";
                        //Check IO state bit 4 Entrada 5
                        //statusIO5 = Convert.ToBoolean((*pszMsg) & 0x010) ? "1" : "0"; ANTERIORMENTE USADO
                        statusIO5 = ((bufpszMsg[0] & 0x010) != 0) ? "1" : "0";
                        //Check IO state bit 5 Entrada 6
                        //statusIO6 = Convert.ToBoolean((*pszMsg) & 0x020) ? "1" : "0"; ANTERIORMENTE USADO
                        statusIO6 = ((bufpszMsg[0] & 0x020) != 0) ? "1" : "0";
                        //Check IO state bit 6 Entrada 7
                        //statusIO7 = Convert.ToBoolean((*pszMsg) & 0x040) ? "1" : "0"; ANTERIORMENTE USADO
                        statusIO7 = ((bufpszMsg[0] & 0x040) != 0) ? "1" : "0";
                        //Check IO state bit 7 Entrada 8
                        //statusIO8 = Convert.ToBoolean((*pszMsg) & 0x080) ? "1" : "0"; ANTERIORMENTE USADO
                        statusIO8 = ((bufpszMsg[0] & 0x080) != 0) ? "1" : "0";

                        if (statusAIO1 != statusIO1) // si hubo cambio
                        {
                            if (resultClienteCaja.clienteID == 198)//Cambiar a Cliente 198 para prueba conapesca
                            {
                                //InputId1 = 1;
                                //Istatus1 = Convert.ToBoolean((*pszMsg)& 0x01);
                                _logLTLI.LogWarning("Preparando envio de Panico");
                                isPanic = true;

                                SendPanicIOS(resultClienteCaja.clienteID, resultClienteCaja.cajaID);
                                //_cajaService.UpdFlags(resultClienteCaja.clienteID, resultClienteCaja.cajaID, true, true); ANTERIORMENTE USADO
                                await _repositorio.UpdFlagsAsync(resultClienteCaja.clienteID, resultClienteCaja.cajaID, true, true);
                            }
                            else
                            {
                                //InputId1 = 1;
                                //Istatus1 = Convert.ToBoolean((*pszMsg)& 0x01);
                                _logLTLI.LogWarning("Preparando envio de panico");
                                isPanic = true;
                            }
                        }
                        if (statusAIO2 != statusIO2) // si hubo cambio input 2 protocolo viejo
                        {
                            InputId2 = 2;
                            if (resultClienteCaja.clienteID == 198) //Cambiar a ClienteID 198 para Conapesca
                            {
                                byte[] dataIO = null;
                                string cmds = "";

                                if (statusIO2 == "0")
                                {
                                    Istatus2 = true;
                                }
                                else
                                {
                                    Istatus2 = false;
                                }

                                //_cajaService.UpdFlags(resultClienteCaja.clienteID, resultClienteCaja.cajaID, true, true); ANTERIORMENTE USADO
                                await _repositorio.UpdFlagsAsync(resultClienteCaja.clienteID, resultClienteCaja.cajaID, true, true);
                            }
                            else
                            {
                                //Istatus2 = Convert.ToBoolean((*pszMsg) & 0x02); ANTERIORMENTE USADO
                                Istatus2 = (bufpszMsg[0] & 0x02) != 0;
                            }
                        }
                        if (statusAIO3 != statusIO3) // si hubo cambio
                        {
                            InputId3 = 3;
                            //Istatus3 = Convert.ToBoolean((*pszMsg) & 0x04); ANTERIORMENTE USADO
                            Istatus3 = (bufpszMsg[0] & 0x04) != 0;
                        }
                        if (statusAIO4 != statusIO4) // si hubo cambio
                        {
                            InputId4 = 4;
                            //Istatus4 = Convert.ToBoolean((*pszMsg) & 0x08); ANTERIORMENTE USADO
                            Istatus4 = (bufpszMsg[0] & 0x08) != 0;
                        }
                        if (statusAIO5 != statusIO5) // si hubo cambio
                        {
                            InputId5 = 5;
                            //Istatus5 = Convert.ToBoolean((*pszMsg) & 0x010); ANTERIORMENTE USADO
                            Istatus5 = (bufpszMsg[0] & 0x010) != 0;
                        }
                        if (statusAIO6 != statusIO6) // si hubo cambio
                        {
                            InputId6 = 6;
                            //Istatus6 = Convert.ToBoolean((*pszMsg) & 0x020); ANTERIORMENTE USADO
                            Istatus6 = (bufpszMsg[0] & 0x020) != 0;
                        }
                        if (statusAIO7 != statusIO7) // si hubo cambio
                        {
                            InputId7 = 7;
                            //Istatus7 = Convert.ToBoolean((*pszMsg) & 0x040); ANTERIORMENTE USADO
                            Istatus7 = (bufpszMsg[0] & 0x040) != 0;
                        }
                        if (statusAIO8 != statusIO8) // si hubo cambio
                        {
                            InputId8 = 8;
                            //Istatus8 = Convert.ToBoolean((*pszMsg) & 0x080);
                            Istatus8 = (bufpszMsg[0] & 0x080) != 0;
                        }

                        _logLTLI.LogWarning($"Entrada1 status anterior: {statusAIO1}");
                        _logLTLI.LogWarning($"Entrada2 status anterior: {statusAIO2}");
                        _logLTLI.LogWarning($"Entrada3 status anterior: {statusAIO3}");
                        _logLTLI.LogWarning($"Entrada4 status anterior: {statusAIO4}");
                        _logLTLI.LogWarning($"Entrada5 status anterior: {statusAIO5}");
                        _logLTLI.LogWarning($"Entrada6 status anterior: {statusAIO6}");
                        _logLTLI.LogWarning($"Entrada7 status anterior: {statusAIO7}");
                        _logLTLI.LogWarning($"Entrada8 status anterior: {statusAIO8}");

                        _logLTLI.LogWarning($"Entrada1 Status Actual: {statusIO1}");
                        _logLTLI.LogWarning($"Entrada2 Status Actual: {statusIO2}");
                        _logLTLI.LogWarning($"Entrada3 Status Actual: {statusIO3}");
                        _logLTLI.LogWarning($"Entrada4 Status Actual: {statusIO4}");
                        _logLTLI.LogWarning($"Entrada5 Status Actual: {statusIO5}");
                        _logLTLI.LogWarning($"Entrada6 Status Actual: {statusIO6}");
                        _logLTLI.LogWarning($"Entrada7 Status Actual: {statusIO7}");
                        _logLTLI.LogWarning($"Entrada8 Status Actual: {statusIO8}");
                        #endregion

                        //pszMsg++; ANTERIORMENTE USADO
                        pszMsg = pszMsg.Slice(1);
                        readsize--;

                        #endregion //Codigo comentado para quitar protocolo de IOS viejo
                    }
                    //Reviso si hay algun mensaje de texto.
                    if (Convert.ToBoolean(ucDataItemFlags & 0x10) && (readsize >= 1))
                    {
                        //El primer byte contiene el tamaño del mensaje. Nota el mensaje debe ser <= 160 caracteres.
                        //byte ucTextMsgSize = *((byte*)pszMsg); ANTERIORMENTE USADO
                        //pszMsg++; ANTERIORMENTE USADO
                        byte ucTextMsgSize = pszMsg.Span[0];
                        pszMsg = pszMsg.Slice(1);
                        readsize--;

                        //Check the size of the received message is still ok
                        if (readsize >= ucTextMsgSize)
                        {
                            bool bNoAlphaNum = false;

                            //Display the message on the screen;
                            //Trace.WriteLine("Message Received: " + ucTextMsgSize);
                            _logLTLI.LogWarning($"Message Received: {ucTextMsgSize}");

                            //check if it is a message containing human-readable characters only

                            byte[] bmsg = new byte[ucTextMsgSize];

                            for (int i = 0; i < ucTextMsgSize; i++)
                            {
                                //byte Data = (byte)(*(pszMsg + i)); ANTERIORMENTE USADO
                                byte Data = bufpszMsg[i];
                                //printf("%0.2X ",(Data&0xFF));
                                //if(Data >= 'a') && Data <= 'z'
                                bmsg[i] = Data;
                                if ((Data < 0) && (Char.IsLetter(Convert.ToChar(Data)) || Char.IsDigit(Convert.ToChar(Data))))
                                {
                                    bNoAlphaNum = true;
                                }
                            }

                            //display alphanumberic characters if they are in the message
                            if (!bNoAlphaNum)
                            {
                                foreach (byte b in bmsg)
                                {
                                    msg += Convert.ToChar(b);
                                }
                                _logLTLI.LogWarning($"Message: {msg}");
                            }

                            //Move the pointer past the text message
                            //pszMsg += ucTextMsgSize; ANTERIORMENTE USADO
                            pszMsg = pszMsg.Slice(ucTextMsgSize);
                            readsize -= ucTextMsgSize;

                            IOStates = _cajaService.GetInputBackStates(resultClienteCaja.clienteID, resultClienteCaja.cajaID); //Para traerme el status anterior de las entradas.

                            //Obtengo los datos de la Fecha del Mensaje
                            pszMsg = vExtractTimeDataAsync(pszMsg, ref xDT);
                            readsize -= 4;
                            //GPS en  dd.ddddddd format.
                            //fLat = *((float*)pszMsg); //Latitud ANTERIORMENTE USADO
                            fLat = BitConverter.ToSingle(bufpszMsg, 0);
                            pszMsg.Slice(4);
                            //pszMsg += 4; ANTERIORMENTE USADO
                            //fLong = *((float*)pszMsg); //Longitud
                            fLong = BitConverter.ToSingle(bufpszMsg, 0);
                            //pszMsg += 4; ANTERIORMENTE USADO
                            pszMsg.Slice(4);
                            readsize -= 8;

                            //IO Data
                            byte ucIOState;

                            if (Convert.ToBoolean(ucFieldFlags & 0x04))
                            {
                                //record the IO state - displayed later.
                                //ucIOState = *pszMsg++; ANTERIORMENTE USADO
                                ucIOState = pszMsg.Span[0];
                                string sIOS = "0x" + ucIOState.ToString("X");
                                //Trace.WriteLine("Guardo nuevo Status: " + sIOS);
                                _logLTLI.LogWarning($"Guardo nuevo Status: {sIOS}");
                                //this.SaveInputStates(clienteID, cajaID, ucIOState);
                                #region validacion Inputs...
                                //Check IO state anterior bit 0 Entrada 1
                                statusAIO1 = Convert.ToBoolean((IOStates) & 0x01) ? "1" : "0";
                                //Check IO state anterior bit 1 Entrada 2
                                statusAIO2 = Convert.ToBoolean((IOStates) & 0x02) ? "1" : "0";
                                //Check IO state anterior bit 2 Entrada 3
                                statusAIO3 = Convert.ToBoolean((IOStates) & 0x04) ? "1" : "0";
                                //Check IO state anterior bit 3 Entrada 4
                                statusAIO4 = Convert.ToBoolean((IOStates) & 0x08) ? "1" : "0";
                                //Check IO state anterior bit 4 Entrada 5
                                statusAIO5 = Convert.ToBoolean((IOStates) & 0x010) ? "1" : "0";
                                //Check IO state anterior bit 5 Entrada 6
                                statusAIO6 = Convert.ToBoolean((IOStates) & 0x020) ? "1" : "0";
                                //Check IO state anterior bit 6 Entrada 7
                                statusAIO7 = Convert.ToBoolean((IOStates) & 0x040) ? "1" : "0";
                                //Check IO state anterior bit 7 Entrada 8
                                statusAIO8 = Convert.ToBoolean((IOStates) & 0x080) ? "1" : "0";

                                //Check IO state bit 0 Entrada 1
                                statusIO1 = Convert.ToBoolean((ucIOState) & 0x01) ? "1" : "0";
                                //Check IO state bit 1 Entrada 2
                                statusIO2 = Convert.ToBoolean((ucIOState) & 0x02) ? "1" : "0";
                                //Check IO state bit 2 Entrada 3
                                statusIO3 = Convert.ToBoolean((ucIOState) & 0x04) ? "1" : "0";
                                //Check IO state bit 3 Entrada 4
                                statusIO4 = Convert.ToBoolean((ucIOState) & 0x08) ? "1" : "0";
                                //Check IO state bit 4 Entrada 5
                                statusIO5 = Convert.ToBoolean((ucIOState) & 0x010) ? "1" : "0";
                                //Check IO state bit 5 Entrada 6
                                statusIO6 = Convert.ToBoolean((ucIOState) & 0x020) ? "1" : "0";
                                //Check IO state bit 6 Entrada 7
                                statusIO7 = Convert.ToBoolean((ucIOState) & 0x040) ? "1" : "0";
                                //Check IO state bit 7 Entrada 8
                                statusIO8 = Convert.ToBoolean((ucIOState) & 0x080) ? "1" : "0";

                                if (statusAIO1 != statusIO1) // si hubo cambio
                                {
                                    if (resultClienteCaja.clienteID == 198)// Cambiar a ClienteID 198 para conapesca
                                    {
                                        _logLTLI.LogWarning("Preparando envio de Panico");
                                        isPanic = true;
                                        SendPanicIOS(resultClienteCaja.clienteID, resultClienteCaja.cajaID);
                                        await _repositorio.UpdFlagsAsync(resultClienteCaja.clienteID, resultClienteCaja.cajaID, true, true);
                                    }
                                    else
                                    {
                                        _logLTLI.LogWarning("Preparando envio de Panico");
                                        isPanic = true;
                                        MessageType = 32;
                                    }
                                }

                                if (statusAIO2 != statusIO2) // si hubo cambio
                                {
                                    InputId2 = 2;
                                    if (resultClienteCaja.clienteID == 198) // Cambiar a ClienteID 198 para conapesca
                                    {
                                        byte[] dataIO = null;
                                        string cmds = "";

                                        if (statusIO2 == "0")
                                        {
                                            Istatus2 = true;
                                        }
                                        else
                                        {
                                            Istatus2 = false;
                                        }
                                        //_cajaService.UpdFlags(resultClienteCaja.clienteID, resultClienteCaja.cajaID, true, true);
                                        await _repositorio.UpdFlagsAsync(resultClienteCaja.clienteID, resultClienteCaja.cajaID, true, true);
                                    }
                                    else
                                    {
                                        Istatus2 = Convert.ToBoolean((ucIOState) & 0x02);
                                    }
                                }
                                if (statusAIO3 != statusIO3) // si hubo cambio
                                {
                                    InputId3 = 3;
                                    Istatus3 = Convert.ToBoolean((ucIOState) & 0x04);
                                }
                                if (statusAIO4 != statusIO4) // si hubo cambio
                                {
                                    InputId4 = 4;
                                    Istatus4 = Convert.ToBoolean((ucIOState) & 0x08);
                                }
                                if (statusAIO5 != statusIO5) // si hubo cambio
                                {
                                    InputId5 = 5;
                                    Istatus5 = Convert.ToBoolean((ucIOState) & 0x010);
                                }
                                if (statusAIO6 != statusIO6) // si hubo cambio
                                {
                                    InputId6 = 6;
                                    Istatus6 = Convert.ToBoolean((ucIOState) & 0x020);
                                }
                                if (statusAIO7 != statusIO7) // si hubo cambio
                                {
                                    InputId7 = 7;
                                    Istatus7 = Convert.ToBoolean((ucIOState) & 0x040);
                                }
                                if (statusAIO8 != statusIO8) // si hubo cambio
                                {
                                    InputId8 = 8;
                                    Istatus8 = Convert.ToBoolean((ucIOState) & 0x080);
                                }

                                _logLTLI.LogWarning($"Entrada1 Status Anterior: {statusAIO1}");
                                _logLTLI.LogWarning($"Entrada2 Status Anterior: {statusAIO2}");
                                _logLTLI.LogWarning($"Entrada3 Status Anterior: {statusAIO3}");
                                _logLTLI.LogWarning($"Entrada4 Status Anterior: {statusAIO4}");
                                _logLTLI.LogWarning($"Entrada5 Status Anterior: {statusAIO5}");
                                _logLTLI.LogWarning($"Entrada6 Status Anterior: {statusAIO6}");
                                _logLTLI.LogWarning($"Entrada7 Status Anterior: {statusAIO7}");
                                _logLTLI.LogWarning($"Entrada8 Status Anterior: {statusAIO8}");


                                _logLTLI.LogWarning($"Entrada1 Status Actual: {statusIO1}");
                                _logLTLI.LogWarning($"Entrada2 Status Actual: {statusIO2}");
                                _logLTLI.LogWarning($"Entrada3 Status Actual: {statusIO3}");
                                _logLTLI.LogWarning($"Entrada4 Status Actual: {statusIO4}");
                                _logLTLI.LogWarning($"Entrada5 Status Actual: {statusIO5}");
                                _logLTLI.LogWarning($"Entrada6 Status Actual: {statusIO6}");
                                _logLTLI.LogWarning($"Entrada7 Status Actual: {statusIO7}");
                                _logLTLI.LogWarning($"Entrada8 Status Actual: {statusIO8}");
                                #endregion
                            }

                            //altitude and speed
                            if (Convert.ToBoolean(ucFieldFlags & 0x02))
                            {
                                if (!withoutAltitude)
                                {
                                    //altitude
                                    //usAlt = *((ushort*)pszMsg); ANTERIORMENTE USADO
                                    usAlt = BitConverter.ToUInt16(bufpszMsg, 0);
                                    pszMsg.Slice(2);
                                    //pszMsg += 2;
                                }
                                //speed (recorded in 0.1kmh increments)
                                //fSpeed = *((ushort*)pszMsg); ANTERIORMENTE USADO
                                fSpeed = BitConverter.ToUInt16(bufpszMsg, 0);
                                fSpeed /= 10;
                                //pszMsg += 2; ANTERIORMENTE USADO
                                pszMsg.Slice(2);
                                //course
                                //fCourse = *((ushort*)pszMsg);
                                fCourse = BitConverter.ToUInt16(bufpszMsg, 0);
                                fCourse /= 100;
                                //pszMsg += 2;
                                pszMsg.Slice(2);
                                readsize -= 4;
                            }

                            #region Date Validations ...
                            //check if seconds are included
                            if (Convert.ToBoolean(ucFieldFlags & 0x01))
                            {
                                //xDT.second = *pszMsg++; ANTERIORMENTE USADO
                                xDT.second = pszMsg.Span[0];
                                pszMsg = pszMsg.Slice(1);
                            }

                            string dia = "";
                            string mes = "";
                            string year = "";
                            string hh = "";
                            string mm = "";
                            string ss = "";

                            if (xDT.second > 0)
                            {
                                dia = xDT.day < 10 ? "0" + xDT.day.ToString() : xDT.day.ToString();
                                mes = xDT.month < 10 ? "0" + xDT.month.ToString() : xDT.month.ToString();
                                year = Convert.ToString(xDT.year - 2000);
                                hh = xDT.hour < 10 ? "0" + xDT.hour.ToString() : xDT.hour.ToString();
                                mm = xDT.minute < 10 ? "0" + xDT.minute.ToString() : xDT.minute.ToString();
                                ss = xDT.second < 10 ? "0" + xDT.second.ToString() : xDT.second.ToString();

                                sFecha = dia + mes + year + hh + mm + ss;

                            }
                            else
                            {
                                dia = xDT.day < 10 ? "0" + xDT.day.ToString() : xDT.day.ToString();
                                mes = xDT.month < 10 ? "0" + xDT.month.ToString() : xDT.month.ToString();
                                year = Convert.ToString(xDT.year - 2000);
                                hh = xDT.hour < 10 ? "0" + xDT.hour.ToString() : xDT.hour.ToString();
                                mm = xDT.minute < 10 ? "0" + xDT.minute.ToString() : xDT.minute.ToString();

                                sFecha = dia + mes + year + hh + mm + "00";
                            }

                            #endregion

                            _logLTLI.LogWarning($"Latitud: {fLat.ToString("#0.####")}, Longitud: {fLong.ToString("#0.####")}, Vel: {fSpeed} km/h, Heading: {fCourse}, Altitud: {usAlt} ");
                            if (await _repositorio.EsClienteAereoAsync(resultClienteCaja.clienteID))
                            {
                                //FlightState = _cajaService.ProcessFlightValidations(resultClienteCaja.clienteID, resultClienteCaja.cajaID, Convert.ToDouble(fLat),
                                FlightState = await _repositorio.ProcessFlightValidationsAsync(resultClienteCaja.clienteID, resultClienteCaja.cajaID, Convert.ToDouble(fLat),
                                    Convert.ToDouble(fLong), Convert.ToDouble(fSpeed), Convert.ToDouble(usAlt));
                            }

                            //_cajaService.UpdGPSData(resultClienteCaja.clienteID, resultClienteCaja.cajaID, Convert.ToDouble(fSpeed),
                            //    Convert.ToDouble(fCourse), Convert.ToDouble(usAlt));
                            await _repositorio.UpdGPSDataAsync(resultClienteCaja.clienteID, resultClienteCaja.cajaID, Convert.ToDouble(fSpeed),
                                Convert.ToDouble(fCourse), Convert.ToDouble(usAlt));
                            
                            //Report report = new Report();
                            _report.ClienteId   = resultClienteCaja.clienteID;
                            _report.CajaId      = resultClienteCaja.cajaID;
                            _report.MarcaGsmId  = Convert.ToInt16(MarcaGsmId);
                            _report.ModeloGsmId = Convert.ToInt16(ModeloGsmID);

                            _report.Cmdkey        = !isPanic ? (byte)0x43 : (byte)0x11;
                            _report.Gps.latitud   = Convert.ToDouble(fLat.ToString("#0.####"));
                            _report.Gps.longitud  = Convert.ToDouble(fLong.ToString("#0.####"));
                            _report.Gps.velocidad = Convert.ToDouble(fSpeed.ToString("#0.##"));
                            _report.Gps.heading   = Convert.ToDouble(fCourse.ToString("#0.##"));
                            _report.Gps.altitud   = usAlt;
                            _report.Gps.fix       = (byte)0x1;
                            _report.bckvolt       = BckVolt;

                            if (await _repositorio.EsClienteAereoAsync(resultClienteCaja.clienteID) && FlightState > 0)//if(clienteID==2 && FlightState>0)
                            {
                                GetFlightEventReport(FlightState, _report);
                            }

                            if (Convert.ToInt16(MarcaGsmId) == 2)
                            {
                                //PRINTING TO SCREEN
                                if (Convert.ToBoolean(ucFieldFlags & 0x01))
                                {
                                    //print date and time with seconds
                                    Fecha = new DateTime(xDT.year,
                                        (int)xDT.month,
                                        (int)xDT.day,
                                        (int)xDT.hour,
                                        (int)xDT.minute,
                                        (int)xDT.second);
                                    _logLTLI.LogError($"Fecha: {Fecha.ToString()}");
                                }
                                else
                                {
                                    //print date and time
                                    Fecha = new DateTime(xDT.year,
                                        (int)xDT.month,
                                        (int)xDT.day,
                                        (int)xDT.hour,
                                        (int)xDT.minute, 0);
                                    _logLTLI.LogError($"Fecha: {Fecha.ToString()}");
                                }
                                //GPSReport = AddDate(sFecha,GPSReport);
                                _report.Gps.fechautc = Fecha; //Fecha equipo
                            }
                            else
                            {
                                _report.Gps.fechautc = DateTime.UtcNow;
                            }
                            isNewversion = true;
                            //receiveMessageUniversal(report); VALIDAR POSTERIORMENTE ACOPLACION.

                            if (await _repositorio.EsClienteAereoAsync(resultClienteCaja.clienteID) && resultClienteCaja.clienteID == 227)// Es Semar
                            {
                                byte[] sbuffer = GenerateSemarPacket(IMEI, resultClienteCaja.clienteID, resultClienteCaja.cajaID, Convert.ToDouble(fLat),
                                    Convert.ToDouble(fLong), Convert.ToDouble(fSpeed),
                                    Convert.ToDouble(fCourse), Convert.ToDouble(usAlt), MessageType, _report.Gps.fechautc);
                                SendToSemar(buffer, IMEI);
                            }
                            Thread.Sleep(2000);
                            Istatus1 = false;
                            InputId2 = 0;
                            InputId3 = 0;
                            InputId4 = 0;
                            InputId5 = 0;
                            InputId6 = 0;
                            InputId7 = 0;
                            InputId8 = 0;
                        }//FIN readsize >= ucTextMsgSize
                        else
                        {

                        }
                    }

                    if (Convert.ToBoolean(ucDataItemFlags & 0x08) && (readsize >= 3))
                    {
                        //uint uiADCVal = (byte)*pszMsg++; //ANTERIORMENTE USADO
                        uint uiADCVal = pszMsg.Span[0];
                        pszMsg = pszMsg.Slice(1);

                        //uiADCVal += (((uint)(*pszMsg) & 0x0F) << 8); ANTERIORMENTE USADO
                        uiADCVal = ((uint)(pszMsg.Span[0] & 0x0F) << 8);
                        pszMsg = pszMsg.Slice(1);
                        //ADC data included
                        _logLTLI.LogWarning($"ADC 1: {uiADCVal}");
                        //Get ADC2 value
                        //uiADCVal = (((uint)(*pszMsg++) >> 4) & 0x0F); ANTERIORMENTE USADO
                        uiADCVal = ((uint)(pszMsg.Span[0]) >> 4) & 0x0F;
                        pszMsg = pszMsg.Slice(1);

                        //uiADCVal += ((uint)(*pszMsg++) << 4); ANTERIORMENTE USADO
                        uiADCVal = ((uint)(pszMsg.Span[0] << 4));
                        pszMsg = pszMsg.Slice(1);

                        _logLTLI.LogWarning($"ADC 1: {uiADCVal}");
                        readsize -= 3;
                    }
                    ucNumItems = 0; //Contador.
                    ucPackedSize += 11; // para determinar el tamaño de los paquetes.
                    for (; readsize >= ucPackedSize; readsize -= ucPackedSize)
                    {
                        //isPanic= false;
                        IOStates = await _repositorio.GetInputBackStatesAsync(resultClienteCaja.clienteID, resultClienteCaja.cajaID); //Para traerme el status anterior de las entradas.
                        _logLTLI.LogWarning($"GPS Fix: {++ucNumItems}");
                        pszMsg = vExtractTimeDataAsync(pszMsg, ref xDT);

                        //GPS en  dd.ddddddd format.
                        //fLat = *((float*)pszMsg); //Latitud ANTERIORMENTE USADO
                        fLat = BitConverter.ToSingle(bufpszMsg,0);
                        //pszMsg += 4; ANTERIORMENTE USADO
                        pszMsg = pszMsg.Slice(4);

                        //fLong = *((float*)pszMsg); //Longitud ANTERIORMENTE USADO
                        fLong = BitConverter.ToSingle(bufpszMsg,0);
                        pszMsg = pszMsg.Slice(4);
                        //pszMsg += 4;

                        //IO data
                        byte ucIOState;
                        if (Convert.ToBoolean(ucFieldFlags & 0x04))
                        {
                            //record the IO state - displayed later.
                            //ucIOState = *pszMsg++; ANTERIORMENTE USADO
                            ucIOState = pszMsg.Span[0];
                            pszMsg = pszMsg.Slice(1);

                            string sIOS = "0x" + ucIOState.ToString("X");
                            _logLTLI.LogWarning($"Guardo nuevo Status {sIOS}");
                            if (resultClienteCaja.clienteID == 224) // || clienteID == 2)
                            {
                                _logLTLI.LogWarning($"Validacion Emsat IOState {ucIOState}");
                                if (ucIOState > 0)
                                {
                                    await _repositorio.SaveInputStatesAsync(resultClienteCaja.clienteID, resultClienteCaja.cajaID, ucIOState);
                                    #region validacion Inputs...
                                    //Check IO state anterior bit 0 Entrada 1
                                    statusAIO1 = Convert.ToBoolean((IOStates) & 0x01) ? "1" : "0";
                                    //Check IO state anterior bit 1 Entrada 2
                                    statusAIO2 = Convert.ToBoolean((IOStates) & 0x02) ? "1" : "0";
                                    //Check IO state anterior bit 2 Entrada 3
                                    statusAIO3 = Convert.ToBoolean((IOStates) & 0x04) ? "1" : "0";
                                    //Check IO state anterior bit 3 Entrada 4
                                    statusAIO4 = Convert.ToBoolean((IOStates) & 0x08) ? "1" : "0";
                                    //Check IO state anterior bit 4 Entrada 5
                                    statusAIO5 = Convert.ToBoolean((IOStates) & 0x010) ? "1" : "0";
                                    //Check IO state anterior bit 5 Entrada 6
                                    statusAIO6 = Convert.ToBoolean((IOStates) & 0x020) ? "1" : "0";
                                    //Check IO state anterior bit 6 Entrada 7
                                    statusAIO7 = Convert.ToBoolean((IOStates) & 0x040) ? "1" : "0";
                                    //Check IO state anterior bit 7 Entrada 8
                                    statusAIO8 = Convert.ToBoolean((IOStates) & 0x080) ? "1" : "0";

                                    //Check IO state bit 0 Entrada 1
                                    statusIO1 = Convert.ToBoolean((ucIOState) & 0x01) ? "1" : "0";
                                    //Check IO state bit 1 Entrada 2
                                    statusIO2 = Convert.ToBoolean((ucIOState) & 0x02) ? "1" : "0";
                                    //Check IO state bit 2 Entrada 3
                                    statusIO3 = Convert.ToBoolean((ucIOState) & 0x04) ? "1" : "0";
                                    //Check IO state bit 3 Entrada 4
                                    statusIO4 = Convert.ToBoolean((ucIOState) & 0x08) ? "1" : "0";
                                    //Check IO state bit 4 Entrada 5
                                    statusIO5 = Convert.ToBoolean((ucIOState) & 0x010) ? "1" : "0";
                                    //Check IO state bit 5 Entrada 6
                                    statusIO6 = Convert.ToBoolean((ucIOState) & 0x020) ? "1" : "0";
                                    //Check IO state bit 6 Entrada 7
                                    statusIO7 = Convert.ToBoolean((ucIOState) & 0x040) ? "1" : "0";
                                    //Check IO state bit 7 Entrada 8
                                    statusIO8 = Convert.ToBoolean((ucIOState) & 0x080) ? "1" : "0";

                                    if (statusAIO1 != statusIO1) // si hubo cambio
                                    {
                                        if (resultClienteCaja.clienteID == 198)// Cambiar a ClienteID 198 para conapesca
                                        {
                                            //InputId1 = 1;
                                            //Istatus1 = Convert.ToBoolean((*pszMsg)& 0x01);
                                            _logLTLI.LogWarning("Preparando envio de Panico");
                                            isPanic = true;
                                            //report.CmdKey = 0x11;
                                            SendPanicIOS(resultClienteCaja.clienteID, resultClienteCaja.cajaID);
                                            //_cajaService.UpdFlags(resultClienteCaja.clienteID, resultClienteCaja.cajaID, true, true); ANTERIORMENTE USADO
                                            await _repositorio.UpdFlagsAsync(resultClienteCaja.clienteID, resultClienteCaja.cajaID, true, true);
                                        }
                                        else
                                        {
                                            //InputId1 = 1;
                                            //Istatus1 = Convert.ToBoolean((*pszMsg)& 0x01);
                                            _logLTLI.LogWarning("Preparando envio de Panico");
                                            isPanic = true;
                                            //report.CmdKey = 0x11;
                                        }
                                    }

                                    if (statusAIO2 != statusIO2) // si hubo cambio
                                    {
                                        InputId2 = 2;
                                        if (resultClienteCaja.clienteID == 198) // Cambiar a ClienteID 198 para conapesca
                                        {
                                            byte[] dataIO = null;
                                            string cmds = "";
                                            if (statusIO2 == "0")
                                            {
                                                //Istatus2 = Convert.ToBoolean((ucIOState)& 0x02);
                                                Istatus2 = true;
                                                //cmds = "SIO,6,1"; //Comentar en caso de no usar
                                                //dataIO = new UTF8Encoding(true).GetBytes(cmds); //Comentar en caso de no usar
                                                //SendData(clienteID,cajaID,dataIO); //Comentar en caso de no usar

                                            }
                                            else
                                            {
                                                Istatus2 = false;
                                                //cmds = "SIO,6,0"; //Comentar en caso de no usar
                                                //dataIO = new UTF8Encoding(true).GetBytes(cmds); //Comentar en caso de no usar
                                                //SendData(clienteID,cajaID,dataIO); //Comentar en caso de no usar
                                            }
                                            await _repositorio.UpdFlagsAsync(resultClienteCaja.clienteID, resultClienteCaja.cajaID, true, true);
                                        }
                                        else
                                        {
                                            Istatus2 = Convert.ToBoolean((ucIOState) & 0x02);
                                        }
                                    }

                                    if (statusAIO3 != statusIO3) // si hubo cambio
                                    {
                                        InputId3 = 3;
                                        Istatus3 = Convert.ToBoolean((ucIOState) & 0x04);
                                    }
                                    if (statusAIO4 != statusIO4) // si hubo cambio
                                    {
                                        InputId4 = 4;
                                        Istatus4 = Convert.ToBoolean((ucIOState) & 0x08);
                                    }
                                    if (statusAIO5 != statusIO5) // si hubo cambio
                                    {
                                        InputId5 = 5;
                                        Istatus5 = Convert.ToBoolean((ucIOState) & 0x010);
                                    }
                                    if (statusAIO6 != statusIO6) // si hubo cambio
                                    {
                                        InputId6 = 6;
                                        Istatus6 = Convert.ToBoolean((ucIOState) & 0x020);
                                    }
                                    if (statusAIO7 != statusIO7) // si hubo cambio
                                    {
                                        InputId7 = 7;
                                        Istatus7 = Convert.ToBoolean((ucIOState) & 0x040);
                                    }
                                    if (statusAIO8 != statusIO8) // si hubo cambio
                                    {
                                        InputId8 = 8;
                                        Istatus8 = Convert.ToBoolean((ucIOState) & 0x080);
                                    }

                                    _logLTLI.LogWarning($"Entrada1 Status Anterior: {statusAIO1}");
                                    _logLTLI.LogWarning($"Entrada2 Status Anterior: {statusAIO2}");
                                    _logLTLI.LogWarning($"Entrada3 Status Anterior: {statusAIO3}");
                                    _logLTLI.LogWarning($"Entrada4 Status Anterior: {statusAIO4}");
                                    _logLTLI.LogWarning($"Entrada5 Status Anterior: {statusAIO5}");
                                    _logLTLI.LogWarning($"Entrada6 Status Anterior: {statusAIO6}");
                                    _logLTLI.LogWarning($"Entrada7 Status Anterior: {statusAIO7}");
                                    _logLTLI.LogWarning($"Entrada8 Status Anterior: {statusAIO8}");

                                    _logLTLI.LogWarning($"Entrada1 Status Actual: {statusIO1}");
                                    _logLTLI.LogWarning($"Entrada2 Status Actual: {statusIO2}");
                                    _logLTLI.LogWarning($"Entrada3 Status Actual: {statusIO3}");
                                    _logLTLI.LogWarning($"Entrada4 Status Actual: {statusIO4}");
                                    _logLTLI.LogWarning($"Entrada5 Status Actual: {statusIO5}");
                                    _logLTLI.LogWarning($"Entrada6 Status Actual: {statusIO6}");
                                    _logLTLI.LogWarning($"Entrada7 Status Actual: {statusIO7}");
                                    _logLTLI.LogWarning($"Entrada8 Status Actual: {statusIO8}");
                                    #endregion
                                }
                            }
                            else
                            {
                                //_cajaService.SaveInputStates(resultClienteCaja.clienteID, resultClienteCaja.cajaID, ucIOState);
                                #region validacion Inputs...
                                //Check IO state anterior bit 0 Entrada 1
                                statusAIO1 = Convert.ToBoolean((IOStates) & 0x01) ? "1" : "0";
                                //Check IO state anterior bit 1 Entrada 2
                                statusAIO2 = Convert.ToBoolean((IOStates) & 0x02) ? "1" : "0";
                                //Check IO state anterior bit 2 Entrada 3
                                statusAIO3 = Convert.ToBoolean((IOStates) & 0x04) ? "1" : "0";
                                //Check IO state anterior bit 3 Entrada 4
                                statusAIO4 = Convert.ToBoolean((IOStates) & 0x08) ? "1" : "0";
                                //Check IO state anterior bit 4 Entrada 5
                                statusAIO5 = Convert.ToBoolean((IOStates) & 0x010) ? "1" : "0";
                                //Check IO state anterior bit 5 Entrada 6
                                statusAIO6 = Convert.ToBoolean((IOStates) & 0x020) ? "1" : "0";
                                //Check IO state anterior bit 6 Entrada 7
                                statusAIO7 = Convert.ToBoolean((IOStates) & 0x040) ? "1" : "0";
                                //Check IO state anterior bit 7 Entrada 8
                                statusAIO8 = Convert.ToBoolean((IOStates) & 0x080) ? "1" : "0";

                                //Check IO state bit 0 Entrada 1
                                statusIO1 = Convert.ToBoolean((ucIOState) & 0x01) ? "1" : "0";
                                //Check IO state bit 1 Entrada 2
                                statusIO2 = Convert.ToBoolean((ucIOState) & 0x02) ? "1" : "0";
                                //Check IO state bit 2 Entrada 3
                                statusIO3 = Convert.ToBoolean((ucIOState) & 0x04) ? "1" : "0";
                                //Check IO state bit 3 Entrada 4
                                statusIO4 = Convert.ToBoolean((ucIOState) & 0x08) ? "1" : "0";
                                //Check IO state bit 4 Entrada 5
                                statusIO5 = Convert.ToBoolean((ucIOState) & 0x010) ? "1" : "0";
                                //Check IO state bit 5 Entrada 6
                                statusIO6 = Convert.ToBoolean((ucIOState) & 0x020) ? "1" : "0";
                                //Check IO state bit 6 Entrada 7
                                statusIO7 = Convert.ToBoolean((ucIOState) & 0x040) ? "1" : "0";
                                //Check IO state bit 7 Entrada 8
                                statusIO8 = Convert.ToBoolean((ucIOState) & 0x080) ? "1" : "0";

                                if (statusAIO1 != statusIO1) // si hubo cambio
                                {
                                    if (resultClienteCaja.clienteID == 198)// Cambiar a ClienteID 198 para conapesca
                                    {
                                        //InputId1 = 1;
                                        //Istatus1 = Convert.ToBoolean((*pszMsg)& 0x01);
                                        _logLTLI.LogWarning("Preparando envio de Panico");
                                        isPanic = true;
                                        //report.CmdKey = 0x11;
                                        SendPanicIOS(resultClienteCaja.clienteID, resultClienteCaja.cajaID);
                                        await _repositorio.UpdFlagsAsync(resultClienteCaja.clienteID, resultClienteCaja.cajaID, true, true);
                                    }
                                    else
                                    {
                                        //InputId1 = 1;
                                        //Istatus1 = Convert.ToBoolean((*pszMsg)& 0x01);
                                        _logLTLI.LogWarning("Preparando envio de Panico");
                                        isPanic = true;
                                        //report.CmdKey = 0x11;
                                    }
                                }

                                if (statusAIO2 != statusIO2) // si hubo cambio
                                {
                                    InputId2 = 2;
                                    if (resultClienteCaja.clienteID == 198) // Cambiar a ClienteID 198 para conapesca
                                    {
                                        byte[] dataIO = null;
                                        string cmds = "";

                                        if (statusIO2 == "0")
                                        {
                                            //Istatus2 = Convert.ToBoolean((ucIOState)& 0x02);
                                            Istatus2 = true;
                                            //cmds = "SIO,6,1"; //Comentar en caso de no usar
                                            //dataIO = new UTF8Encoding(true).GetBytes(cmds); //Comentar en caso de no usar
                                            //SendData(clienteID,cajaID,dataIO); //Comentar en caso de no usar

                                        }
                                        else
                                        {
                                            Istatus2 = false;
                                            //cmds = "SIO,6,0"; //Comentar en caso de no usar
                                            //dataIO = new UTF8Encoding(true).GetBytes(cmds); //Comentar en caso de no usar
                                            //SendData(clienteID,cajaID,dataIO); //Comentar en caso de no usar
                                        }
                                       await _repositorio.UpdFlagsAsync(resultClienteCaja.clienteID, resultClienteCaja.cajaID, true, true);
                                    }
                                    else
                                    {

                                        Istatus2 = Convert.ToBoolean((ucIOState) & 0x02);
                                    }
                                }
                                if (statusAIO3 != statusIO3) // si hubo cambio
                                {
                                    InputId3 = 3;
                                    Istatus3 = Convert.ToBoolean((ucIOState) & 0x04);
                                }
                                if (statusAIO4 != statusIO4) // si hubo cambio
                                {
                                    InputId4 = 4;
                                    Istatus4 = Convert.ToBoolean((ucIOState) & 0x08);
                                }

                                if (statusAIO5 != statusIO5) // si hubo cambio
                                {
                                    InputId5 = 5;
                                    Istatus5 = Convert.ToBoolean((ucIOState) & 0x010);
                                }
                                if (statusAIO6 != statusIO6) // si hubo cambio
                                {
                                    InputId6 = 6;
                                    Istatus6 = Convert.ToBoolean((ucIOState) & 0x020);
                                }
                                if (statusAIO7 != statusIO7) // si hubo cambio
                                {
                                    InputId7 = 7;
                                    Istatus7 = Convert.ToBoolean((ucIOState) & 0x040);
                                }
                                if (statusAIO8 != statusIO8) // si hubo cambio
                                {
                                    InputId8 = 8;
                                    Istatus8 = Convert.ToBoolean((ucIOState) & 0x080);
                                }
                                _logLTLI.LogWarning($"Entrada1 Status Anterior: {statusAIO1}");
                                _logLTLI.LogWarning($"Entrada2 Status Anterior: {statusAIO2}");
                                _logLTLI.LogWarning($"Entrada3 Status Anterior: {statusAIO3}");
                                _logLTLI.LogWarning($"Entrada4 Status Anterior: {statusAIO4}");
                                _logLTLI.LogWarning($"Entrada5 Status Anterior: {statusAIO5}");
                                _logLTLI.LogWarning($"Entrada6 Status Anterior: {statusAIO6}");
                                _logLTLI.LogWarning($"Entrada7 Status Anterior: {statusAIO7}");
                                _logLTLI.LogWarning($"Entrada8 Status Anterior: {statusAIO8}");

                                _logLTLI.LogWarning($"Entrada1 Status Actual: {statusIO1}");
                                _logLTLI.LogWarning($"Entrada2 Status Actual: {statusIO2}");
                                _logLTLI.LogWarning($"Entrada3 Status Actual: {statusIO3}");
                                _logLTLI.LogWarning($"Entrada4 Status Actual: {statusIO4}");
                                _logLTLI.LogWarning($"Entrada5 Status Actual: {statusIO5}");
                                _logLTLI.LogWarning($"Entrada6 Status Actual: {statusIO6}");
                                _logLTLI.LogWarning($"Entrada7 Status Actual: {statusIO7}");
                                _logLTLI.LogWarning($"Entrada8 Status Actual: {statusIO8}");
                                #endregion

                                InputBits[0] = statusIO1 == "1" ? true : false;
                                InputBits[1] = statusIO2 == "1" ? true : false;
                                InputBits[2] = statusIO3 == "1" ? true : false;
                                InputBits[3] = statusIO4 == "1" ? true : false;
                                InputBits[4] = statusIO5 == "1" ? true : false;
                                InputBits[5] = statusIO6 == "1" ? true : false;
                                InputBits[6] = statusIO7 == "1" ? true : false;
                                InputBits[7] = statusIO8 == "1" ? true : false;

                                OutputBits[0] = statusIO1 == "1" ? true : false;
                                OutputBits[1] = statusIO2 == "1" ? true : false;
                                OutputBits[2] = statusIO3 == "1" ? true : false;
                                OutputBits[3] = statusIO4 == "1" ? true : false;
                                OutputBits[4] = statusIO5 == "1" ? true : false;
                                OutputBits[5] = statusIO6 == "1" ? true : false;
                                OutputBits[6] = statusIO7 == "1" ? true : false;
                                OutputBits[7] = statusIO8 == "1" ? true : false;
                            }
                        }
                        if (Convert.ToBoolean(ucFieldFlags & 0x02))
                        {
                            if (!withoutAltitude)
                            {
                                //altitude
                                //usAlt = *((ushort*)pszMsg); ANTERIORMENTE USADO
                                usAlt = BitConverter.ToUInt16(bufpszMsg, 0);
                                //pszMsg += 2; USADO ANTERIORMENTE
                                pszMsg = pszMsg.Slice(2);
                            }
                            //speed (recorded in 0.1kmh increments)
                            //fSpeed = *((ushort*)pszMsg); USADO ANTERIORMENTE
                            fSpeed = BitConverter.ToUInt16(bufpszMsg, 0);
                            fSpeed /= 10;
                            //pszMsg += 2; USADO ANTERIORMENTE
                            pszMsg.Slice(2);
                            //course
                            //fCourse = *((ushort*)pszMsg); USADO ANTERIORMENTE
                            fCourse = BitConverter.ToUInt16(bufpszMsg, 0);
                            fCourse /= 100;
                            //pszMsg += 2; USADO ANTERIORMENTE
                            pszMsg.Slice(2);
                        }
                        #region Date validations...
                        //check if seconds are included
                        if (Convert.ToBoolean(ucFieldFlags & 0x01))
                        {
                            //xDT.second = *pszMsg++; USADO ANTERIORMENTE
                            xDT.second = pszMsg.Span[0];
                            pszMsg = pszMsg.Slice(1);
                            if (xDT.second > 59)
                            {
                                xDT.second = 0;
                            }
                        }
                        string dia = "";
                        string mes = "";
                        string year = "";
                        string hh = "";
                        string mm = "";
                        string ss = "";
                        if (xDT.second > 0)
                        {
                            dia = xDT.day < 10 ? "0" + xDT.day.ToString() : xDT.day.ToString();
                            mes = xDT.month < 10 ? "0" + xDT.month.ToString() : xDT.month.ToString();
                            year = Convert.ToString(xDT.year - 2000);
                            hh = xDT.hour < 10 ? "0" + xDT.hour.ToString() : xDT.hour.ToString();
                            mm = xDT.minute < 10 ? "0" + xDT.minute.ToString() : xDT.minute.ToString();
                            ss = xDT.second < 10 ? "0" + xDT.second.ToString() : xDT.second.ToString();
                            sFecha = dia + mes + year + hh + mm + ss;
                        }
                        else
                        {
                            dia = xDT.day < 10 ? "0" + xDT.day.ToString() : xDT.day.ToString();
                            mes = xDT.month < 10 ? "0" + xDT.month.ToString() : xDT.month.ToString();
                            year = Convert.ToString(xDT.year - 2000);
                            hh = xDT.hour < 10 ? "0" + xDT.hour.ToString() : xDT.hour.ToString();
                            mm = xDT.minute < 10 ? "0" + xDT.minute.ToString() : xDT.minute.ToString();
                            sFecha = dia + mes + year + hh + mm + "00";
                        }
                        #endregion

                        _logLTLI.LogWarning("Latitud: " + fLat.ToString("#0.####") + "  Longitud: " + fLong.ToString("#0.####") + " Vel: " + (fSpeed) + " km/h    Heading: " + (fCourse) + "  Altitud: " + usAlt);

                        if (await _repositorio.EsClienteAereoAsync(resultClienteCaja.clienteID))
                        {
                            FlightState = await _repositorio.ProcessFlightValidationsAsync(resultClienteCaja.clienteID, resultClienteCaja.cajaID, Convert.ToDouble(fLat),
                                Convert.ToDouble(fLong), Convert.ToDouble(fSpeed), Convert.ToDouble(usAlt));
                        }
                        await _repositorio.UpdGPSDataAsync(resultClienteCaja.clienteID, resultClienteCaja.cajaID, Convert.ToDouble(fSpeed),
                            Convert.ToDouble(fCourse), Convert.ToDouble(usAlt));

                        //Report report = new Report();
                        _report.ClienteId = resultClienteCaja.clienteID;
                        _report.CajaId = resultClienteCaja.cajaID;
                        _report.MarcaGsmId = Convert.ToInt16(MarcaGsmId);
                        _report.ModeloGsmId = Convert.ToInt16(ModeloGsmID);

                        _report.Cmdkey = !isPanic ? (byte)0x43 : (byte)0x11;
                        _report.Latitud = Convert.ToDouble(fLat.ToString("#0.####"));
                        _report.Longitud = Convert.ToDouble(fLong.ToString("#0.####"));
                        _report.Velocidad = Convert.ToDouble(fSpeed.ToString("#0.##"));
                        _report.Heading = Convert.ToDouble(fCourse.ToString("#0.##"));
                        _report.Altitud = usAlt;
                        _report.Fix = (byte)0x1;
                        _report.bckvolt = BckVolt;

                        if (InputId2 == 0 && InputId3 == 0 && InputId4 == 0 && InputId5 == 0 && InputId6 == 0 && InputId7 == 0)
                        {
                            if (!isPanic)
                            {
                                _report.Cmdkey = 0x43;
                                if (await _repositorio.EsClienteAereoAsync(resultClienteCaja.clienteID) && FlightState > 0)
                                    GetFlightEventReport(FlightState, _report);
                            }
                            else
                            {
                                _report.Cmdkey = 0x11;
                                MessageType = 32;
                            }
                        }
                        else
                        {
                            if (InputId2 > 0)
                            {
                                _report.ioindex = (byte)InputId2;
                                _report.Cmdkey = Istatus2 ? (byte)0x26 : (byte)0x27;
                            }
                            else if (InputId3 > 0)
                            {
                                _report.ioindex = (byte)InputId3;
                                _report.Cmdkey = Istatus3 ? (byte)0x26 : (byte)0x27;
                            }
                            else if (InputId4 > 0)
                            {
                                _report.ioindex = (byte)InputId4;
                                _report.Cmdkey = Istatus4 ? (byte)0x26 : (byte)0x27;
                            }
                            else if (InputId5 > 0)
                            {
                                _report.ioindex = (byte)InputId5;
                                _report.Cmdkey = Istatus5 ? (byte)0x26 : (byte)0x27;
                            }
                            else if (InputId6 > 0)
                            {
                                _report.ioindex = (byte)InputId6;
                                _report.Cmdkey = Istatus6 ? (byte)0x26 : (byte)0x27;
                            }
                            else
                            {
                                _report.ioindex = (byte)InputId7;
                                _report.Cmdkey = Istatus7 ? (byte)0x26 : (byte)0x27;
                            }

                            if (Convert.ToInt16(MarcaGsmId) == 2)
                            {
                                //PRINTING TO SCREEN
                                if (Convert.ToBoolean(ucFieldFlags & 0x01))
                                {
                                    //print date and time with seconds
                                    Fecha = new DateTime(xDT.year,
                                        (int)xDT.month,
                                        (int)xDT.day,
                                        (int)xDT.hour,
                                        (int)xDT.minute,
                                        (int)xDT.second);
                                    _logLTLI.LogWarning("Fecha: " + Fecha.ToString());
                                }
                                else
                                {
                                    //print date and time
                                    Fecha = new DateTime(xDT.year,
                                        (int)xDT.month,
                                        (int)xDT.day,
                                        (int)xDT.hour,
                                        (int)xDT.minute, 0);
                                    _logLTLI.LogWarning($"Fecha: {Fecha.ToString()}");
                                }
                                //Report = AddDate(sFecha,Report);
                                _report.Gps.fechautc = Fecha;
                            }
                            else
                            {
                                _report.Gps.fechautc = DateTime.UtcNow;
                            }

                            try
                            {
                                //processPacket(IMEI,Report);
                                //receiveMessageUniversal(report); PENDIENTE DE VALIDAR FUNCIONAMIENTO
                                //isPanic=false;
                            }
                            catch (Exception x)
                            {
                                Trace.WriteLine(x);
                            }

                            if (await _repositorio.EsClienteAereoAsync(resultClienteCaja.clienteID) && resultClienteCaja.clienteID == 227)// Es Semar
                            {
                                byte[] sbuffer = GenerateSemarPacket(IMEI, resultClienteCaja.clienteID, resultClienteCaja.cajaID, Convert.ToDouble(fLat),
                                    Convert.ToDouble(fLong), Convert.ToDouble(fSpeed),
                                    Convert.ToDouble(fCourse), Convert.ToDouble(usAlt), MessageType, _report.Gps.fechautc);
                                SendToSemar(sbuffer, IMEI);
                            }
                            Thread.Sleep(2000);
                            Istatus1 = false;
                            InputId2 = 0;
                            InputId3 = 0;
                            InputId4 = 0;
                            InputId5 = 0;
                            InputId6 = 0;
                            InputId7 = 0;
                            InputId8 = 0;
                        }
                        SendInformationToRabbitMQ(_report, InputBits, OutputBits);
                        if (!isNewversion)
                        {
                            #region Send Inputs...
                            if (InputId2 > 0)
                            {
                                dia2 = DateTime.UtcNow.Day < 10 ? "0" + DateTime.UtcNow.Day.ToString() : DateTime.UtcNow.Day.ToString();
                                mes2 = DateTime.UtcNow.Month < 10 ? "0" + DateTime.UtcNow.Month.ToString() : DateTime.UtcNow.Month.ToString();
                                year2 = Convert.ToString(DateTime.UtcNow.Year - 2000);
                                hh2 = DateTime.UtcNow.Hour < 10 ? "0" + DateTime.UtcNow.Hour.ToString() : DateTime.UtcNow.Hour.ToString();
                                mm2 = DateTime.UtcNow.Minute < 10 ? "0" + DateTime.UtcNow.Minute.ToString() : DateTime.UtcNow.Minute.ToString();
                                ss2 = DateTime.UtcNow.Second < 10 ? "0" + DateTime.UtcNow.Second.ToString() : DateTime.UtcNow.Second.ToString();
                                sFecha = dia2 + mes2 + year2 + hh2 + mm2 + ss2;

                                sizeH   = Marshal.SizeOf<HEADER>();
                                sizeRGR = Marshal.SizeOf<RE_GPS_REPORT>();
                                //byte[] IOReport = new byte[sizeof(HEADER) + sizeof(RE_GPS_REPORT) + 5]; ANTERIORMENTE USADO
                                byte[] IOReport = new byte[sizeH + sizeRGR + 5];
                                IOReport[0]  = 0x0;
                                IOReport[1]  = 0xD;
                                IOReport[2]  = 0x0;
                                IOReport[3]  = 0x43;
                                IOReport[7]  = 0x0;
                                IOReport[6]  = 0x0;
                                IOReport[5]  = 0x0;
                                IOReport[4]  = 0x0;
                                IOReport[11] = 0x0;
                                IOReport[10] = 0x0;
                                IOReport[9]  = 0x0;
                                IOReport[8]  = 0x0;
                                IOReport[12] = 0x0;

                                if (Istatus2)
                                {
                                    IOReport[13] = 0x26;
                                    IOReport[14] = Convert.ToByte(InputId2);
                                }
                                else
                                {
                                    IOReport[13] = 0x27;
                                    IOReport[14] = Convert.ToByte(InputId2);
                                }
                                if (Convert.ToInt16(MarcaGsmId) == 2)
                                {
                                    IOReport = AddDate(sFecha, IOReport);
                                }
                                string bytes = "";
                                foreach (byte b in IOReport)
                                {
                                    bytes += " 0x" + b.ToString("X");
                                }
                                _logLTLI.LogWarning(bytes.Trim());
                                processPacket(IMEI, IOReport);
                                Thread.Sleep(2000);
                            }

                            if (InputId3 > 0)
                            {
                                dia2 = DateTime.UtcNow.Day < 10 ? "0" + DateTime.UtcNow.Day.ToString() : DateTime.UtcNow.Day.ToString();
                                mes2 = DateTime.UtcNow.Month < 10 ? "0" + DateTime.UtcNow.Month.ToString() : DateTime.UtcNow.Month.ToString();
                                year2 = Convert.ToString(DateTime.UtcNow.Year - 2000);
                                hh2 = DateTime.UtcNow.Hour < 10 ? "0" + DateTime.UtcNow.Hour.ToString() : DateTime.UtcNow.Hour.ToString();
                                mm2 = DateTime.UtcNow.Minute < 10 ? "0" + DateTime.UtcNow.Minute.ToString() : DateTime.UtcNow.Minute.ToString();
                                ss2 = DateTime.UtcNow.Second < 10 ? "0" + DateTime.UtcNow.Second.ToString() : DateTime.UtcNow.Second.ToString();
                                sFecha = dia2 + mes2 + year2 + hh2 + mm2 + ss2;

                                sizeH   = Marshal.SizeOf<HEADER>();
                                sizeRGR = Marshal.SizeOf<RE_GPS_REPORT>();
                                //byte[] IOReport = new byte[sizeof(HEADER) + sizeof(RE_GPS_REPORT) + 5]; USADO ANTERIORMENTE
                                byte[] IOReport = new byte[sizeH + sizeRGR + 5];
                                IOReport[0]  = 0x0;
                                IOReport[1]  = 0xD;
                                IOReport[2]  = 0x0;
                                IOReport[3]  = 0x43;
                                IOReport[7]  = 0x0;
                                IOReport[6]  = 0x0;
                                IOReport[5]  = 0x0;
                                IOReport[4]  = 0x0;
                                IOReport[11] = 0x0;
                                IOReport[10] = 0x0;
                                IOReport[9]  = 0x0;
                                IOReport[8]  = 0x0;
                                IOReport[12] = 0x0;

                                if (Istatus3)
                                {
                                    IOReport[13] = 0x26;
                                    IOReport[14] = Convert.ToByte(InputId3);
                                }
                                else
                                {
                                    IOReport[13] = 0x27;
                                    IOReport[14] = Convert.ToByte(InputId3);
                                }


                                if (Convert.ToInt16(MarcaGsmId) == 2)
                                {
                                    IOReport = AddDate(sFecha, IOReport);
                                }

                                string bytes = "";
                                foreach (byte b in IOReport)
                                {
                                    bytes += " 0x" + b.ToString("X");
                                }
                                _logLTLI.LogWarning(bytes.Trim());
                                processPacket(IMEI, IOReport);
                                Thread.Sleep(2000);
                            }

                            if (InputId4 > 0)
                            {
                                dia2 = DateTime.UtcNow.Day < 10 ? "0" + DateTime.UtcNow.Day.ToString() : DateTime.UtcNow.Day.ToString();
                                mes2 = DateTime.UtcNow.Month < 10 ? "0" + DateTime.UtcNow.Month.ToString() : DateTime.UtcNow.Month.ToString();
                                year2 = Convert.ToString(DateTime.UtcNow.Year - 2000);
                                hh2 = DateTime.UtcNow.Hour < 10 ? "0" + DateTime.UtcNow.Hour.ToString() : DateTime.UtcNow.Hour.ToString();
                                mm2 = DateTime.UtcNow.Minute < 10 ? "0" + DateTime.UtcNow.Minute.ToString() : DateTime.UtcNow.Minute.ToString();
                                ss2 = DateTime.UtcNow.Second < 10 ? "0" + DateTime.UtcNow.Second.ToString() : DateTime.UtcNow.Second.ToString();
                                sFecha = dia2 + mes2 + year2 + hh2 + mm2 + ss2;

                                sizeH   = Marshal.SizeOf<HEADER>();
                                sizeRGR = Marshal.SizeOf<RE_GPS_REPORT>();
                                //byte[] IOReport = new byte[sizeof(HEADER) + sizeof(RE_GPS_REPORT) + 5]; USADO ANTERIORMENTE
                                byte[] IOReport = new byte[sizeH + sizeRGR + 5];
                                IOReport[0] = 0x0;
                                IOReport[1] = 0xD;
                                IOReport[2] = 0x0;
                                IOReport[3] = 0x43;
                                IOReport[7] = 0x0;
                                IOReport[6] = 0x0;
                                IOReport[5] = 0x0;
                                IOReport[4] = 0x0;
                                IOReport[11] = 0x0;
                                IOReport[10] = 0x0;
                                IOReport[9] = 0x0;
                                IOReport[8] = 0x0;
                                IOReport[12] = 0x0;

                                if (Istatus4)
                                {
                                    IOReport[13] = 0x26;
                                    IOReport[14] = Convert.ToByte(InputId4);
                                }
                                else
                                {
                                    IOReport[13] = 0x27;
                                    IOReport[14] = Convert.ToByte(InputId4);
                                }
                                if (Convert.ToInt16(MarcaGsmId) == 2)
                                {
                                    IOReport = AddDate(sFecha, IOReport);
                                }
                                string bytes = "";
                                foreach (byte b in IOReport)
                                {
                                    bytes += " 0x" + b.ToString("X");
                                }
                                _logLTLI.LogWarning(bytes.Trim());
                                processPacket(IMEI, IOReport);
                                Thread.Sleep(2000);
                            }

                            if (InputId5 > 0)
                            {
                                dia2 = DateTime.UtcNow.Day < 10 ? "0" + DateTime.UtcNow.Day.ToString() : DateTime.UtcNow.Day.ToString();
                                mes2 = DateTime.UtcNow.Month < 10 ? "0" + DateTime.UtcNow.Month.ToString() : DateTime.UtcNow.Month.ToString();
                                year2 = Convert.ToString(DateTime.UtcNow.Year - 2000);
                                hh2 = DateTime.UtcNow.Hour < 10 ? "0" + DateTime.UtcNow.Hour.ToString() : DateTime.UtcNow.Hour.ToString();
                                mm2 = DateTime.UtcNow.Minute < 10 ? "0" + DateTime.UtcNow.Minute.ToString() : DateTime.UtcNow.Minute.ToString();
                                ss2 = DateTime.UtcNow.Second < 10 ? "0" + DateTime.UtcNow.Second.ToString() : DateTime.UtcNow.Second.ToString();
                                sFecha = dia2 + mes2 + year2 + hh2 + mm2 + ss2;

                                sizeH = Marshal.SizeOf<HEADER>();
                                sizeRGR = Marshal.SizeOf<RE_GPS_REPORT>();
                                //byte[] IOReport = new byte[sizeof(HEADER) + sizeof(RE_GPS_REPORT) + 5]; USADO ANTERIORMENTE
                                byte[] IOReport = new byte[sizeH + sizeRGR + 5];
                                IOReport[0] = 0x0;
                                IOReport[1] = 0xD;
                                IOReport[2] = 0x0;
                                IOReport[3] = 0x43;
                                IOReport[7] = 0x0;
                                IOReport[6] = 0x0;
                                IOReport[5] = 0x0;
                                IOReport[4] = 0x0;
                                IOReport[11] = 0x0;
                                IOReport[10] = 0x0;
                                IOReport[9] = 0x0;
                                IOReport[8] = 0x0;
                                IOReport[12] = 0x0;

                                if (Istatus5)
                                {
                                    IOReport[13] = 0x26;
                                    IOReport[14] = Convert.ToByte(InputId5);
                                }
                                else
                                {
                                    IOReport[13] = 0x27;
                                    IOReport[14] = Convert.ToByte(InputId5);
                                }

                                if (Convert.ToInt16(MarcaGsmId) == 2)
                                {
                                    IOReport = AddDate(sFecha, IOReport);
                                }

                                string bytes = "";
                                foreach (byte b in IOReport)
                                {
                                    bytes += " 0x" + b.ToString("X");
                                }
                                _logLTLI.LogWarning(bytes.Trim());
                                processPacket(IMEI, IOReport);
                                Thread.Sleep(2000);
                            }
                            if (InputId6 > 0)
                            {
                                dia2 = DateTime.UtcNow.Day < 10 ? "0" + DateTime.UtcNow.Day.ToString() : DateTime.UtcNow.Day.ToString();
                                mes2 = DateTime.UtcNow.Month < 10 ? "0" + DateTime.UtcNow.Month.ToString() : DateTime.UtcNow.Month.ToString();
                                year2 = Convert.ToString(DateTime.UtcNow.Year - 2000);
                                hh2 = DateTime.UtcNow.Hour < 10 ? "0" + DateTime.UtcNow.Hour.ToString() : DateTime.UtcNow.Hour.ToString();
                                mm2 = DateTime.UtcNow.Minute < 10 ? "0" + DateTime.UtcNow.Minute.ToString() : DateTime.UtcNow.Minute.ToString();
                                ss2 = DateTime.UtcNow.Second < 10 ? "0" + DateTime.UtcNow.Second.ToString() : DateTime.UtcNow.Second.ToString();
                                sFecha = dia2 + mes2 + year2 + hh2 + mm2 + ss2;

                                sizeH   = Marshal.SizeOf<HEADER>();
                                sizeRGR = Marshal.SizeOf<RE_GPS_REPORT>();
                                //byte[] IOReport = new byte[sizeof(HEADER) + sizeof(RE_GPS_REPORT) + 5]; USADO ANTERIORMENTE
                                byte[] IOReport = new byte[sizeH + sizeRGR + 5];
                                IOReport[0] = 0x0;
                                IOReport[1] = 0xD;
                                IOReport[2] = 0x0;
                                IOReport[3] = 0x43;
                                IOReport[7] = 0x0;
                                IOReport[6] = 0x0;
                                IOReport[5] = 0x0;
                                IOReport[4] = 0x0;
                                IOReport[11] = 0x0;
                                IOReport[10] = 0x0;
                                IOReport[9] = 0x0;
                                IOReport[8] = 0x0;
                                IOReport[12] = 0x0;

                                if (Istatus6)
                                {
                                    IOReport[13] = 0x26;
                                    IOReport[14] = Convert.ToByte(InputId6);
                                }
                                else
                                {
                                    IOReport[13] = 0x27;
                                    IOReport[14] = Convert.ToByte(InputId6);
                                }

                                if (Convert.ToInt16(MarcaGsmId) == 2)
                                {
                                    IOReport = AddDate(sFecha, IOReport);
                                }
                                string bytes = "";
                                foreach (byte b in IOReport)
                                {
                                    bytes += " 0x" + b.ToString("X");
                                }
                                _logLTLI.LogWarning(bytes.Trim());
                                processPacket(IMEI, IOReport);
                                Thread.Sleep(2000);
                            }

                            if (InputId7 > 0)
                            {
                                dia2 = DateTime.UtcNow.Day < 10 ? "0" + DateTime.UtcNow.Day.ToString() : DateTime.UtcNow.Day.ToString();
                                mes2 = DateTime.UtcNow.Month < 10 ? "0" + DateTime.UtcNow.Month.ToString() : DateTime.UtcNow.Month.ToString();
                                year2 = Convert.ToString(DateTime.UtcNow.Year - 2000);
                                hh2 = DateTime.UtcNow.Hour < 10 ? "0" + DateTime.UtcNow.Hour.ToString() : DateTime.UtcNow.Hour.ToString();
                                mm2 = DateTime.UtcNow.Minute < 10 ? "0" + DateTime.UtcNow.Minute.ToString() : DateTime.UtcNow.Minute.ToString();
                                ss2 = DateTime.UtcNow.Second < 10 ? "0" + DateTime.UtcNow.Second.ToString() : DateTime.UtcNow.Second.ToString();
                                sFecha = dia2 + mes2 + year2 + hh2 + mm2 + ss2;

                                sizeH   = Marshal.SizeOf<HEADER>();
                                sizeRGR = Marshal.SizeOf<RE_GPS_REPORT>();
                                //byte[] IOReport = new byte[sizeof(HEADER) + sizeof(RE_GPS_REPORT) + 5]; ANTERIORMENTE USADO
                                byte[] IOReport = new byte[sizeH + sizeRGR + 5];
                                IOReport[0] = 0x0;
                                IOReport[1] = 0xD;
                                IOReport[2] = 0x0;
                                IOReport[3] = 0x43;
                                IOReport[7] = 0x0;
                                IOReport[6] = 0x0;
                                IOReport[5] = 0x0;
                                IOReport[4] = 0x0;
                                IOReport[11] = 0x0;
                                IOReport[10] = 0x0;
                                IOReport[9] = 0x0;
                                IOReport[8] = 0x0;
                                IOReport[12] = 0x0;

                                if (Istatus7)
                                {
                                    IOReport[13] = 0x26;
                                    IOReport[14] = Convert.ToByte(InputId7);
                                }
                                else
                                {
                                    IOReport[13] = 0x27;
                                    IOReport[14] = Convert.ToByte(InputId7);
                                }


                                if (Convert.ToInt16(MarcaGsmId) == 2)
                                {
                                    IOReport = AddDate(sFecha, IOReport);
                                }

                                string bytes = "";
                                foreach (byte b in IOReport)
                                {
                                    bytes += " 0x" + b.ToString("X");
                                }
                                _logLTLI.LogWarning(bytes.Trim());
                                processPacket(IMEI, IOReport);
                                Thread.Sleep(2000);
                            }

                            if (InputId8 > 0)
                            {
                                dia2 = DateTime.UtcNow.Day < 10 ? "0" + DateTime.UtcNow.Day.ToString() : DateTime.UtcNow.Day.ToString();
                                mes2 = DateTime.UtcNow.Month < 10 ? "0" + DateTime.UtcNow.Month.ToString() : DateTime.UtcNow.Month.ToString();
                                year2 = Convert.ToString(DateTime.UtcNow.Year - 2000);
                                hh2 = DateTime.UtcNow.Hour < 10 ? "0" + DateTime.UtcNow.Hour.ToString() : DateTime.UtcNow.Hour.ToString();
                                mm2 = DateTime.UtcNow.Minute < 10 ? "0" + DateTime.UtcNow.Minute.ToString() : DateTime.UtcNow.Minute.ToString();
                                ss2 = DateTime.UtcNow.Second < 10 ? "0" + DateTime.UtcNow.Second.ToString() : DateTime.UtcNow.Second.ToString();
                                sFecha = dia2 + mes2 + year2 + hh2 + mm2 + ss2;

                                sizeH   = Marshal.SizeOf<HEADER>();
                                sizeRGR = Marshal.SizeOf<RE_GPS_REPORT>();
                                byte[] IOReport = new byte[sizeH + sizeRGR + 5];
                                //byte[] IOReport = new byte[sizeof(HEADER) + sizeof(RE_GPS_REPORT) + 5]; USADO ANTERIORMENTE
                                IOReport[0] = 0x0;
                                IOReport[1] = 0xD;
                                IOReport[2] = 0x0;
                                IOReport[3] = 0x43;
                                IOReport[7] = 0x0;
                                IOReport[6] = 0x0;
                                IOReport[5] = 0x0;
                                IOReport[4] = 0x0;
                                IOReport[11] = 0x0;
                                IOReport[10] = 0x0;
                                IOReport[9] = 0x0;
                                IOReport[8] = 0x0;
                                IOReport[12] = 0x0;

                                if (Istatus8)
                                {
                                    IOReport[13] = 0x26;
                                    IOReport[14] = Convert.ToByte(InputId8);
                                }
                                else
                                {
                                    IOReport[13] = 0x27;
                                    IOReport[14] = Convert.ToByte(InputId8);
                                }
                                if (Convert.ToInt16(MarcaGsmId) == 2)
                                {
                                    IOReport = AddDate(sFecha, IOReport);
                                }
                                string bytes = "";
                                foreach (byte b in IOReport)
                                {
                                    bytes += " 0x" + b.ToString("X");
                                }
                                _logLTLI.LogWarning(bytes.Trim());
                                processPacket(IMEI, IOReport);
                                Thread.Sleep(2000);
                            }
                            #endregion
                        }
                    }
                }
            }
        }
        public unsafe void preProcessPacketIridium(byte[] buffer, int lenght, byte* data, string IMEI)
        {
            byte[] szMsg = buffer;
            double BckVolt = 0;
            var resultClienteCaja = _repositorioVoyager.GetClienteCajaFromIMEI(IMEI);
            MarcaGsmId = _repositorioVoyager.GetMarcaGsmId(resultClienteCaja.clienteID, resultClienteCaja.cajaID);
            ModeloGsmID = _repositorioVoyager.GetModeloGsmId(resultClienteCaja.clienteID, resultClienteCaja.cajaID);

            readsize = lenght;
            if (readsize > 340)
            {
                _logLTLI.LogWarning("Packet lenght - SBD messages are limited to 340 bytes\\n");
            }
            else if (readsize > 0)
            {

                byte ucPackedSize = 0;
                byte ucFieldFlags = 0;

                bool bError = false;

                switch (szMsg[0] & 0x07)
                {
                    case 0x01:
                        ucFieldFlags = 0x06;
                        ucPackedSize = 5;
                        isNewversion = true;
                        withoutAltitude = true;
                        break;
                    case 0x00:
                        //Tipo paquete de informacion minima (timestamp + coordinates)
                        ucFieldFlags = 0x4; //IO
                        ucPackedSize = 1;//12bytes esperados
                        break;
                    case 0x02:
                        //Informacion con precision de Segundos. Set flag.
                        ucFieldFlags = 0x01;
                        ucPackedSize = 1;
                        break;
                    case 0x04:
                        //Informacion con velocidad y altitud. Set flag.
                        ucFieldFlags = 0x02;
                        ucPackedSize = 6;
                        break;
                    case 0x06:
                        //Informacion con Velociodad, Altitud, Heading, precision de Segundos. Set flag
                        ucFieldFlags = 0x03;
                        ucPackedSize = 7; //7;
                                          //withoutAltitude=true;
                        if (((lenght - 1) % 16) == 0)//Quito esto para forzar la lectura a 16 bytes el GPS sin Altitud y Segundos.
                        {
                            withoutAltitude = true;
                            ucPackedSize = 5;
                        }
                        if (szMsg[0] == 0x26)
                        {
                            withoutAltitude = true;
                            ucPackedSize = 5;
                        }
                        break;
                    case 0x07:
                        //min data plus speed,alt,COG,seconds AND IO data!
                        ucFieldFlags = 0x07;
                        ucPackedSize = 8;
                        isNewversion = true;
                        break;
                    default:
                        //Tipo no soportado.
                        bError = true;
                        _logLTLI.LogWarning("Unsupported message type: " + (szMsg[0] & 0x07));
                        break;
                }
                if (!bError)
                {
                    float fSpeed = 0.0F, fCourse = 0.0F;
                    ushort usAlt = 0;
                    byte ucNumItems;
                    float fLong, fLat;
                    tDateTime xDT;
                    byte* pszMsg = data + 1;
                    DateTime Fecha;

                    byte ucDataItemFlags = Convert.ToByte(szMsg[0] & ~0x07);
                    readsize--;

                    //Cheko que informacion precede en el main message.
                    if (Convert.ToBoolean(ucDataItemFlags & 0x80) && (readsize >= 1))
                    {

                        //Informacion de la Bateria.
                        //float fVoltage = ((float)(*((byte*)pszMsg))*14592)/255000;
                        float fVoltage = ((float)(*((byte*)pszMsg)) * (float)0.05) + (float)4.5;
                        //Obtengo el  voltaje
                        _logLTLI.LogWarning("Terminal Voltage: " + fVoltage.ToString("#0.##"));
                        BckVolt = fVoltage;
                        //_repositorioVoyager.UpdVoltages(resultClienteCaja.clienteID, resultClienteCaja.cajaID, 0, fVoltage);
                        pszMsg++;
                        readsize--;
                    }

                    //check if log is included
                    if (Convert.ToBoolean(ucDataItemFlags & 0x40) && (readsize >= *((byte*)pszMsg)))
                    {
                        //extract the log file
                        //TODO
                        readsize -= *((byte*)pszMsg);
                        pszMsg += *((byte*)pszMsg);
                    }

                    #region  Protocolo IO anterior
                    //Check for the IO state bit
                    if (Convert.ToBoolean(ucDataItemFlags & 0x20) && (readsize >= 1))
                    {
                        resGIBS = _repositorioVoyager.GetInputBackStates(resultClienteCaja.clienteID, resultClienteCaja.cajaID); //Para traerme el status anterior de las entradas.
                        byte IOS = (byte)(*pszMsg);
                        string sIOS = "0x" + IOS.ToString("X");
                        _logLTLI.LogWarning("Guardo nuevo Status: " + sIOS);
                        //_repositorioVoyager.SaveInputStates(resultClienteCaja.clienteID, resultClienteCaja.cajaID, IOS); DESCOMENTAR YA CUANDO SE PONGA EN PRODUCCION.

                        #region validacion Inputs...
                        //Check IO state anterior bit 0 Entrada 1
                         statusAIO1 = Convert.ToBoolean((IOStates) & 0x01) ? "1" : "0";
                        //Check IO state anterior bit 1 Entrada 2
                         statusAIO2 = Convert.ToBoolean((IOStates) & 0x02) ? "1" : "0";
                        //Check IO state anterior bit 2 Entrada 3
                         statusAIO3 = Convert.ToBoolean((IOStates) & 0x04) ? "1" : "0";
                        //Check IO state anterior bit 3 Entrada 4
                         statusAIO4 = Convert.ToBoolean((IOStates) & 0x08) ? "1" : "0";
                        //Check IO state anterior bit 4 Entrada 5
                         statusAIO5 = Convert.ToBoolean((IOStates) & 0x010) ? "1" : "0";
                        //Check IO state anterior bit 5 Entrada 6
                         statusAIO6 = Convert.ToBoolean((IOStates) & 0x020) ? "1" : "0";
                        //Check IO state anterior bit 6 Entrada 7
                         statusAIO7 = Convert.ToBoolean((IOStates) & 0x040) ? "1" : "0";
                        //Check IO state anterior bit 7 Entrada 8
                         statusAIO8 = Convert.ToBoolean((IOStates) & 0x080) ? "1" : "0";

                        //Check IO state bit 0 Entrada 1
                         statusIO1 = Convert.ToBoolean((*pszMsg) & 0x01) ? "1" : "0";
                        //Check IO state bit 1 Entrada 2
                         statusIO2 = Convert.ToBoolean((*pszMsg) & 0x02) ? "1" : "0";
                        //Check IO state bit 2 Entrada 3
                         statusIO3 = Convert.ToBoolean((*pszMsg) & 0x04) ? "1" : "0";
                        //Check IO state bit 3 Entrada 4
                         statusIO4 = Convert.ToBoolean((*pszMsg) & 0x08) ? "1" : "0";
                        //Check IO state bit 4 Entrada 5
                         statusIO5 = Convert.ToBoolean((*pszMsg) & 0x010) ? "1" : "0";
                        //Check IO state bit 5 Entrada 6
                         statusIO6 = Convert.ToBoolean((*pszMsg) & 0x020) ? "1" : "0";
                        //Check IO state bit 6 Entrada 7
                         statusIO7 = Convert.ToBoolean((*pszMsg) & 0x040) ? "1" : "0";
                        //Check IO state bit 7 Entrada 8
                         statusIO8 = Convert.ToBoolean((*pszMsg) & 0x080) ? "1" : "0";

                        if (statusAIO1 != statusIO1) // si hubo cambio
                        {
                            if (resultClienteCaja.clienteID == 198)//Cambiar a Cliente 198 para prueba conapesca
                            {
                                //InputId1 = 1;
                                //Istatus1 = Convert.ToBoolean((*pszMsg)& 0x01);
                                _logLTLI.LogWarning("Preparando envio de Panico");
                                isPanic = true;

                                //SendPanicIOS(resultClienteCaja.clienteID, resultClienteCaja.cajaID); DESCOMENTAR YA CUANDO SE PONGA EN PRODUCCION.
                                //_repositorioVoyager.UpdFlags(resultClienteCaja.clienteID, resultClienteCaja.cajaID, true, true); DESCOMENTAR YA CUANDO SE PONGA EN PRODUCCION
                            }
                            else
                            {
                                //InputId1 = 1;
                                //Istatus1 = Convert.ToBoolean((*pszMsg)& 0x01);
                                _logLTLI.LogWarning("Preparando envio de panico");
                                isPanic = true;
                            }
                        }
                        if (statusAIO2 != statusIO2) // si hubo cambio input 2 protocolo viejo
                        {
                            InputId2 = 2;
                            if (resultClienteCaja.clienteID == 198) //Cambiar a ClienteID 198 para Conapesca
                            {
                                byte[] dataIO = null;
                                string cmds = "";

                                if (statusIO2 == "0")
                                {
                                    Istatus2 = true;
                                }
                                else
                                {
                                    Istatus2 = false;
                                }

                                //_repositorioVoyager.UpdFlags(resultClienteCaja.clienteID, resultClienteCaja.cajaID, true, true); DESCOMENTAR YA CUANDO SE PONGA EN PRODUCCION.
                            }
                            else
                            {
                                Istatus2 = Convert.ToBoolean((*pszMsg) & 0x02);
                            }
                        }
                        if (statusAIO3 != statusIO3) // si hubo cambio
                        {
                            InputId3 = 3;
                            Istatus3 = Convert.ToBoolean((*pszMsg) & 0x04);
                        }
                        if (statusAIO4 != statusIO4) // si hubo cambio
                        {
                            InputId4 = 4;
                            Istatus4 = Convert.ToBoolean((*pszMsg) & 0x08);
                        }
                        if (statusAIO5 != statusIO5) // si hubo cambio
                        {
                            InputId5 = 5;
                            Istatus5 = Convert.ToBoolean((*pszMsg) & 0x010);
                        }
                        if (statusAIO6 != statusIO6) // si hubo cambio
                        {
                            InputId6 = 6;
                            Istatus6 = Convert.ToBoolean((*pszMsg) & 0x020);
                        }
                        if (statusAIO7 != statusIO7) // si hubo cambio
                        {
                            InputId7 = 7;
                            Istatus7 = Convert.ToBoolean((*pszMsg) & 0x040);
                        }
                        if (statusAIO8 != statusIO8) // si hubo cambio
                        {
                            InputId8 = 8;
                            Istatus8 = Convert.ToBoolean((*pszMsg) & 0x080);
                        }
                        
                        _logLTLI.LogWarning($"Entrada1 status anterior: {statusAIO1}");
                        _logLTLI.LogWarning($"Entrada2 status anterior: {statusAIO2}");
                        _logLTLI.LogWarning($"Entrada3 status anterior: {statusAIO3}");
                        _logLTLI.LogWarning($"Entrada4 status anterior: {statusAIO4}");
                        _logLTLI.LogWarning($"Entrada5 status anterior: {statusAIO5}");
                        _logLTLI.LogWarning($"Entrada6 status anterior: {statusAIO6}");
                        _logLTLI.LogWarning($"Entrada7 status anterior: {statusAIO7}");
                        _logLTLI.LogWarning($"Entrada8 status anterior: {statusAIO8}");

                        _logLTLI.LogWarning($"Entrada1 Status Actual: {statusIO1}");
                        _logLTLI.LogWarning($"Entrada2 Status Actual: {statusIO2}");                        
                        _logLTLI.LogWarning($"Entrada3 Status Actual: {statusIO3}");
                        _logLTLI.LogWarning($"Entrada4 Status Actual: {statusIO4}");
                        _logLTLI.LogWarning($"Entrada5 Status Actual: {statusIO5}");
                        _logLTLI.LogWarning($"Entrada6 Status Actual: {statusIO6}");
                        _logLTLI.LogWarning($"Entrada7 Status Actual: {statusIO7}");
                        _logLTLI.LogWarning($"Entrada8 Status Actual: {statusIO8}");
                        #endregion

                        pszMsg++;
                        readsize--;

                        #endregion //Codigo comentado para quitar protocolo de IOS viejo
                    }
                    //Reviso si hay algun mensaje de texto.
                    if (Convert.ToBoolean(ucDataItemFlags & 0x10) && (readsize >= 1))
                    {
                        //El primer byte contiene el tamaño del mensaje. Nota el mensaje debe ser <= 160 caracteres.
                        byte ucTextMsgSize = *((byte*)pszMsg);
                        pszMsg++;
                        readsize--;

                        //Check the size of the received message is still ok
                        if (readsize >= ucTextMsgSize)
                        {
                            bool bNoAlphaNum = false;

                            //Display the message on the screen;
                            //Trace.WriteLine("Message Received: " + ucTextMsgSize);
                            _logLTLI.LogWarning($"Message Received: {ucTextMsgSize}");

                            //check if it is a message containing human-readable characters only

                            byte[] bmsg = new byte[ucTextMsgSize];

                            for (int i = 0; i < ucTextMsgSize; i++)
                            {
                                byte Data = (byte)(*(pszMsg + i));
                                //printf("%0.2X ",(Data&0xFF));
                                //if(Data >= 'a') && Data <= 'z'
                                bmsg[i] = Data;
                                if ((Data < 0) && (Char.IsLetter(Convert.ToChar(Data)) || Char.IsDigit(Convert.ToChar(Data))))
                                {
                                    bNoAlphaNum = true;
                                }
                            }

                            //display alphanumberic characters if they are in the message
                            if (!bNoAlphaNum)
                            {
                                foreach (byte b in bmsg)
                                {
                                    msg += Convert.ToChar(b);
                                }
                                _logLTLI.LogWarning($"Message: {msg}");
                            }

                            //Move the pointer past the text message
                            pszMsg += ucTextMsgSize;
                            readsize -= ucTextMsgSize;

                            IOStates = _repositorioVoyager.GetInputBackStates(resultClienteCaja.clienteID, resultClienteCaja.cajaID); //Para traerme el status anterior de las entradas.

                            //Obtengo los datos de la Fecha del Mensaje
                            pszMsg = vExtractTimeData(pszMsg, &xDT);
                            readsize -= 4;
                            //GPS en  dd.ddddddd format.
                            fLat = *((float*)pszMsg); //Latitud
                            pszMsg += 4;
                            fLong = *((float*)pszMsg); //Longitud
                            pszMsg += 4;
                            readsize -= 8;

                            //IO Data
                            byte ucIOState;

                            if (Convert.ToBoolean(ucFieldFlags & 0x04))
                            {
                                //record the IO state - displayed later.
                                ucIOState = *pszMsg++;
                                string sIOS = "0x" + ucIOState.ToString("X");
                                //Trace.WriteLine("Guardo nuevo Status: " + sIOS);
                                _logLTLI.LogWarning($"Guardo nuevo Status: {sIOS}");

                                //this.SaveInputStates(clienteID, cajaID, ucIOState);

                                #region validacion Inputs...
                                //Check IO state anterior bit 0 Entrada 1
                                 statusAIO1 = Convert.ToBoolean((IOStates) & 0x01) ? "1" : "0";
                                //Check IO state anterior bit 1 Entrada 2
                                 statusAIO2 = Convert.ToBoolean((IOStates) & 0x02) ? "1" : "0";
                                //Check IO state anterior bit 2 Entrada 3
                                 statusAIO3 = Convert.ToBoolean((IOStates) & 0x04) ? "1" : "0";
                                //Check IO state anterior bit 3 Entrada 4
                                 statusAIO4 = Convert.ToBoolean((IOStates) & 0x08) ? "1" : "0";
                                //Check IO state anterior bit 4 Entrada 5
                                 statusAIO5 = Convert.ToBoolean((IOStates) & 0x010) ? "1" : "0";
                                //Check IO state anterior bit 5 Entrada 6
                                 statusAIO6 = Convert.ToBoolean((IOStates) & 0x020) ? "1" : "0";
                                //Check IO state anterior bit 6 Entrada 7
                                 statusAIO7 = Convert.ToBoolean((IOStates) & 0x040) ? "1" : "0";
                                //Check IO state anterior bit 7 Entrada 8
                                 statusAIO8 = Convert.ToBoolean((IOStates) & 0x080) ? "1" : "0";

                                //Check IO state bit 0 Entrada 1
                                 statusIO1 = Convert.ToBoolean((ucIOState) & 0x01) ? "1" : "0";
                                //Check IO state bit 1 Entrada 2
                                 statusIO2 = Convert.ToBoolean((ucIOState) & 0x02) ? "1" : "0";
                                //Check IO state bit 2 Entrada 3
                                 statusIO3 = Convert.ToBoolean((ucIOState) & 0x04) ? "1" : "0";
                                //Check IO state bit 3 Entrada 4
                                 statusIO4 = Convert.ToBoolean((ucIOState) & 0x08) ? "1" : "0";
                                //Check IO state bit 4 Entrada 5
                                 statusIO5 = Convert.ToBoolean((ucIOState) & 0x010) ? "1" : "0";
                                //Check IO state bit 5 Entrada 6
                                 statusIO6 = Convert.ToBoolean((ucIOState) & 0x020) ? "1" : "0";
                                //Check IO state bit 6 Entrada 7
                                 statusIO7 = Convert.ToBoolean((ucIOState) & 0x040) ? "1" : "0";
                                //Check IO state bit 7 Entrada 8
                                 statusIO8 = Convert.ToBoolean((ucIOState) & 0x080) ? "1" : "0";

                                if (statusAIO1 != statusIO1) // si hubo cambio
                                {
                                    if (resultClienteCaja.clienteID == 198)// Cambiar a ClienteID 198 para conapesca
                                    {
                                        _logLTLI.LogWarning("Preparando envio de Panico");
                                        isPanic = true;
                                        //SendPanicIOS(resultClienteCaja.clienteID, resultClienteCaja.cajaID); DESCOMENTAR CUANDO SE VAYA IMPLEMENTAR EN PRODUCCION.
                                        //_repositorio.UpdFlags(resultClienteCaja.clienteID, resultClienteCaja.cajaID, true, true); DESCOMENTAR CUANDO SE VAYA IMPLEMENTAR EN PRODUCCION
                                    }
                                    else
                                    {
                                        _logLTLI.LogWarning("Preparando envio de Panico");
                                        isPanic = true;
                                        MessageType = 32;
                                    }
                                }

                                if (statusAIO2 != statusIO2) // si hubo cambio
                                {
                                    InputId2 = 2;
                                    if (resultClienteCaja.clienteID == 198) // Cambiar a ClienteID 198 para conapesca
                                    {
                                        byte[] dataIO = null;
                                        string cmds = "";

                                        if (statusIO2 == "0")
                                        {
                                            Istatus2 = true;
                                        }
                                        else
                                        {
                                            Istatus2 = false;
                                        }
                                       // _repositorio.UpdFlags(resultClienteCaja.clienteID, resultClienteCaja.cajaID, true, true); DESCOMENTAR YA CUANDO SE VAYA IMPLEMENTAR EN PRODUCCION
                                    }
                                    else
                                    {
                                        Istatus2 = Convert.ToBoolean((ucIOState) & 0x02);
                                    }
                                }
                                if (statusAIO3 != statusIO3) // si hubo cambio
                                {
                                    InputId3 = 3;
                                    Istatus3 = Convert.ToBoolean((ucIOState) & 0x04);
                                }
                                if (statusAIO4 != statusIO4) // si hubo cambio
                                {
                                    InputId4 = 4;
                                    Istatus4 = Convert.ToBoolean((ucIOState) & 0x08);
                                }
                                if (statusAIO5 != statusIO5) // si hubo cambio
                                {
                                    InputId5 = 5;
                                    Istatus5 = Convert.ToBoolean((ucIOState) & 0x010);
                                }
                                if (statusAIO6 != statusIO6) // si hubo cambio
                                {
                                    InputId6 = 6;
                                    Istatus6 = Convert.ToBoolean((ucIOState) & 0x020);
                                }
                                if (statusAIO7 != statusIO7) // si hubo cambio
                                {
                                    InputId7 = 7;
                                    Istatus7 = Convert.ToBoolean((ucIOState) & 0x040);
                                }
                                if (statusAIO8 != statusIO8) // si hubo cambio
                                {
                                    InputId8 = 8;
                                    Istatus8 = Convert.ToBoolean((ucIOState) & 0x080);
                                }
                                
                                _logLTLI.LogWarning($"Entrada1 Status Anterior: {statusAIO1}");
                                _logLTLI.LogWarning($"Entrada2 Status Anterior: {statusAIO2}");
                                _logLTLI.LogWarning($"Entrada3 Status Anterior: {statusAIO3}");
                                _logLTLI.LogWarning($"Entrada4 Status Anterior: {statusAIO4}");
                                _logLTLI.LogWarning($"Entrada5 Status Anterior: {statusAIO5}");
                                _logLTLI.LogWarning($"Entrada6 Status Anterior: {statusAIO6}");
                                _logLTLI.LogWarning($"Entrada7 Status Anterior: {statusAIO7}");
                                _logLTLI.LogWarning($"Entrada8 Status Anterior: {statusAIO8}");

                                _logLTLI.LogWarning($"Entrada1 Status Actual: {statusIO1}");
                                _logLTLI.LogWarning($"Entrada2 Status Actual: {statusIO2}");
                                _logLTLI.LogWarning($"Entrada3 Status Actual: {statusIO3}");
                                _logLTLI.LogWarning($"Entrada4 Status Actual: {statusIO4}");
                                _logLTLI.LogWarning($"Entrada5 Status Actual: {statusIO5}");
                                _logLTLI.LogWarning($"Entrada6 Status Actual: {statusIO6}");
                                _logLTLI.LogWarning($"Entrada7 Status Actual: {statusIO7}");
                                _logLTLI.LogWarning($"Entrada8 Status Actual: {statusIO8}");
                                #endregion
                            }

                            //altitude and speed
                            if (Convert.ToBoolean(ucFieldFlags & 0x02))
                            {
                                if (!withoutAltitude)
                                {
                                    //altitude
                                    usAlt = *((ushort*)pszMsg);
                                    pszMsg += 2;
                                }
                                //speed (recorded in 0.1kmh increments)
                                fSpeed = *((ushort*)pszMsg);
                                fSpeed /= 10;
                                pszMsg += 2;
                                //course
                                fCourse = *((ushort*)pszMsg);
                                fCourse /= 100;
                                pszMsg += 2;
                                readsize -= 4;
                            }

                            #region Date Validations ...
                            //check if seconds are included
                            if (Convert.ToBoolean(ucFieldFlags & 0x01))
                            {
                                xDT.second = *pszMsg++;
                            }

                            string dia = "";
                            string mes = "";
                            string year = "";
                            string hh = "";
                            string mm = "";
                            string ss = "";

                            if (xDT.second > 0)
                            {
                                dia = xDT.day < 10 ? "0" + xDT.day.ToString() : xDT.day.ToString();
                                mes = xDT.month < 10 ? "0" + xDT.month.ToString() : xDT.month.ToString();
                                year = Convert.ToString(xDT.year - 2000);
                                hh = xDT.hour < 10 ? "0" + xDT.hour.ToString() : xDT.hour.ToString();
                                mm = xDT.minute < 10 ? "0" + xDT.minute.ToString() : xDT.minute.ToString();
                                ss = xDT.second < 10 ? "0" + xDT.second.ToString() : xDT.second.ToString();

                                sFecha = dia + mes + year + hh + mm + ss;

                            }
                            else
                            {
                                dia = xDT.day < 10 ? "0" + xDT.day.ToString() : xDT.day.ToString();
                                mes = xDT.month < 10 ? "0" + xDT.month.ToString() : xDT.month.ToString();
                                year = Convert.ToString(xDT.year - 2000);
                                hh = xDT.hour < 10 ? "0" + xDT.hour.ToString() : xDT.hour.ToString();
                                mm = xDT.minute < 10 ? "0" + xDT.minute.ToString() : xDT.minute.ToString();

                                sFecha = dia + mes + year + hh + mm + "00";
                            }

                            #endregion

                            _logLTLI.LogWarning($"Latitud: {fLat.ToString("#0.####")}, Longitud: {fLong.ToString("#0.####")}, Vel: {fSpeed} km/h, Heading: {fCourse}, Altitud: {usAlt} ");
                            if (_repositorioVoyager.EsClienteAereo(resultClienteCaja.clienteID))
                            {
                                FlightState = _repositorioVoyager.ProcessFlightValidations(resultClienteCaja.clienteID, resultClienteCaja.cajaID, Convert.ToDouble(fLat),
                                    Convert.ToDouble(fLong), Convert.ToDouble(fSpeed), Convert.ToDouble(usAlt));
                            }

                            //_repositorio.UpdGPSData(resultClienteCaja.clienteID, resultClienteCaja.cajaID, Convert.ToDouble(fSpeed),
                              //  Convert.ToDouble(fCourse), Convert.ToDouble(usAlt)); DESCOMENTAR CUANDO SE VAYA IMPLEMENTAR EN PRODUCCION

                            //Report report = new Report();
                            _report.ClienteId = resultClienteCaja.clienteID;
                            _report.CajaId = resultClienteCaja.cajaID;
                            _report.MarcaGsmId = Convert.ToInt16(MarcaGsmId);
                            _report.ModeloGsmId = Convert.ToInt16(ModeloGsmID);

                            _report.Cmdkey = !isPanic ? (byte)0x43 : (byte)0x11;
                            _report.Gps.latitud = Convert.ToDouble(fLat.ToString("#0.####"));
                            _report.Gps.longitud = Convert.ToDouble(fLong.ToString("#0.####"));
                            _report.Gps.velocidad = Convert.ToDouble(fSpeed.ToString("#0.##"));
                            _report.Gps.heading = Convert.ToDouble(fCourse.ToString("#0.##"));
                            _report.Gps.altitud = usAlt;
                            _report.Gps.fix = (byte)0x1;
                            _report.bckvolt = BckVolt;

                            if (_repositorioVoyager.EsClienteAereo(resultClienteCaja.clienteID) && FlightState > 0)//if(clienteID==2 && FlightState>0)
                            {
                                GetFlightEventReport(FlightState, _report);
                            }

                            if (Convert.ToInt16(MarcaGsmId) == 2)
                            {
                                //PRINTING TO SCREEN
                                if (Convert.ToBoolean(ucFieldFlags & 0x01))
                                {
                                    //print date and time with seconds
                                    Fecha = new DateTime(xDT.year,
                                        (int)xDT.month,
                                        (int)xDT.day,
                                        (int)xDT.hour,
                                        (int)xDT.minute,
                                        (int)xDT.second);
                                    _logLTLI.LogError($"Fecha: {Fecha.ToString()}");
                                }
                                else
                                {
                                    //print date and time
                                    Fecha = new DateTime(xDT.year,
                                        (int)xDT.month,
                                        (int)xDT.day,
                                        (int)xDT.hour,
                                        (int)xDT.minute, 0);
                                    _logLTLI.LogError($"Fecha: {Fecha.ToString()}");
                                }
                                //GPSReport = AddDate(sFecha,GPSReport);
                                _report.Gps.fechautc = Fecha; //Fecha equipo
                            }
                            else
                            {
                                _report.Gps.fechautc = DateTime.UtcNow;
                            }
                            isNewversion = true;
                            //receiveMessageUniversal(report); VALIDAR POSTERIORMENTE ACOPLACION.

                            if (_repositorioVoyager.EsClienteAereo(resultClienteCaja.clienteID) && resultClienteCaja.clienteID == 227)// Es Semar
                            {
                                byte[] sbuffer = GenerateSemarPacket(IMEI, resultClienteCaja.clienteID, resultClienteCaja.cajaID, Convert.ToDouble(fLat),
                                    Convert.ToDouble(fLong), Convert.ToDouble(fSpeed),
                                    Convert.ToDouble(fCourse), Convert.ToDouble(usAlt), MessageType, _report.Gps.fechautc);
                                SendToSemar(buffer, IMEI);
                            }
                            Thread.Sleep(2000);
                            Istatus1 = false;
                            InputId2 = 0;
                            InputId3 = 0;
                            InputId4 = 0;
                            InputId5 = 0;
                            InputId6 = 0;
                            InputId7 = 0;
                            InputId8 = 0;
                        }//FIN readsize >= ucTextMsgSize
                        else
                        {

                        }
                    }

                    if (Convert.ToBoolean(ucDataItemFlags & 0x08) && (readsize >= 3))
                    {
                        uint uiADCVal = (byte)*pszMsg++;
                        uiADCVal += (((uint)(*pszMsg) & 0x0F) << 8);
                        //ADC data included
                        _logLTLI.LogWarning($"ADC 1: {uiADCVal}");
                        //Get ADC2 value
                        uiADCVal = (((uint)(*pszMsg++) >> 4) & 0x0F);
                        uiADCVal += ((uint)(*pszMsg++) << 4);
                        _logLTLI.LogWarning($"ADC 1: {uiADCVal}");
                        readsize -= 3;
                    }
                    ucNumItems = 0; //Contador.
                    ucPackedSize += 11; // para determinar el tamaño de los paquetes.
                    for (; readsize >= ucPackedSize; readsize -= ucPackedSize)
                    {
                        //isPanic= false;
                        IOStates = _repositorioVoyager.GetInputBackStates(resultClienteCaja.clienteID, resultClienteCaja.cajaID); //Para traerme el status anterior de las entradas.
                        _logLTLI.LogWarning($"GPS Fix: {++ucNumItems}");
                        pszMsg = vExtractTimeData(pszMsg, &xDT);

                        //GPS en  dd.ddddddd format.
                        fLat = *((float*)pszMsg); //Latitud
                        pszMsg += 4;
                        fLong = *((float*)pszMsg); //Longitud
                        pszMsg += 4;

                        //IO data
                        byte ucIOState;
                        if (Convert.ToBoolean(ucFieldFlags & 0x04))
                        {
                            //record the IO state - displayed later.
                            ucIOState = *pszMsg++;
                            string sIOS = "0x" + ucIOState.ToString("X");
                            _logLTLI.LogWarning($"Guardo nuevo Status {sIOS}");
                            if (resultClienteCaja.clienteID == 224) // || clienteID == 2)
                            {
                                _logLTLI.LogWarning($"Validacion Emsat IOState {ucIOState}");
                                if (ucIOState > 0)
                                {
                                    //_repositorioVoyager.SaveInputStates(resultClienteCaja.clienteID, resultClienteCaja.cajaID, ucIOState); DESCOMENTAR AL IMPLEMENTARLO EN PRODUCCION

                                    #region validacion Inputs...
                                    //Check IO state anterior bit 0 Entrada 1
                                     statusAIO1 = Convert.ToBoolean((IOStates) & 0x01) ? "1" : "0";
                                    //Check IO state anterior bit 1 Entrada 2
                                     statusAIO2 = Convert.ToBoolean((IOStates) & 0x02) ? "1" : "0";
                                    //Check IO state anterior bit 2 Entrada 3
                                     statusAIO3 = Convert.ToBoolean((IOStates) & 0x04) ? "1" : "0";
                                    //Check IO state anterior bit 3 Entrada 4
                                     statusAIO4 = Convert.ToBoolean((IOStates) & 0x08) ? "1" : "0";
                                    //Check IO state anterior bit 4 Entrada 5
                                     statusAIO5 = Convert.ToBoolean((IOStates) & 0x010) ? "1" : "0";
                                    //Check IO state anterior bit 5 Entrada 6
                                     statusAIO6 = Convert.ToBoolean((IOStates) & 0x020) ? "1" : "0";
                                    //Check IO state anterior bit 6 Entrada 7
                                     statusAIO7 = Convert.ToBoolean((IOStates) & 0x040) ? "1" : "0";
                                    //Check IO state anterior bit 7 Entrada 8
                                     statusAIO8 = Convert.ToBoolean((IOStates) & 0x080) ? "1" : "0";

                                    //Check IO state bit 0 Entrada 1
                                     statusIO1 = Convert.ToBoolean((ucIOState) & 0x01) ? "1" : "0";
                                    //Check IO state bit 1 Entrada 2
                                     statusIO2 = Convert.ToBoolean((ucIOState) & 0x02) ? "1" : "0";
                                    //Check IO state bit 2 Entrada 3
                                     statusIO3 = Convert.ToBoolean((ucIOState) & 0x04) ? "1" : "0";
                                    //Check IO state bit 3 Entrada 4
                                     statusIO4 = Convert.ToBoolean((ucIOState) & 0x08) ? "1" : "0";
                                    //Check IO state bit 4 Entrada 5
                                     statusIO5 = Convert.ToBoolean((ucIOState) & 0x010) ? "1" : "0";
                                    //Check IO state bit 5 Entrada 6
                                     statusIO6 = Convert.ToBoolean((ucIOState) & 0x020) ? "1" : "0";
                                    //Check IO state bit 6 Entrada 7
                                     statusIO7 = Convert.ToBoolean((ucIOState) & 0x040) ? "1" : "0";
                                    //Check IO state bit 7 Entrada 8
                                     statusIO8 = Convert.ToBoolean((ucIOState) & 0x080) ? "1" : "0";

                                    if (statusAIO1 != statusIO1) // si hubo cambio
                                    {
                                        if (resultClienteCaja.clienteID == 198)// Cambiar a ClienteID 198 para conapesca
                                        {
                                            //InputId1 = 1;
                                            //Istatus1 = Convert.ToBoolean((*pszMsg)& 0x01);
                                            _logLTLI.LogWarning("Preparando envio de Panico");
                                            isPanic = true;
                                            //report.CmdKey = 0x11;
                                            //SendPanicIOS(resultClienteCaja.clienteID, resultClienteCaja.cajaID);
                                            //_repositorioVoyager.UpdFlags(resultClienteCaja.clienteID, resultClienteCaja.cajaID, true, true); DESCOMENTAR AL IMPLEMENTAR EN PRODUCCION
                                        }
                                        else
                                        {
                                            //InputId1 = 1;
                                            //Istatus1 = Convert.ToBoolean((*pszMsg)& 0x01);
                                            _logLTLI.LogWarning("Preparando envio de Panico");
                                            isPanic = true;
                                            //report.CmdKey = 0x11;
                                        }
                                    }

                                    if (statusAIO2 != statusIO2) // si hubo cambio
                                    {
                                        InputId2 = 2;
                                        if (resultClienteCaja.clienteID == 198) // Cambiar a ClienteID 198 para conapesca
                                        {
                                            byte[] dataIO = null;
                                            string cmds = "";
                                            if (statusIO2 == "0")
                                            {
                                                //Istatus2 = Convert.ToBoolean((ucIOState)& 0x02);
                                                Istatus2 = true;
                                                //cmds = "SIO,6,1"; //Comentar en caso de no usar
                                                //dataIO = new UTF8Encoding(true).GetBytes(cmds); //Comentar en caso de no usar
                                                //SendData(clienteID,cajaID,dataIO); //Comentar en caso de no usar

                                            }
                                            else
                                            {
                                                Istatus2 = false;
                                                //cmds = "SIO,6,0"; //Comentar en caso de no usar
                                                //dataIO = new UTF8Encoding(true).GetBytes(cmds); //Comentar en caso de no usar
                                                //SendData(clienteID,cajaID,dataIO); //Comentar en caso de no usar
                                            }
                                            //_repositorioVoyager.UpdFlags(resultClienteCaja.clienteID, resultClienteCaja.cajaID, true, true);DESCOMENTAR AL IMPLEMENTAR EN PRODUCCION
                                        }
                                        else
                                        {
                                            Istatus2 = Convert.ToBoolean((ucIOState) & 0x02);
                                        }
                                    }

                                    if (statusAIO3 != statusIO3) // si hubo cambio
                                    {
                                        InputId3 = 3;
                                        Istatus3 = Convert.ToBoolean((ucIOState) & 0x04);
                                    }
                                    if (statusAIO4 != statusIO4) // si hubo cambio
                                    {
                                        InputId4 = 4;
                                        Istatus4 = Convert.ToBoolean((ucIOState) & 0x08);
                                    }
                                    if (statusAIO5 != statusIO5) // si hubo cambio
                                    {
                                        InputId5 = 5;
                                        Istatus5 = Convert.ToBoolean((ucIOState) & 0x010);
                                    }
                                    if (statusAIO6 != statusIO6) // si hubo cambio
                                    {
                                        InputId6 = 6;
                                        Istatus6 = Convert.ToBoolean((ucIOState) & 0x020);
                                    }
                                    if (statusAIO7 != statusIO7) // si hubo cambio
                                    {
                                        InputId7 = 7;
                                        Istatus7 = Convert.ToBoolean((ucIOState) & 0x040);
                                    }
                                    if (statusAIO8 != statusIO8) // si hubo cambio
                                    {
                                        InputId8 = 8;
                                        Istatus8 = Convert.ToBoolean((ucIOState) & 0x080);
                                    }

                                    _logLTLI.LogWarning($"Entrada1 Status Anterior: {statusAIO1}");
                                    _logLTLI.LogWarning($"Entrada2 Status Anterior: {statusAIO2}");
                                    _logLTLI.LogWarning($"Entrada3 Status Anterior: {statusAIO3}");
                                    _logLTLI.LogWarning($"Entrada4 Status Anterior: {statusAIO4}");
                                    _logLTLI.LogWarning($"Entrada5 Status Anterior: {statusAIO5}");
                                    _logLTLI.LogWarning($"Entrada6 Status Anterior: {statusAIO6}");
                                    _logLTLI.LogWarning($"Entrada7 Status Anterior: {statusAIO7}");
                                    _logLTLI.LogWarning($"Entrada8 Status Anterior: {statusAIO8}");

                                    _logLTLI.LogWarning($"Entrada1 Status Actual: {statusIO1}");
                                    _logLTLI.LogWarning($"Entrada2 Status Actual: {statusIO2}");
                                    _logLTLI.LogWarning($"Entrada3 Status Actual: {statusIO3}");
                                    _logLTLI.LogWarning($"Entrada4 Status Actual: {statusIO4}");
                                    _logLTLI.LogWarning($"Entrada5 Status Actual: {statusIO5}");
                                    _logLTLI.LogWarning($"Entrada6 Status Actual: {statusIO6}");
                                    _logLTLI.LogWarning($"Entrada7 Status Actual: {statusIO7}");
                                    _logLTLI.LogWarning($"Entrada8 Status Actual: {statusIO8}");
                                    #endregion
                                }
                            }
                            else
                            {
                                //_repositorioVoyager.SaveInputStates(resultClienteCaja.clienteID, resultClienteCaja.cajaID, ucIOState);
                                #region validacion Inputs...
                                //Check IO state anterior bit 0 Entrada 1
                                 statusAIO1 = Convert.ToBoolean((IOStates) & 0x01) ? "1" : "0";
                                //Check IO state anterior bit 1 Entrada 2
                                 statusAIO2 = Convert.ToBoolean((IOStates) & 0x02) ? "1" : "0";
                                //Check IO state anterior bit 2 Entrada 3
                                 statusAIO3 = Convert.ToBoolean((IOStates) & 0x04) ? "1" : "0";
                                //Check IO state anterior bit 3 Entrada 4
                                 statusAIO4 = Convert.ToBoolean((IOStates) & 0x08) ? "1" : "0";
                                //Check IO state anterior bit 4 Entrada 5
                                 statusAIO5 = Convert.ToBoolean((IOStates) & 0x010) ? "1" : "0";
                                //Check IO state anterior bit 5 Entrada 6
                                 statusAIO6 = Convert.ToBoolean((IOStates) & 0x020) ? "1" : "0";
                                //Check IO state anterior bit 6 Entrada 7
                                 statusAIO7 = Convert.ToBoolean((IOStates) & 0x040) ? "1" : "0";
                                //Check IO state anterior bit 7 Entrada 8
                                 statusAIO8 = Convert.ToBoolean((IOStates) & 0x080) ? "1" : "0";

                                //Check IO state bit 0 Entrada 1
                                 statusIO1 = Convert.ToBoolean((ucIOState) & 0x01) ? "1" : "0";
                                //Check IO state bit 1 Entrada 2
                                 statusIO2 = Convert.ToBoolean((ucIOState) & 0x02) ? "1" : "0";
                                //Check IO state bit 2 Entrada 3
                                 statusIO3 = Convert.ToBoolean((ucIOState) & 0x04) ? "1" : "0";
                                //Check IO state bit 3 Entrada 4
                                 statusIO4 = Convert.ToBoolean((ucIOState) & 0x08) ? "1" : "0";
                                //Check IO state bit 4 Entrada 5
                                 statusIO5 = Convert.ToBoolean((ucIOState) & 0x010) ? "1" : "0";
                                //Check IO state bit 5 Entrada 6
                                 statusIO6 = Convert.ToBoolean((ucIOState) & 0x020) ? "1" : "0";
                                //Check IO state bit 6 Entrada 7
                                 statusIO7 = Convert.ToBoolean((ucIOState) & 0x040) ? "1" : "0";
                                //Check IO state bit 7 Entrada 8
                                 statusIO8 = Convert.ToBoolean((ucIOState) & 0x080) ? "1" : "0";

                                if (statusAIO1 != statusIO1) // si hubo cambio
                                {
                                    if (resultClienteCaja.clienteID == 198)// Cambiar a ClienteID 198 para conapesca
                                    {
                                        //InputId1 = 1;
                                        //Istatus1 = Convert.ToBoolean((*pszMsg)& 0x01);
                                        _logLTLI.LogWarning("Preparando envio de Panico");
                                        isPanic = true;
                                        //report.CmdKey = 0x11;
                                       // SendPanicIOS(resultClienteCaja.clienteID, resultClienteCaja.cajaID);
                                        //_repositorioVoyager.UpdFlags(resultClienteCaja.clienteID, resultClienteCaja.cajaID, true, true); DESCOMENTAR AL IMPLEMENTAR EN PRODUCCION.
                                    }
                                    else
                                    {
                                        //InputId1 = 1;
                                        //Istatus1 = Convert.ToBoolean((*pszMsg)& 0x01);
                                        _logLTLI.LogWarning("Preparando envio de Panico");
                                        isPanic = true;
                                        //report.CmdKey = 0x11;
                                    }
                                }

                                if (statusAIO2 != statusIO2) // si hubo cambio
                                {
                                    InputId2 = 2;
                                    if (resultClienteCaja.clienteID == 198) // Cambiar a ClienteID 198 para conapesca
                                    {
                                        byte[] dataIO = null;
                                        string cmds = "";

                                        if (statusIO2 == "0")
                                        {
                                            //Istatus2 = Convert.ToBoolean((ucIOState)& 0x02);
                                            Istatus2 = true;
                                            //cmds = "SIO,6,1"; //Comentar en caso de no usar
                                            //dataIO = new UTF8Encoding(true).GetBytes(cmds); //Comentar en caso de no usar
                                            //SendData(clienteID,cajaID,dataIO); //Comentar en caso de no usar

                                        }
                                        else
                                        {
                                            Istatus2 = false;
                                            //cmds = "SIO,6,0"; //Comentar en caso de no usar
                                            //dataIO = new UTF8Encoding(true).GetBytes(cmds); //Comentar en caso de no usar
                                            //SendData(clienteID,cajaID,dataIO); //Comentar en caso de no usar
                                        }
                                        //_repositorioVoyager.UpdFlags(resultClienteCaja.clienteID, resultClienteCaja.cajaID, true, true); DESCOMENTAR AL IMPLEMENTAR EN PRODUCCION
                                    }
                                    else
                                    {

                                        Istatus2 = Convert.ToBoolean((ucIOState) & 0x02);
                                    }
                                }
                                if (statusAIO3 != statusIO3) // si hubo cambio
                                {
                                    InputId3 = 3;
                                    Istatus3 = Convert.ToBoolean((ucIOState) & 0x04);
                                }
                                if (statusAIO4 != statusIO4) // si hubo cambio
                                {
                                    InputId4 = 4;
                                    Istatus4 = Convert.ToBoolean((ucIOState) & 0x08);
                                }

                                if (statusAIO5 != statusIO5) // si hubo cambio
                                {
                                    InputId5 = 5;
                                    Istatus5 = Convert.ToBoolean((ucIOState) & 0x010);
                                }
                                if (statusAIO6 != statusIO6) // si hubo cambio
                                {
                                    InputId6 = 6;
                                    Istatus6 = Convert.ToBoolean((ucIOState) & 0x020);
                                }
                                if (statusAIO7 != statusIO7) // si hubo cambio
                                {
                                    InputId7 = 7;
                                    Istatus7 = Convert.ToBoolean((ucIOState) & 0x040);
                                }
                                if (statusAIO8 != statusIO8) // si hubo cambio
                                {
                                    InputId8 = 8;
                                    Istatus8 = Convert.ToBoolean((ucIOState) & 0x080);
                                }
                                _logLTLI.LogWarning($"Entrada1 Status Anterior: {statusAIO1}");
                                _logLTLI.LogWarning($"Entrada2 Status Anterior: {statusAIO2}");
                                _logLTLI.LogWarning($"Entrada3 Status Anterior: {statusAIO3}");
                                _logLTLI.LogWarning($"Entrada4 Status Anterior: {statusAIO4}");
                                _logLTLI.LogWarning($"Entrada5 Status Anterior: {statusAIO5}");
                                _logLTLI.LogWarning($"Entrada6 Status Anterior: {statusAIO6}");
                                _logLTLI.LogWarning($"Entrada7 Status Anterior: {statusAIO7}");
                                _logLTLI.LogWarning($"Entrada8 Status Anterior: {statusAIO8}");

                                _logLTLI.LogWarning($"Entrada1 Status Actual: {statusIO1}");
                                _logLTLI.LogWarning($"Entrada2 Status Actual: {statusIO2}");
                                _logLTLI.LogWarning($"Entrada3 Status Actual: {statusIO3}");
                                _logLTLI.LogWarning($"Entrada4 Status Actual: {statusIO4}");
                                _logLTLI.LogWarning($"Entrada5 Status Actual: {statusIO5}");
                                _logLTLI.LogWarning($"Entrada6 Status Actual: {statusIO6}");
                                _logLTLI.LogWarning($"Entrada7 Status Actual: {statusIO7}");
                                _logLTLI.LogWarning($"Entrada8 Status Actual: {statusIO8}");
                                #endregion

                                InputBits[0] = statusIO1 == "1" ? true : false;
                                InputBits[1] = statusIO2 == "1" ? true : false;
                                InputBits[2] = statusIO3 == "1" ? true : false;
                                InputBits[3] = statusIO4 == "1" ? true : false;
                                InputBits[4] = statusIO5 == "1" ? true : false;
                                InputBits[5] = statusIO6 == "1" ? true : false;
                                InputBits[6] = statusIO7 == "1" ? true : false;
                                InputBits[7] = statusIO8 == "1" ? true : false;

                                OutputBits[0] = statusIO1 == "1" ? true : false;
                                OutputBits[1] = statusIO2 == "1" ? true : false;
                                OutputBits[2] = statusIO3 == "1" ? true : false;
                                OutputBits[3] = statusIO4 == "1" ? true : false;
                                OutputBits[4] = statusIO5 == "1" ? true : false;
                                OutputBits[5] = statusIO6 == "1" ? true : false;
                                OutputBits[6] = statusIO7 == "1" ? true : false;
                                OutputBits[7] = statusIO8 == "1" ? true : false;
                            }
                        }
                        if (Convert.ToBoolean(ucFieldFlags & 0x02))
                        {
                            if (!withoutAltitude)
                            {
                                //altitude
                                usAlt = *((ushort*)pszMsg);
                                pszMsg += 2;
                            }
                            //speed (recorded in 0.1kmh increments)
                            fSpeed = *((ushort*)pszMsg);
                            fSpeed /= 10;
                            pszMsg += 2;
                            //course
                            fCourse = *((ushort*)pszMsg);
                            fCourse /= 100;
                            pszMsg += 2;
                        }
                        #region Date validations...
                        //check if seconds are included
                        if (Convert.ToBoolean(ucFieldFlags & 0x01))
                        {
                            xDT.second = *pszMsg++;
                            if (xDT.second > 59)
                            {
                                xDT.second = 0;
                            }
                        }
                        string dia = "";
                        string mes = "";
                        string year = "";
                        string hh = "";
                        string mm = "";
                        string ss = "";
                        if (xDT.second > 0)
                        {
                            dia = xDT.day < 10 ? "0" + xDT.day.ToString() : xDT.day.ToString();
                            mes = xDT.month < 10 ? "0" + xDT.month.ToString() : xDT.month.ToString();
                            year = Convert.ToString(xDT.year - 2000);
                            hh = xDT.hour < 10 ? "0" + xDT.hour.ToString() : xDT.hour.ToString();
                            mm = xDT.minute < 10 ? "0" + xDT.minute.ToString() : xDT.minute.ToString();
                            ss = xDT.second < 10 ? "0" + xDT.second.ToString() : xDT.second.ToString();
                            sFecha = dia + mes + year + hh + mm + ss;
                        }
                        else
                        {
                            dia = xDT.day < 10 ? "0" + xDT.day.ToString() : xDT.day.ToString();
                            mes = xDT.month < 10 ? "0" + xDT.month.ToString() : xDT.month.ToString();
                            year = Convert.ToString(xDT.year - 2000);
                            hh = xDT.hour < 10 ? "0" + xDT.hour.ToString() : xDT.hour.ToString();
                            mm = xDT.minute < 10 ? "0" + xDT.minute.ToString() : xDT.minute.ToString();
                            sFecha = dia + mes + year + hh + mm + "00";
                        }
                        #endregion

                        _logLTLI.LogWarning("Latitud: " + fLat.ToString("#0.####") + "  Longitud: " + fLong.ToString("#0.####") + " Vel: " + (fSpeed) + " km/h    Heading: " + (fCourse) + "  Altitud: " + usAlt);

                        if (_repositorioVoyager.EsClienteAereo(resultClienteCaja.clienteID))
                        {
                            FlightState = _repositorioVoyager.ProcessFlightValidations(resultClienteCaja.clienteID, resultClienteCaja.cajaID, Convert.ToDouble(fLat),
                                Convert.ToDouble(fLong), Convert.ToDouble(fSpeed), Convert.ToDouble(usAlt));
                        }
                       // _repositorioVoyager.UpdGPSData(resultClienteCaja.clienteID, resultClienteCaja.cajaID, Convert.ToDouble(fSpeed),
                        //    Convert.ToDouble(fCourse), Convert.ToDouble(usAlt)); DESCOMENTAR AL IMPLEMENTAR EN PRODUCCION

                        //Report report = new Report();
                        _report.ClienteId = resultClienteCaja.clienteID;
                        _report.CajaId = resultClienteCaja.cajaID;
                        _report.MarcaGsmId = Convert.ToInt16(MarcaGsmId);
                        _report.ModeloGsmId = Convert.ToInt16(ModeloGsmID);
                        _report.IMEI = IMEI;
                        //falta agregar el imei
                        _report.Cmdkey = !isPanic ? (byte)0x43 : (byte)0x11;
                        _report.Latitud = Convert.ToDouble(fLat.ToString("#0.####"));
                        _report.Longitud = Convert.ToDouble(fLong.ToString("#0.####"));
                        _report.Velocidad = Convert.ToDouble(fSpeed.ToString("#0.##"));
                        _report.Heading = Convert.ToDouble(fCourse.ToString("#0.##"));
                        _report.Altitud = usAlt;
                        _report.Fix = (byte)0x1;
                        _report.bckvolt = BckVolt;

                        if (InputId2 == 0 && InputId3 == 0 && InputId4 == 0 && InputId5 == 0 && InputId6 == 0 && InputId7 == 0)
                        {
                            if (!isPanic)
                            {
                                _report.Cmdkey = 0x43;
                                if (_repositorioVoyager.EsClienteAereo(resultClienteCaja.clienteID) && FlightState > 0)
                                    GetFlightEventReport(FlightState, _report);
                            }
                            else
                            {
                                _report.Cmdkey = 0x11;
                                MessageType = 32;
                            }
                        }
                        else
                        {
                            if (InputId2 > 0)
                            {
                                _report.ioindex = (byte)InputId2;
                                _report.Cmdkey = Istatus2 ? (byte)0x26 : (byte)0x27;
                            }
                            else if (InputId3 > 0)
                            {
                                _report.ioindex = (byte)InputId3;
                                _report.Cmdkey = Istatus3 ? (byte)0x26 : (byte)0x27;
                            }
                            else if (InputId4 > 0)
                            {
                                _report.ioindex = (byte)InputId4;
                                _report.Cmdkey = Istatus4 ? (byte)0x26 : (byte)0x27;
                            }
                            else if (InputId5 > 0)
                            {
                                _report.ioindex = (byte)InputId5;
                                _report.Cmdkey = Istatus5 ? (byte)0x26 : (byte)0x27;
                            }
                            else if (InputId6 > 0)
                            {
                                _report.ioindex = (byte)InputId6;
                                _report.Cmdkey = Istatus6 ? (byte)0x26 : (byte)0x27;
                            }
                            else
                            {
                                _report.ioindex = (byte)InputId7;
                                _report.Cmdkey = Istatus7 ? (byte)0x26 : (byte)0x27;
                            }

                            if (Convert.ToInt16(MarcaGsmId) == 2)
                            {
                                //PRINTING TO SCREEN
                                if (Convert.ToBoolean(ucFieldFlags & 0x01))
                                {
                                    //print date and time with seconds
                                    Fecha = new DateTime(xDT.year,
                                        (int)xDT.month,
                                        (int)xDT.day,
                                        (int)xDT.hour,
                                        (int)xDT.minute,
                                        (int)xDT.second);
                                    _logLTLI.LogWarning("Fecha: " + Fecha.ToString());
                                }
                                else
                                {
                                    //print date and time
                                    Fecha = new DateTime(xDT.year,
                                        (int)xDT.month,
                                        (int)xDT.day,
                                        (int)xDT.hour,
                                        (int)xDT.minute, 0);
                                    _logLTLI.LogWarning($"Fecha: {Fecha.ToString()}");
                                }
                                //Report = AddDate(sFecha,Report);
                                _report.FechaUTC = Fecha;
                            }
                            else
                            {
                                _report.FechaUTC = DateTime.UtcNow;
                            }

                            try
                            {
                                //processPacket(IMEI,Report);
                                //receiveMessageUniversal(report); PENDIENTE DE VALIDAR FUNCIONAMIENTO
                                //isPanic=false;
                            }
                            catch (Exception x)
                            {
                                _logLTLI.LogWarning(x.Message.ToString());
                            }

                            if (_repositorioVoyager.EsClienteAereo(resultClienteCaja.clienteID) && resultClienteCaja.clienteID == 227)// Es Semar
                            {
                                byte[] sbuffer = GenerateSemarPacket(IMEI, resultClienteCaja.clienteID, resultClienteCaja.cajaID, Convert.ToDouble(fLat),
                                    Convert.ToDouble(fLong), Convert.ToDouble(fSpeed),
                                    Convert.ToDouble(fCourse), Convert.ToDouble(usAlt), MessageType, _report.Gps.fechautc);
                                SendToSemar(sbuffer, IMEI);
                            }
                            Thread.Sleep(2000);
                            Istatus1 = false;
                            InputId2 = 0;
                            InputId3 = 0;
                            InputId4 = 0;
                            InputId5 = 0;
                            InputId6 = 0;
                            InputId7 = 0;
                            InputId8 = 0;
                        }
                        SendInformationToRabbitMQ(_report, InputBits, OutputBits);
                        if (!isNewversion)
                        {
                            #region Send Inputs...
                            if (InputId2 > 0)
                            {
                                dia2 = DateTime.UtcNow.Day < 10 ? "0" + DateTime.UtcNow.Day.ToString() : DateTime.UtcNow.Day.ToString();
                                mes2 = DateTime.UtcNow.Month < 10 ? "0" + DateTime.UtcNow.Month.ToString() : DateTime.UtcNow.Month.ToString();
                                year2 = Convert.ToString(DateTime.UtcNow.Year - 2000);
                                hh2 = DateTime.UtcNow.Hour < 10 ? "0" + DateTime.UtcNow.Hour.ToString() : DateTime.UtcNow.Hour.ToString();
                                mm2 = DateTime.UtcNow.Minute < 10 ? "0" + DateTime.UtcNow.Minute.ToString() : DateTime.UtcNow.Minute.ToString();
                                ss2 = DateTime.UtcNow.Second < 10 ? "0" + DateTime.UtcNow.Second.ToString() : DateTime.UtcNow.Second.ToString();
                                sFecha = dia2 + mes2 + year2 + hh2 + mm2 + ss2;

                                byte[] IOReport = new byte[sizeof(HEADER) + sizeof(RE_GPS_REPORT) + 5];
                                IOReport[0] = 0x0;
                                IOReport[1] = 0xD;
                                IOReport[2] = 0x0;
                                IOReport[3] = 0x43;
                                IOReport[7] = 0x0;
                                IOReport[6] = 0x0;
                                IOReport[5] = 0x0;
                                IOReport[4] = 0x0;
                                IOReport[11] = 0x0;
                                IOReport[10] = 0x0;
                                IOReport[9] = 0x0;
                                IOReport[8] = 0x0;
                                IOReport[12] = 0x0;

                                if (Istatus2)
                                {
                                    IOReport[13] = 0x26;
                                    IOReport[14] = Convert.ToByte(InputId2);
                                }
                                else
                                {
                                    IOReport[13] = 0x27;
                                    IOReport[14] = Convert.ToByte(InputId2);
                                }
                                if (Convert.ToInt16(MarcaGsmId) == 2)
                                {
                                    IOReport = AddDate(sFecha, IOReport);
                                }
                                string bytes = "";
                                foreach (byte b in IOReport)
                                {
                                    bytes += " 0x" + b.ToString("X");
                                }
                                _logLTLI.LogWarning(bytes.Trim());
                                //Trace.WriteLine(bytes.Trim());
                                processPacket(IMEI, IOReport);
                                Thread.Sleep(2000);
                            }

                            if (InputId3 > 0)
                            {
                                dia2 = DateTime.UtcNow.Day < 10 ? "0" + DateTime.UtcNow.Day.ToString() : DateTime.UtcNow.Day.ToString();
                                mes2 = DateTime.UtcNow.Month < 10 ? "0" + DateTime.UtcNow.Month.ToString() : DateTime.UtcNow.Month.ToString();
                                year2 = Convert.ToString(DateTime.UtcNow.Year - 2000);
                                hh2 = DateTime.UtcNow.Hour < 10 ? "0" + DateTime.UtcNow.Hour.ToString() : DateTime.UtcNow.Hour.ToString();
                                mm2 = DateTime.UtcNow.Minute < 10 ? "0" + DateTime.UtcNow.Minute.ToString() : DateTime.UtcNow.Minute.ToString();
                                ss2 = DateTime.UtcNow.Second < 10 ? "0" + DateTime.UtcNow.Second.ToString() : DateTime.UtcNow.Second.ToString();
                                sFecha = dia2 + mes2 + year2 + hh2 + mm2 + ss2;

                                byte[] IOReport = new byte[sizeof(HEADER) + sizeof(RE_GPS_REPORT) + 5];
                                IOReport[0] = 0x0;
                                IOReport[1] = 0xD;
                                IOReport[2] = 0x0;
                                IOReport[3] = 0x43;
                                IOReport[7] = 0x0;
                                IOReport[6] = 0x0;
                                IOReport[5] = 0x0;
                                IOReport[4] = 0x0;
                                IOReport[11] = 0x0;
                                IOReport[10] = 0x0;
                                IOReport[9] = 0x0;
                                IOReport[8] = 0x0;
                                IOReport[12] = 0x0;

                                if (Istatus3)
                                {
                                    IOReport[13] = 0x26;
                                    IOReport[14] = Convert.ToByte(InputId3);
                                }
                                else
                                {
                                    IOReport[13] = 0x27;
                                    IOReport[14] = Convert.ToByte(InputId3);
                                }


                                if (Convert.ToInt16(MarcaGsmId) == 2)
                                {
                                    IOReport = AddDate(sFecha, IOReport);
                                }

                                string bytes = "";
                                foreach (byte b in IOReport)
                                {
                                    bytes += " 0x" + b.ToString("X");
                                }

                                _logLTLI.LogWarning(bytes.Trim());
                                processPacket(IMEI, IOReport);
                                Thread.Sleep(2000);
                            }

                            if (InputId4 > 0)
                            {
                                dia2 = DateTime.UtcNow.Day < 10 ? "0" + DateTime.UtcNow.Day.ToString() : DateTime.UtcNow.Day.ToString();
                                mes2 = DateTime.UtcNow.Month < 10 ? "0" + DateTime.UtcNow.Month.ToString() : DateTime.UtcNow.Month.ToString();
                                year2 = Convert.ToString(DateTime.UtcNow.Year - 2000);
                                hh2 = DateTime.UtcNow.Hour < 10 ? "0" + DateTime.UtcNow.Hour.ToString() : DateTime.UtcNow.Hour.ToString();
                                mm2 = DateTime.UtcNow.Minute < 10 ? "0" + DateTime.UtcNow.Minute.ToString() : DateTime.UtcNow.Minute.ToString();
                                ss2 = DateTime.UtcNow.Second < 10 ? "0" + DateTime.UtcNow.Second.ToString() : DateTime.UtcNow.Second.ToString();
                                sFecha = dia2 + mes2 + year2 + hh2 + mm2 + ss2;

                                byte[] IOReport = new byte[sizeof(HEADER) + sizeof(RE_GPS_REPORT) + 5];
                                IOReport[0] = 0x0;
                                IOReport[1] = 0xD;
                                IOReport[2] = 0x0;
                                IOReport[3] = 0x43;
                                IOReport[7] = 0x0;
                                IOReport[6] = 0x0;
                                IOReport[5] = 0x0;
                                IOReport[4] = 0x0;
                                IOReport[11] = 0x0;
                                IOReport[10] = 0x0;
                                IOReport[9] = 0x0;
                                IOReport[8] = 0x0;
                                IOReport[12] = 0x0;

                                if (Istatus4)
                                {
                                    IOReport[13] = 0x26;
                                    IOReport[14] = Convert.ToByte(InputId4);
                                }
                                else
                                {
                                    IOReport[13] = 0x27;
                                    IOReport[14] = Convert.ToByte(InputId4);
                                }
                                if (Convert.ToInt16(MarcaGsmId) == 2)
                                {
                                    IOReport = AddDate(sFecha, IOReport);
                                }
                                string bytes = "";
                                foreach (byte b in IOReport)
                                {
                                    bytes += " 0x" + b.ToString("X");
                                }
                                _logLTLI.LogWarning(bytes.Trim());
                                processPacket(IMEI, IOReport);
                                Thread.Sleep(2000);
                            }

                            if (InputId5 > 0)
                            {
                                dia2 = DateTime.UtcNow.Day < 10 ? "0" + DateTime.UtcNow.Day.ToString() : DateTime.UtcNow.Day.ToString();
                                mes2 = DateTime.UtcNow.Month < 10 ? "0" + DateTime.UtcNow.Month.ToString() : DateTime.UtcNow.Month.ToString();
                                year2 = Convert.ToString(DateTime.UtcNow.Year - 2000);
                                hh2 = DateTime.UtcNow.Hour < 10 ? "0" + DateTime.UtcNow.Hour.ToString() : DateTime.UtcNow.Hour.ToString();
                                mm2 = DateTime.UtcNow.Minute < 10 ? "0" + DateTime.UtcNow.Minute.ToString() : DateTime.UtcNow.Minute.ToString();
                                ss2 = DateTime.UtcNow.Second < 10 ? "0" + DateTime.UtcNow.Second.ToString() : DateTime.UtcNow.Second.ToString();
                                sFecha = dia2 + mes2 + year2 + hh2 + mm2 + ss2;

                                byte[] IOReport = new byte[sizeof(HEADER) + sizeof(RE_GPS_REPORT) + 5];
                                IOReport[0] = 0x0;
                                IOReport[1] = 0xD;
                                IOReport[2] = 0x0;
                                IOReport[3] = 0x43;
                                IOReport[7] = 0x0;
                                IOReport[6] = 0x0;
                                IOReport[5] = 0x0;
                                IOReport[4] = 0x0;
                                IOReport[11] = 0x0;
                                IOReport[10] = 0x0;
                                IOReport[9] = 0x0;
                                IOReport[8] = 0x0;
                                IOReport[12] = 0x0;

                                if (Istatus5)
                                {
                                    IOReport[13] = 0x26;
                                    IOReport[14] = Convert.ToByte(InputId5);
                                }
                                else
                                {
                                    IOReport[13] = 0x27;
                                    IOReport[14] = Convert.ToByte(InputId5);
                                }

                                if (Convert.ToInt16(MarcaGsmId) == 2)
                                {
                                    IOReport = AddDate(sFecha, IOReport);
                                }

                                string bytes = "";
                                foreach (byte b in IOReport)
                                {
                                    bytes += " 0x" + b.ToString("X");
                                }
                                _logLTLI.LogWarning(bytes.Trim());
                                processPacket(IMEI, IOReport);
                                Thread.Sleep(2000);
                            }
                            if (InputId6 > 0)
                            {
                                dia2 = DateTime.UtcNow.Day < 10 ? "0" + DateTime.UtcNow.Day.ToString() : DateTime.UtcNow.Day.ToString();
                                mes2 = DateTime.UtcNow.Month < 10 ? "0" + DateTime.UtcNow.Month.ToString() : DateTime.UtcNow.Month.ToString();
                                year2 = Convert.ToString(DateTime.UtcNow.Year - 2000);
                                hh2 = DateTime.UtcNow.Hour < 10 ? "0" + DateTime.UtcNow.Hour.ToString() : DateTime.UtcNow.Hour.ToString();
                                mm2 = DateTime.UtcNow.Minute < 10 ? "0" + DateTime.UtcNow.Minute.ToString() : DateTime.UtcNow.Minute.ToString();
                                ss2 = DateTime.UtcNow.Second < 10 ? "0" + DateTime.UtcNow.Second.ToString() : DateTime.UtcNow.Second.ToString();
                                sFecha = dia2 + mes2 + year2 + hh2 + mm2 + ss2;

                                byte[] IOReport = new byte[sizeof(HEADER) + sizeof(RE_GPS_REPORT) + 5];
                                IOReport[0] = 0x0;
                                IOReport[1] = 0xD;
                                IOReport[2] = 0x0;
                                IOReport[3] = 0x43;
                                IOReport[7] = 0x0;
                                IOReport[6] = 0x0;
                                IOReport[5] = 0x0;
                                IOReport[4] = 0x0;
                                IOReport[11] = 0x0;
                                IOReport[10] = 0x0;
                                IOReport[9] = 0x0;
                                IOReport[8] = 0x0;
                                IOReport[12] = 0x0;

                                if (Istatus6)
                                {
                                    IOReport[13] = 0x26;
                                    IOReport[14] = Convert.ToByte(InputId6);
                                }
                                else
                                {
                                    IOReport[13] = 0x27;
                                    IOReport[14] = Convert.ToByte(InputId6);
                                }

                                if (Convert.ToInt16(MarcaGsmId) == 2)
                                {
                                    IOReport = AddDate(sFecha, IOReport);
                                }

                                string bytes = "";
                                foreach (byte b in IOReport)
                                {
                                    bytes += " 0x" + b.ToString("X");
                                }

                                _logLTLI.LogWarning(bytes.Trim());
                                processPacket(IMEI, IOReport);
                                Thread.Sleep(2000);
                            }

                            if (InputId7 > 0)
                            {
                                dia2 = DateTime.UtcNow.Day < 10 ? "0" + DateTime.UtcNow.Day.ToString() : DateTime.UtcNow.Day.ToString();
                                mes2 = DateTime.UtcNow.Month < 10 ? "0" + DateTime.UtcNow.Month.ToString() : DateTime.UtcNow.Month.ToString();
                                year2 = Convert.ToString(DateTime.UtcNow.Year - 2000);
                                hh2 = DateTime.UtcNow.Hour < 10 ? "0" + DateTime.UtcNow.Hour.ToString() : DateTime.UtcNow.Hour.ToString();
                                mm2 = DateTime.UtcNow.Minute < 10 ? "0" + DateTime.UtcNow.Minute.ToString() : DateTime.UtcNow.Minute.ToString();
                                ss2 = DateTime.UtcNow.Second < 10 ? "0" + DateTime.UtcNow.Second.ToString() : DateTime.UtcNow.Second.ToString();
                                sFecha = dia2 + mes2 + year2 + hh2 + mm2 + ss2;

                                byte[] IOReport = new byte[sizeof(HEADER) + sizeof(RE_GPS_REPORT) + 5];
                                IOReport[0] = 0x0;
                                IOReport[1] = 0xD;
                                IOReport[2] = 0x0;
                                IOReport[3] = 0x43;
                                IOReport[7] = 0x0;
                                IOReport[6] = 0x0;
                                IOReport[5] = 0x0;
                                IOReport[4] = 0x0;
                                IOReport[11] = 0x0;
                                IOReport[10] = 0x0;
                                IOReport[9] = 0x0;
                                IOReport[8] = 0x0;
                                IOReport[12] = 0x0;

                                if (Istatus7)
                                {
                                    IOReport[13] = 0x26;
                                    IOReport[14] = Convert.ToByte(InputId7);
                                }
                                else
                                {
                                    IOReport[13] = 0x27;
                                    IOReport[14] = Convert.ToByte(InputId7);
                                }


                                if (Convert.ToInt16(MarcaGsmId) == 2)
                                {
                                    IOReport = AddDate(sFecha, IOReport);
                                }

                                string bytes = "";
                                foreach (byte b in IOReport)
                                {
                                    bytes += " 0x" + b.ToString("X");
                                }

                                _logLTLI.LogWarning(bytes.Trim());
                                processPacket(IMEI, IOReport);
                                Thread.Sleep(2000);
                            }

                            if (InputId8 > 0)
                            {
                                dia2 = DateTime.UtcNow.Day < 10 ? "0" + DateTime.UtcNow.Day.ToString() : DateTime.UtcNow.Day.ToString();
                                mes2 = DateTime.UtcNow.Month < 10 ? "0" + DateTime.UtcNow.Month.ToString() : DateTime.UtcNow.Month.ToString();
                                year2 = Convert.ToString(DateTime.UtcNow.Year - 2000);
                                hh2 = DateTime.UtcNow.Hour < 10 ? "0" + DateTime.UtcNow.Hour.ToString() : DateTime.UtcNow.Hour.ToString();
                                mm2 = DateTime.UtcNow.Minute < 10 ? "0" + DateTime.UtcNow.Minute.ToString() : DateTime.UtcNow.Minute.ToString();
                                ss2 = DateTime.UtcNow.Second < 10 ? "0" + DateTime.UtcNow.Second.ToString() : DateTime.UtcNow.Second.ToString();
                                sFecha = dia2 + mes2 + year2 + hh2 + mm2 + ss2;

                                byte[] IOReport = new byte[sizeof(HEADER) + sizeof(RE_GPS_REPORT) + 5];
                                IOReport[0] = 0x0;
                                IOReport[1] = 0xD;
                                IOReport[2] = 0x0;
                                IOReport[3] = 0x43;
                                IOReport[7] = 0x0;
                                IOReport[6] = 0x0;
                                IOReport[5] = 0x0;
                                IOReport[4] = 0x0;
                                IOReport[11] = 0x0;
                                IOReport[10] = 0x0;
                                IOReport[9] = 0x0;
                                IOReport[8] = 0x0;
                                IOReport[12] = 0x0;

                                if (Istatus8)
                                {
                                    IOReport[13] = 0x26;
                                    IOReport[14] = Convert.ToByte(InputId8);
                                }
                                else
                                {
                                    IOReport[13] = 0x27;
                                    IOReport[14] = Convert.ToByte(InputId8);
                                }
                                if (Convert.ToInt16(MarcaGsmId) == 2)
                                {
                                    IOReport = AddDate(sFecha, IOReport);
                                }
                                string bytes = "";
                                foreach (byte b in IOReport)
                                {
                                    bytes += " 0x" + b.ToString("X");
                                }
                                _logLTLI.LogWarning(bytes.Trim());
                                processPacket(IMEI, IOReport);
                                Thread.Sleep(2000);
                            }
                            #endregion
                        }
                    }
                }
            }
        }
        public DateTime FromUnixTime(long unixTime)
        {
            DateTime epoch = new DateTime(1970, 1, 1, 0, 0, 0, 0);
            return epoch.AddSeconds(unixTime);
        }
        public bool[] GetBits(byte b)
        {
            bool[] bits = new bool[8];
            for (int i = 0; i < 8; i++)
            {
                bits[i] = ((b & 0x80) != 0);
                b *= 2;
            }
            Array.Reverse(bits);
            return bits;
        }
        public async Task<Report> SetReportInputChange(bool[] IOAnt, bool[] IOAct, Report report)
        {
            if (IOAnt[0] != IOAct[0])//Ignicion bit 0 siempre
            {
                _logLTLI.LogWarning("Entrada1 Status Anterior: " + IOAnt[0].ToString());
                _logLTLI.LogWarning("Entrada1 Status Actual: " + IOAnt[0].ToString());
                report.ioindex = 0;
                report.Cmdkey = IOAct[0] ? (byte)0x26 : (byte)0x27;
                // await _cajaService.UpdIgnitionStatusAsync(report.ClienteId, report.CajaId, IOAct[0] ? 1 : 0);
            }

            if (IOAnt[1] != IOAct[1])//Panico Entrada 1 bit 1 siempre
            {
                _logLTLI.LogWarning("Entrada1 Status Anterior: " + IOAnt[1].ToString());
                _logLTLI.LogWarning("Entrada1 Status Actual: " + IOAct[1].ToString());
                report.Cmdkey = 0x11; //Panico
            }
            if (IOAnt[2] != IOAct[2])//Entrada 2
            {
                _logLTLI.LogWarning("Entrada2 Status Anterior: " + IOAnt[2].ToString());
                _logLTLI.LogWarning("Entrada2 Status Actual: " + IOAct[2].ToString());

                report.ioindex = 2;
                report.Cmdkey = IOAct[2] ? (byte)0x26 : (byte)0x27;
            }
            if (IOAnt[3] != IOAct[3])//Entrada 3
            {
                _logLTLI.LogWarning("Entrada3 Status Anterior: " + IOAnt[3].ToString());
                _logLTLI.LogWarning("Entrada3 Status Actual: " + IOAct[3].ToString());

                report.ioindex = 3;
                report.Cmdkey = IOAct[3] ? (byte)0x26 : (byte)0x27;
            }

            if (IOAnt[4] != IOAct[4]) //Entrada 4
            {
                _logLTLI.LogWarning("Entrada4 Status Anterior: " + IOAnt[4].ToString());
                _logLTLI.LogWarning("Entrada4 Status Actual: " + IOAct[4].ToString());

                report.ioindex = 4;
                report.Cmdkey = IOAct[4] ? (byte)0x26 : (byte)0x27;
            }

            if (IOAnt[5] != IOAct[5]) //Entrada 5
            {
                _logLTLI.LogWarning("Entrada5 Status Anterior: " + IOAnt[5].ToString());
                _logLTLI.LogWarning("Entrada5 Status Actual: " + IOAct[5].ToString());

                report.ioindex = 5;
                report.Cmdkey = IOAct[5] ? (byte)0x26 : (byte)0x27;
            }

            if (IOAnt[6] != IOAct[6]) //Entrada 6
            {
                _logLTLI.LogWarning("Entrada6 Status Anterior: " + IOAnt[6].ToString());
                _logLTLI.LogWarning("Entrada6 Status Actual: " + IOAct[6].ToString());

                report.ioindex = 6;
                report.Cmdkey = IOAct[6] ? (byte)0x26 : (byte)0x27;
            }

            if (IOAnt[7] != IOAct[7]) //Entrada 7
            {
                _logLTLI.LogWarning("Entrada7 Status Anterior: " + IOAnt[7].ToString());
                _logLTLI.LogWarning("Entrada7 Status Actual: " + IOAct[7].ToString());

                report.ioindex = 7;
                report.Cmdkey = IOAct[7] ? (byte)0x26 : (byte)0x27;
            }
            return report;
        }
        public long GetMobileID(byte[] buffer)
        {
            byte[] mId = new byte[buffer[1]];
            Array.Copy(buffer, 2, mId, 0, mId.Length);
            byte[] temp = new byte[8];
            Array.Copy(mId, 0, temp, (8 - mId.Length), mId.Length);
            Array.Reverse(temp);

            long MobileID = BitConverter.ToInt64(temp, 0);
            return MobileID;
        }
        public void FwdPaccketsDist(byte[] buffer, string IMEI, string Nombre, string IPDest, int Port)
        {
            IPAddress IP = IPAddress.Parse(IPDest);
            IPEndPoint remoteEP = new IPEndPoint(IP, Port);
            _logLTLI.LogWarning("Iridium Forwading Services");
            _logLTLI.LogWarning($"Enviando paquete a {Nombre} de {IMEI}, fecha: {DateTime.Now.ToString("M-dd-yyyy HH: mm:ss tt")}");
            //Trace.WriteLine("Enviando paquete a " + Nombre + " de " + IMEI + " fecha" + DateTime.Now.ToString("M-dd-yyyy HH:mm:ss tt"));
            string startMsg = DateTime.Now.ToString("M-dd-yyyy HH:mm:ss tt") + " sending packet to " + Nombre + " length: " + buffer.Length + " imei:";
            _logLTLI.LogWarning(GetByteString(IMEI, startMsg, buffer));
            Socket s = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            
            ExceptionHandler.Handle(() =>
            {
                s.Connect(remoteEP);

                int result = s.Send(buffer);

                if (result > 0)
                {
                    s.Close();
                    _logLTLI.LogWarning("Se envio correctamente");
                }
                else
                {

                }
            }, _logLTLI, nameof(FwdPaccketsDist));
        }
        public string GetByteString(string IMEI, string startMsg, byte[] buffer)
        {
            string bytes = startMsg + " " + IMEI + "\r\n";
            foreach (byte b in buffer)
            {
                bytes += " 0x" + b.ToString("X");
            }
            return bytes;
        }
        public void SendPanicIOS(int ClienteId, short CajaId)
        {
            byte[] data = null;

            //string cmds = "SIO,3,1\r\nSIO,4,1";
            string cmds = "SIO,3,1\r\nSIO,4,1\r\nSIO,5,1";
            data = new UTF8Encoding(true).GetBytes(cmds);
            //            SendData(ClienteID,CajaID,data);
            //			Thread.Sleep(new TimeSpan(0,0,0,10,0));
            //			string cmds2 = "SIO,5,1";
            //data = new UTF8Encoding(true).GetBytes(cmds2);
            SendData(ClienteId, CajaId, data, 1);
            Thread.Sleep(new TimeSpan(0, 0, 0, 60, 0));
            string cmds3 = "SIO,3,0\r\nSIO,4,0\r\nSIO,5,0";
            data = new UTF8Encoding(true).GetBytes(cmds3);
            SendData(ClienteId, CajaId, data, 1);
        }
        public bool SendData(int ClienteId, short CajaId, byte[] Msg, int Mode)
        {
            IMEI = _cajaService.GetIMEI(ClienteId, CajaId);
            string bytes = "IRIDIUM IMEI sending: " + IMEI + "  " + Encoding.ASCII.GetString(Msg);
            //			foreach(byte b in Msg)
            //			{
            //				bytes+=" 0x" + b.ToString("X");
            //			}
            //Trace.WriteLine(bytes);
            _logLTLI.LogWarning(bytes);
            if (Mode == 2)
            {
                resSended = SendMail(IMEI, Msg);
            }
            else
            {
                //sended = SendTCP(IMEI, Msg);
            }
            return resSended;
        }
        public bool SendMail(string IMEI, byte[] Msg)
        {
            _logLTLI.LogWarning("Enviando correo...");
            sended = _emailService.EnviarCorreoAsync(IMEI, PathFile, Msg);
            if (Convert.ToBoolean(sended))
            {
                resSended = true;
            }
            else
            {
                resSended = false;
            }
            return resSended;
        }
        public unsafe byte* vExtractTimeData(byte* pSource, tDateTime* pxDateTime)
        {
            ExceptionHandler.Handle(() =>
            {
                pxDateTime->year = (((*pSource) >> 4) & 0x000F) + 2024;
                pxDateTime->month = Convert.ToByte((*pSource) & 0x0F);
                pSource++;
                pxDateTime->minute = Convert.ToByte((*pSource) & 0x3F);
                pxDateTime->hour = Convert.ToByte(((*pSource) >> 6) & 0x03);
                pSource++;
                pxDateTime->hour |= Convert.ToByte((((*pSource) & 0x07) << 2));
                pxDateTime->day = Convert.ToByte(((*pSource) >> 3) & 0x1F);
                pSource++;

            }, _logLTLI, nameof(vExtractTimeData));
            return pSource;
        }
        public Report GetFlightEventReport(byte FlightState, Report report)
        {

            string desc = "";
            byte[] bmsg = null;
            int length = 0;
            byte[] sendpack = null;
            MessageType = 0; //Position Report
            switch (FlightState)
            {
                case 1:
                    desc = "Departure";
                    MessageType = 33;
                    break;
                case 2:
                    desc = "Inflight";
                    break;
                case 3:
                    desc = "Arrival";
                    MessageType = 34;
                    break;
                case 4:
                    desc = "Landed";
                    break;
            }
            report.descripcion = desc;
            report.Cmdkey = 0x51;
            return report;
        }
        public byte[] GenerateSemarPacket(string IMEI, int ClienteId, short CajaId, double lat, double lon, double vel, double head, double alt, byte MsgType, DateTime Fecha)
        {

            MsgCount++;
            AirCraftID = _cajaService.GetEconomico(ClienteId, CajaId).PadRight(10, ' ');
            sequence = MsgCount; //GetSequenceToSend(ClienteId,CajaId);
            MsgServerNum = 2; //No se que numero seriamos 
            Latitud = lat.ToString("#00.0000000").PadRight(11, ' ');
            Longitud = lon.ToString("#00.0000000").PadRight(12, ' ');
            string Speed = (vel * 0.277778).ToString("000.0");//kmh to m/s
            string Heading = head.ToString("000.0");
            string Altitud = (alt * 3.28084).ToString("#00000.000").PadRight(10, ' ');//mts to feets
            byte bStatus = MsgType == 32 ? (byte)1 : (byte)0; //Panic button 
            StringBuilder builder = new StringBuilder();
            builder
              .Append(MsgType.ToString().PadLeft(3, '0'))
              .Append(sequence.ToString().PadLeft(5, '0'))
              .Append(MsgServerNum)
              .Append(AirCraftID)
              .Append(IMEI)
              .Append(Fecha.Month.ToString().PadLeft(2, '0'))
              .Append(Fecha.Day.ToString().PadLeft(2, '0'))
              .Append(Fecha.Year)
              .Append(Fecha.Hour.ToString().PadLeft(2, '0'))
              .Append(Fecha.Minute.ToString().PadLeft(2, '0'))
              .Append(Fecha.Second.ToString().PadLeft(2, '0'))
              .Append(Latitud)
              .Append(Longitud)
              .Append(Altitud)
              .Append(Heading)
              .Append(Speed)
              .Append("TBD")
              .Append("1")// Button Configuration  = PRESS
              .Append(bStatus)//Button Status solo si fue panico mandar 1
              .Append("0") //Fix not reported
              .Append("00.0") //PDOP no manejamos se envia 00.0 por default
              .Append("00.0") //HDOP no manejamos se envia 00.0 por default
              .Append("00.0") //VDOP no manejamos se envia 00.0 por default
              .Append("\r\n"); //Fin packet

            byte[] buffer = new byte[builder.ToString().Length + 1];
            buffer[0] = 0x2;//Header STX
            byte[] data = Encoding.ASCII.GetBytes(builder.ToString());
            Array.Copy(data, 0, buffer, 1, data.Length);

            return buffer;
        }
        public void SendToSemar(byte[] buffer, string IMEI)
        {
            //this.CheckDistClient(IMEI,out DistribuidorId,out Nombre,out IPDest, out Port, out MsgCount, out Activo);
            if (DistribuidorId > 0 && Nombre != "" && IPDest != "" && Activo)
            {
                FwdPaccketsDist(buffer, IMEI, Nombre, IPDest, Port);
                Trace.WriteLine("ASCII packet sended: " + Encoding.ASCII.GetString(buffer));
                //Actualizo Contador Global
                _cajaService.UpdMsgCount(DistribuidorId, MsgCount);
            }
        }
        public byte[] AddDate(string Date, byte[] data)
        {
            byte[] Fecha = Encoding.ASCII.GetBytes(Date);
            byte[] buffer = new byte[data.Length + Fecha.Length];
            Array.Copy(Fecha, 0, buffer, 0, Fecha.Length);
            Array.Copy(data, 0, buffer, Fecha.Length, data.Length);
            return buffer;
        }
        public void processPacket(string IMEI, byte[] buffer)
        {
            byte[] bufferLength;
            if (_tracingOptions.Value.BytesTraceEnabled)
            {
                string bytes = "IMEI receiving: " + IMEI;
                foreach (byte b in buffer)
                {
                    bytes += " 0x" + b.ToString("X");
                }
                Trace.WriteLine(bytes);
            }
            short cajaID;
            int clienteID;
            var resultClienteCaja =  _repositorio.GetClienteCajaFromIMEI(IMEI);    //Cambiar por funcion que 
            byte cmdkey = buffer.Length > 13 ? buffer[13] : buffer[3];
            int MarcaGsmId = Convert.ToInt16(_repositorio.GetMarcaGsmId(resultClienteCaja.clienteID, resultClienteCaja.cajaID));
            if (MarcaGsmId == 2)
            {
                //byte[] btemp = DecodeMessageCemex(buffer);
                //buffer = btemp;
            }
            
        }

        public void SendAnswerOutputSendToRabbitMQ(string IMEI) 
        {
            var SendInformationOutput = new InfoRequestOutput
            {
                Id = 200,
                Msg = $"El comando fue ejecutado correctamente en el dispositivo.",
                IMEI = IMEI
            };

            ExceptionHandler.Handle(() =>
            {
                string json = JsonSerializer.Serialize(SendInformationOutput);
                var body = Encoding.UTF8.GetBytes(json);
                var properties = _channel.CreateBasicProperties();
                properties.ContentType = "application/json";
                properties.DeliveryMode = 2;

                _channel.BasicPublish(exchange: ExchangeName,
                                      routingKey: RoutingKey,
                                      basicProperties: properties,
                                      body: body);
                _logLTLI.LogWarning($"Mensaje que sera enviado a RabbitMQ en formato JSON: {json}");

            }, _logLTLI, nameof(SendAnswerOutputSendToRabbitMQ));
        }
        public void SendInformationToRabbitMQ(Report report, bool[] InputBits, bool[] OutputBits)
        {
            ExceptionHandler.Handle(() =>
            {
                List<bool> lstInputBits = InputBits.ToList();
                List<bool> lstOutputBits = OutputBits.ToList();

                var mensajeRabbitMQ = new InfoRequest
                {
                    IMEI = report.IMEI,
                    ModeloId = report.ModeloGsmId,
                    BitMap = new List<BitMap>
                    {
                       new BitMap
                       {
                         EnochDate         = DateTime.UtcNow,
                         Latitude          = (float)report.Latitud,
                         Longitude         = (float)report.Longitud,
                         Speed             = (float)report.Velocidad,
                         Altitude          = (float) report.Altitud,
                         Heading           = (float)report.Heading,
                         GpsFix            = report.Fix,
                         GpsSatsView       = report.SatView,
                         HaveSerialDevice  = false,
                         ValueSerialDevice = "N/A",
                         IOs = new IOs
                         {

                             Input  = lstInputBits,
                             Output = lstOutputBits
                         }
                       }
                    }
                };

                string json = JsonSerializer.Serialize(mensajeRabbitMQ);
                var body = Encoding.UTF8.GetBytes(json);
                var properties = _channel.CreateBasicProperties();
                properties.ContentType = "application/json";
                properties.DeliveryMode = 2;

                _channel.BasicPublish(exchange: ExchangeName,
                                      routingKey: RoutingKey,
                                      basicProperties: properties,
                                      body: body);
                _logLTLI.LogWarning($"Mensaje enviado a RabbitMQ en JSON: {json}");
            }, _logLTLI, nameof(FwdPaccketsDist));
        }
        public byte[] vExtractTimeDataAsync(Memory<byte> pSouce, ref tDateTime pxDateTime)
        {
            ReadOnlySpan<byte> span = pSouce.Span;

            //pxDateTime->year = (((*pSource) >> 4) & 0x000F) + 2024;
            //pxDateTime->month = Convert.ToByte((*pSource) & 0x0F);
            //pSource++;
            //pxDateTime->minute = Convert.ToByte((*pSource) & 0x3F);
            //pxDateTime->hour = Convert.ToByte(((*pSource) >> 6) & 0x03);
            //pSource++;
            //pxDateTime->hour |= Convert.ToByte((((*pSource) & 0x07) << 2));
            //pxDateTime->day = Convert.ToByte(((*pSource) >> 3) & 0x1F);
            //pSource++;

            byte b0 = span[0];
            pxDateTime.year = ((b0 >> 4) & 0x0F) + 2024;
            pxDateTime.month = (byte)(b0 & 0x0F);

            byte b1 = span[1];
            pxDateTime.minute = (byte)(b1 & 0x3F);
            pxDateTime.hour = (byte)((b1 >> 6) & 0x03);

            byte b2 = span[2];
            pxDateTime.hour |= (byte)((b2 & 0x07) << 2);
            pxDateTime.day = (byte)((b2 >> 3) & 0x1F);

            ExceptionHandler.Handle(() =>
            {
               

            }, _logLTLI, nameof(vExtractTimeDataAsync));
            return new byte[] {b0,b1,b2};
        }
    }
}
    
