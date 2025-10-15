using Inmosat.MigracionIridium.WorkerService.Models;
using Inmosat.MigracionIridium.WorkerService.Models.ResultadoMetodos;
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading.Tasks;
using static Inmosat.MigracionIridium.WorkerService.Structus.Structs;

namespace Inmosat.MigracionIridium.WorkerService.Services.LogicWorkers.Interfaces
{
    public interface ILogicTcpListenerIridium
    {
        public Task processPacketIridium(byte[] data);
        public Task DecodeMessageCarfinder(string IMEI, byte[] buffer, ClienteCajaFromIMEI resultClienteCaja, int ModeloGsmIDs);
        public Task<Report> SetReportInputChange(bool[] IOAnt, bool[] IOAct, Report report);
        public string GetByteString(string IMEI, string startMsg, byte[] buffer);
        public bool[] GetBits(byte b);
        public long GetMobileID(byte[] buffer);
        public DateTime FromUnixTime(long unixTime);
        public void FwdPaccketsDist(byte[] buffer, string IMEI, string Nombre, string IPDest, int Port);
        public unsafe void preProcessPacketIridium(byte[] buffer, int lenght, byte* data,string IMEI);
        public Task preProcessPacketIridiumAsync(byte[] buffer, int lenght, Memory<byte> data);
        public void SendPanicIOS(int ClienteId, short CajaId);
        public bool SendData(int ClienteId, short CajaId, byte[] Msg, int Mode);
        public bool SendMail(string IMEI, byte[] Msg);
        public unsafe byte* vExtractTimeData(byte* pSource, tDateTime* pxDateTime);
        public byte[] vExtractTimeDataAsync(Memory<byte> pSouce, ref tDateTime pxDateTime);
        public Report GetFlightEventReport(byte FlightState, Report report);
        public byte[] GenerateSemarPacket(string IMEI, int ClienteId, short CajaId, double lat, double lon
        , double vel, double head, double alt, byte MsgType, DateTime Fecha);
        public void SendToSemar(byte[] buffer, string IMEI);
        public byte[] AddDate(string Date, byte[] data);
        public unsafe void processPacket(string IMEI, byte[] buffer);
        public void SendInformationToRabbitMQ(Report report, bool[] InputBits, bool[] OutputBits);

    }
}
