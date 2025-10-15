using Inmosat.MigracionIridium.WorkerService.Models;
using Inmosat.MigracionIridium.WorkerService.Models.ResultadoMetodos;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Inmosat.MigracionIridium.WorkerService.Repositories.Interfaces
{
    public interface ICajaRepository
    {
        public Task<ClienteCajaFromIMEI> GetClienteCajaFromIMEIAsync(string IMEI,int ModeloId);
        public Task<int> GetModeloGsmIdAsync(int ClienteID, short CajaID);
        public Task<int> GetModeloIdByIMEIAsync(string IMEI);
        public Task<CheckDistClient> CheckDistClientAsync(string IMEI);
        public Task<int> GetMarcaGsmIdAsync(int clienteID, short CajaId);
        public Task<byte> GetInputBackStatesAsync(int ClienteId, short CajaId);
        public Task SaveInputStatesAsync(int ClienteId, short CajaId, byte IOStates);
        public Task SaveLogTramasCarFinderSat(Report reportData, bool[] InputBits, bool[] OutputBits);
        public Task UpdIgnitionStatusAsync(int ClienteId, short CajaId, int Status);
        public Task InsHistoricoMensajesAsync(short CajaId, int ClienteId, DateTime Fecha, object Mensaje, object Descripcion, object Clave, object latitud, object longitud, object velocidad, object heading, object altitud, object fix, object tipoMensaje);
        public Task UpdFlagsAsync(int ClienteId, int CajaId, bool isPoll, bool isIO);
        public Task UpdVoltagesAsync(int ClienteId, short CajaId, double PwrVolt, double BckVolt);
        public Task<byte> ProcessFlightValidationsAsync(int ClienteId, short CajaId, double Latitud, double Longitud, double Speed, double Altitud);
        public Task UpdGPSDataAsync(int ClienteID, short CajaID, double Speed, double Course, double Altitud);
        public Task<bool> EsClienteAereoAsync(int ClienteId);

        public void UpdVoltages(int ClienteID, short CajaID, double PwrVolt, double BckVolt);
        public byte GetInputBackStates(int ClienteId, short CajaId);
        public void SaveInputStates(int ClienteId, short CajaId, byte IOStatess);
        public string GetIMEI(int ClienteId, short CajaId);
        public string ObtenerConnectionString(int ModeloId);
        public void UpdFlags(int ClienteId, int CajaId, bool isPoll, bool isIO);
        public bool EsClienteAereo(int ClienteId);
        public byte ProcessFlightValidations(int ClienteId, short CajaId, double Latitud, double Longitud, double Speed, double Altitud);
        public void UpdGPSData(int ClienteID, short CajaID, double Speed, double Course, double Altitud);
        public void UpdMsgCount(int DistId, int Count);
        public string GetEconomico(int ClienteId, short CajaId);
        public int GetMarcaGsmId(int clienteID, short cajaID);
        public int GetModeloGsmId(int ClienteID, short CajaID);
        public ClienteCajaFromIMEI GetClienteCajaFromIMEI(string IMEI);

    }

}
