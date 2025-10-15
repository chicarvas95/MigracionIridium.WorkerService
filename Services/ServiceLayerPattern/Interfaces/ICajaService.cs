using Inmosat.MigracionIridium.WorkerService.Models.ResultadoMetodos;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Inmosat.MigracionIridium.WorkerService.Services.ServiceLayerPattern.Interfaces
{
    public interface ICajaService
    {
        //Task<(int CajaId, int ClienteId)> GetClienteCajaFromIMEIAsync(string IMEI);
        public Task<int> GetModeloGsmIdAsync(int ClienteID, short CajaID);
        //Task<int> GetMarcaGsmIdAsync(int clienteID, short cajaID);
        public Task<byte> GetInputBackStatesAsync(int ClienteId, short CajaId);
        Task<CheckDistClient> CheckDistClientAsync(string IMEI);
        //Task<ClienteCajaFromIMEI> GetClienteCajaFromIMEI2Async(string IMEI);
        Task SaveInputStatesAsync(int ClienteId, short CajaId, byte IOStates);
        Task UpdIgnitionStatusAsync(int ClienteId, short CajaId, int Status);
        Task InsHistoricoMensajesAsync(short CajaId,int ClienteId, DateTime Fecha, object Mensaje, object Descripcion, object Clave, object latitud, object longitud, object velocidad,object heading, object altitud, object fix, object tipoMensaje);

        public ClienteCajaFromIMEI GetClienteCajaFromIMEI3(string IMEI);
        public byte GetInputBackStates(int ClienteId, short CajaId);
        public void UpdVoltages(int ClienteID, short CajaID, double PwrVolt, double BckVolt);
        public void SaveInputStates(int ClienteId, short CajaId, byte IOStatess);
        public string GetIMEI(int ClienteId, short CajaId);
        public void UpdFlags(int ClienteId, int CajaId, bool isPoll, bool isIO);
        public bool EsClienteAereo(int ClienteId);
        public byte ProcessFlightValidations(int ClienteId, short CajaId, double Latitud, double Longitud, double Speed, double Altitud);
        public void UpdGPSData(int ClienteID, short CajaID, double Speed, double Course, double Altitud);
        public void UpdMsgCount(int DistId, int Count);
        public string GetEconomico(int ClienteId, short CajaId);
        public int GetMarcaGsmId(int clienteID, short cajaID);
        public int GetModeloGsmId(int ClienteID, short CajaID);

    }
}
