using Inmosat.MigracionIridium.WorkerService.Models.ResultadoMetodos;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Inmosat.MigracionIridium.WorkerService.Repositories.Interfaces
{
    public interface IRepositoryVoyager
    {
        public Task<ClienteCajaFromIMEI> GetClienteCajaFromIMEIAsync(string IMEI);
        public ClienteCajaFromIMEI GetClienteCajaFromIMEI(string IMEI);
        public int GetMarcaGsmId(int clienteID, short cajaID);
        public int GetModeloGsmId(int ClienteID, short CajaID);
        public byte GetInputBackStates(int ClienteId, short CajaId);
        public bool EsClienteAereo(int ClienteId);
        public byte ProcessFlightValidations(int ClienteId, short CajaId, double Latitud, double Longitud, double Speed, double Altitud);
        public void UpdGPSData(int ClienteID, short CajaID, double Speed, double Course, double Altitud);
        public void UpdFlags(int ClienteId, int CajaId, bool isPoll, bool isIO);
        public void SaveInputStates(int ClienteId, short CajaId, byte IOStatess);
        public void UpdVoltages(int ClienteID, short CajaID, double PwrVolt, double BckVolt);
        public Task<CheckDistClient> CheckDistClientAsync(string IMEI);
    }
}
