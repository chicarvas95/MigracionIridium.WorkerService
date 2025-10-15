using Inmosat.MigracionIridium.WorkerService.Models.ResultadoMetodos;
using Inmosat.MigracionIridium.WorkerService.Repositories.Interfaces;
using Inmosat.MigracionIridium.WorkerService.Services.ServiceLayerPattern.Interfaces;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Inmosat.MigracionIridium.WorkerService.Services.ServiceLayerPattern
{
    
    public class CajaService : ICajaService
    {
        private readonly ICajaRepository _repo;
        private byte resBS;
        private string resIMEI,NoEco = "";
        private bool resEsClienteAereo = false;
        private int MarcaGsmId, ModeloGsmId = 0;

        public CajaService(ICajaRepository repo)
        {
            _repo = repo;
        }

        //public async Task<(int CajaId, int ClienteId)> GetClienteCajaFromIMEIAsync(string IMEI) => await _repo.GetClienteCajaFromIMEIAsync(IMEI);

        public async Task<int> GetModeloGsmIdAsync(int ClienteID, short CajaID) => await _repo.GetModeloGsmIdAsync(ClienteID, CajaID);

        public async Task<CheckDistClient> CheckDistClientAsync(string IMEI) => await _repo.CheckDistClientAsync(IMEI);

        //public async Task<ClienteCajaFromIMEI> GetClienteCajaFromIMEI2Async(string IMEI) => await _repo.GetClienteCajaFromIMEI2Async(IMEI);

        //public async Task<int> GetMarcaGsmIdAsync(int clienteID, short cajaID) => await _repo.GetMarcaGsmIdAsync(clienteID, cajaID);

        public async Task<byte> GetInputBackStatesAsync(int ClienteId, short CajaId) => await _repo.GetInputBackStatesAsync(ClienteId, CajaId);

        public async Task SaveInputStatesAsync(int ClienteId, short CajaId, byte IOStates) => await _repo.SaveInputStatesAsync(ClienteId, CajaId, IOStates);

        public async Task UpdIgnitionStatusAsync(int ClienteId, short CajaId, int Status) => await _repo.UpdIgnitionStatusAsync(ClienteId,CajaId,Status);

        public async Task InsHistoricoMensajesAsync(short CajaId,
                                         int ClienteId,
                                         DateTime Fecha,
                                         object Mensaje,
                                         object Descripcion,
                                         object Clave,
                                         object latitud,
                                         object longitud,
                                         object velocidad,
                                         object heading,
                                         object altitud,
                                         object fix, 
      object tipoMensaje) => await _repo.InsHistoricoMensajesAsync(CajaId, ClienteId, Fecha, Mensaje, Descripcion, Clave, latitud, longitud, velocidad, heading, altitud, fix, tipoMensaje);

      public ClienteCajaFromIMEI GetClienteCajaFromIMEI3(string IMEI) 
      {
            var resultado = new ClienteCajaFromIMEI();
            try
            {
               //resultado =  _repo.GetClienteCajaFromIMEI3(IMEI);
            }
            catch
            {
                throw;
            }
            return resultado;
      }

      public void UpdVoltages(int ClienteID, short CajaID, double PwrVolt, double BckVolt)
      {
            try
            {
                _repo.UpdVoltages(ClienteID, CajaID, PwrVolt, BckVolt);
            }
            catch
            {
                throw;
            }
      }

      public byte GetInputBackStates(int ClienteId, short CajaId)
      {
            try
            {
                resBS = _repo.GetInputBackStates(ClienteId, CajaId);
            }
            catch 
            {
                throw;
            }
            return resBS;
      }

      public void SaveInputStates(int ClienteId, short CajaId, byte IOStatess)
        {
            try
            {
                _repo.SaveInputStates(ClienteId, CajaId, IOStatess);
            }
            catch 
            {
                throw;
            }
        }

      public string GetIMEI(int ClienteId, short CajaId)
        {
            try
            {
                resIMEI = _repo.GetIMEI(ClienteId, CajaId);
            }
            catch
            {
                throw;
            }
            return resIMEI;
        }

      public void UpdFlags(int ClienteId, int CajaId, bool isPoll, bool isIO)
        {
            try
            {
                _repo.UpdFlags(ClienteId, CajaId, isPoll, isIO);
            }
            catch 
            {
                throw;
            }
        }

      public bool EsClienteAereo(int ClienteId)
        {
            try
            {
                resEsClienteAereo = _repo.EsClienteAereo(ClienteId);
            }
            catch 
            {
                throw;
            }
            return resEsClienteAereo;
        }

      public byte ProcessFlightValidations(int ClienteId, short CajaId, double Latitud, double Longitud, double Speed, double Altitud)
        {
            try
            {
                resBS = _repo.ProcessFlightValidations(ClienteId, CajaId, Latitud, Longitud, Speed, Altitud);
            }
            catch
            {
                throw;
            }
            return resBS;
        }

      public void UpdGPSData(int ClienteID, short CajaID, double Speed, double Course, double Altitud)
        {
            try
            {
                _repo.UpdGPSData(ClienteID, CajaID, Speed, Course, Altitud);
            }
            catch 
            {
                throw;
            }
        }

      public void UpdMsgCount(int DistId, int Count)
        {
            try
            {
                _repo.UpdMsgCount(DistId, Count);
            }
            catch
            {
                throw;
            }
        }

      public string GetEconomico(int ClienteId, short CajaId)
        {
            try
            {
                NoEco = _repo.GetEconomico(ClienteId, CajaId);
            }
            catch
            {

                throw;
            }
            return NoEco;
        }

      public int GetMarcaGsmId(int clienteID, short cajaID)
      {
            try
            {
                MarcaGsmId = _repo.GetMarcaGsmId(clienteID, cajaID);
            }
            catch
            {
                throw;
            }
            return MarcaGsmId;
      }

        public Task<int> GetMarcaGsmIdAsync(int clienteID, short cajaID)
        {
            try
            {
                return _repo.GetMarcaGsmIdAsync(clienteID, cajaID);
            }
            catch
            {
                throw;
            }
        }

        public int GetModeloGsmId(int ClienteID, short CajaID)
        {
            try
            {
                ModeloGsmId = _repo.GetModeloGsmId(ClienteID, CajaID);
            }
            catch
            {
                throw;
            }
            return ModeloGsmId; 
        }
    }
}
