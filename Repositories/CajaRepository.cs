using Inmosat.MigracionIridium.WorkerService.Helpers;
using Inmosat.MigracionIridium.WorkerService.Models;
using Inmosat.MigracionIridium.WorkerService.Models.RabbitMQ.CarFinderSat;
using Inmosat.MigracionIridium.WorkerService.Models.ResultadoMetodos;
using Inmosat.MigracionIridium.WorkerService.Repositories.Interfaces;
using Inmosat.MigracionIridium.WorkerService.Workers;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Configuration;
using System;
using System.Collections.Generic;
using System.Data;
using System.Data.SqlClient;
using System.Diagnostics;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Inmosat.MigracionIridium.WorkerService.Repositories
{
    public class CajaRepository : ICajaRepository
    {
        private readonly ILogger<CajaRepository> _logger;
        private readonly string _connectionString;
        private readonly IConfiguration _configuration;
        private readonly string _connectionStringVoyager;
        private short cajaId;
        private int clienteId,ModeloGsmId, MarcaGsmId = 0;
        private byte IOStates, FlightState = 0;
        private string resultIMEI,NoEco = "";
        private bool resEsClienteAereo;

        public CajaRepository(IConfiguration configuration, ILogger<CajaRepository> logger)
        {
            _connectionString        = configuration.GetConnectionString("BDINMOSAT");
            _configuration = configuration;
            _logger = logger;
        }

        #region metodos asincronicos
        public async Task<int> GetModeloGsmIdAsync(int ClienteID, short CajaID)
        {
                await ExceptionHandler.HandleAsync(async () => 
                {
                    using var conn = new SqlConnection(_connectionString);

                    using (SqlCommand cmd = new SqlCommand("spSelModeloGsmId", conn))
                    {
                        cmd.CommandType = System.Data.CommandType.StoredProcedure;
                        cmd.Parameters.Add(new SqlParameter("@ClienteID", System.Data.SqlDbType.Int, 4) { Value = ClienteID });
                        cmd.Parameters.Add(new SqlParameter("@CajaID", System.Data.SqlDbType.SmallInt, 2) { Value = CajaID });
                        await conn.OpenAsync();

                        using (SqlDataReader reader = cmd.ExecuteReader())
                        {
                            if (await reader.ReadAsync())
                            {
                                ModeloGsmId = (int)reader.GetInt32(reader.GetOrdinal("ModeloGsmId"));
                            }
                        }
                    }
                }, _logger, nameof(GetModeloGsmIdAsync));
               
                return ModeloGsmId;
        }
        public async Task<int> GetModeloIdByIMEIAsync(string IMEI)
        {
            await ExceptionHandler.HandleAsync(async () =>
            {
                using var conn = new SqlConnection(_connectionString);
                using (SqlCommand cmd = new SqlCommand("SpSelModeloIdByIMEI", conn))
                {
                    cmd.CommandType = System.Data.CommandType.StoredProcedure;
                    cmd.Parameters.Add(new SqlParameter("@IMEI", System.Data.SqlDbType.VarChar, 20) { Value = IMEI });
                    await conn.OpenAsync();

                    using (SqlDataReader reader = cmd.ExecuteReader())
                    {
                        if (await reader.ReadAsync())
                        {
                            ModeloGsmId = (int)reader.GetInt32(reader.GetOrdinal("ModeloGSMId"));
                        }
                    }
                }
            }, _logger, nameof(GetModeloIdByIMEIAsync));
            return ModeloGsmId;
        }
        public async Task<CheckDistClient> CheckDistClientAsync(string IMEI)
        {
            var resultado = new CheckDistClient();

            await ExceptionHandler.HandleAsync(async () =>
            {
                using var conn = new SqlConnection(_connectionString);
                using (SqlCommand cmd = new SqlCommand("spChkIFDistClient", conn))
                {
                    cmd.CommandType = System.Data.CommandType.StoredProcedure;
                    cmd.Parameters.Add(new SqlParameter("@IMEI", System.Data.SqlDbType.VarChar, 50) { Value = IMEI });
                    await conn.OpenAsync();
                    using (SqlDataReader reader = cmd.ExecuteReader())
                    {
                        if (await reader.ReadAsync())
                        {
                             resultado = new CheckDistClient
                            {
                                //Distribuidor = reader.GetInt32(reader.GetOrdinal("DistribuidorId")),
                                Nombre = reader.GetString(reader.GetOrdinal("Nombre")),
                                IPDest = reader.GetString(reader.GetOrdinal("IPToSend")),
                                Port = reader.GetInt32(reader.GetOrdinal("Port")),
                                //MsgCount = reader.GetInt32(reader.GetOrdinal("MsgCount")),
                                Activo = reader.GetBoolean(reader.GetOrdinal("Activo"))
                            };
                        }
                    }
                }
            }, _logger, nameof(GetModeloGsmIdAsync));

            return resultado;
        }
        public async Task<ClienteCajaFromIMEI> GetClienteCajaFromIMEIAsync(string IMEI,int ModeloId)
        {
            var resultado = new ClienteCajaFromIMEI();
            string connectionString = ObtenerConnectionString(ModeloId);

            //await ExceptionHandler.HandleAsync(async () =>
            //{
                using var conn = new SqlConnection(connectionString);
                    using (SqlCommand cmd = new SqlCommand("GetCajabyIMEI", conn))
                    {
                        cmd.CommandType = System.Data.CommandType.StoredProcedure;
                        cmd.Parameters.Add(new SqlParameter("@IMEI", System.Data.SqlDbType.VarChar, 50) { Value = IMEI });
                        await conn.OpenAsync();
                        using (SqlDataReader reader = cmd.ExecuteReader())
                        {
                            if (await reader.ReadAsync())
                            {
                                resultado = new ClienteCajaFromIMEI
                                {
                                    cajaID = (short)reader.GetInt16(reader.GetOrdinal("CajaId")),
                                    clienteID = (int)reader.GetInt32(reader.GetOrdinal("ClienteId"))
                                };
                            }
                        }
                    }
            //}, _logger, nameof(GetClienteCajaFromIMEIAsync));

            return resultado;
        }
        public async Task<int> GetMarcaGsmIdAsync(int clienteID, short CajaId)
        {
            await ExceptionHandler.HandleAsync(async () =>
            {
                using var conn = new SqlConnection(_connectionString);
                using (SqlCommand cmd = new SqlCommand("spSelMarcaGsmId", conn))
                {
                    cmd.CommandType = System.Data.CommandType.StoredProcedure;
                    cmd.Parameters.Add(new SqlParameter("@ClienteId", System.Data.SqlDbType.Int, 4) { Value = clienteID });
                    cmd.Parameters.Add(new SqlParameter("@CajaId", System.Data.SqlDbType.SmallInt, 2) { Value = CajaId });
                    await conn.OpenAsync();

                    using (SqlDataReader reader = cmd.ExecuteReader())
                    {
                        if (await reader.ReadAsync())
                        {
                            MarcaGsmId = (int)reader.GetInt32(reader.GetOrdinal("MarcaGSMId"));
                        }
                    }
                }
            }, _logger, nameof(GetMarcaGsmIdAsync));

            return MarcaGsmId;
        }
        public async Task<byte> GetInputBackStatesAsync(int ClienteId, short CajaId)
        {
            await ExceptionHandler.HandleAsync(async () =>
            {
                using var conn = new SqlConnection(_connectionString);
                using (SqlCommand cmd = new SqlCommand("spGetInputBackStates", conn))
                {
                    cmd.CommandType = System.Data.CommandType.StoredProcedure;
                    cmd.Parameters.Add(new SqlParameter("@ClienteId", System.Data.SqlDbType.Int, 4) { Value = ClienteId });
                    cmd.Parameters.Add(new SqlParameter("@CajaId", System.Data.SqlDbType.SmallInt, 2) { Value = CajaId });
                    await conn.OpenAsync();

                    using (SqlDataReader reader = cmd.ExecuteReader())
                    {
                        if (await reader.ReadAsync())
                        {
                            IOStates = reader.GetByte(reader.GetOrdinal("IOStates"));
                        }
                    }
                }
            }, _logger, nameof(GetInputBackStatesAsync));

            return IOStates;
        }
        public async Task SaveInputStatesAsync(int ClienteId, short CajaId, byte IOStates)
        {
            await ExceptionHandler.HandleAsync(async () =>
            {
                using var conn = new SqlConnection(_connectionString);
                using var cmd = new SqlCommand("spSaveInputStates", conn)
                {
                    CommandType = System.Data.CommandType.StoredProcedure
                };

                cmd.Parameters.Add(new SqlParameter("@ClienteId", System.Data.SqlDbType.Int, 4) { Value = ClienteId });
                cmd.Parameters.Add(new SqlParameter("@CajaId", System.Data.SqlDbType.SmallInt, 2) { Value = CajaId });
                cmd.Parameters.Add(new SqlParameter("@IOStates", System.Data.SqlDbType.TinyInt, 1) { Value = IOStates });

                await conn.OpenAsync().ConfigureAwait(false);
                await cmd.ExecuteNonQueryAsync().ConfigureAwait(false);

            }, _logger, nameof(SaveInputStatesAsync));
        }
        public async Task SaveLogTramasCarFinderSat(Report reportData, bool[] InputBits, bool[] OutputBits)
        {
            await ExceptionHandler.HandleAsync(async () =>
            {
                using var conn = new SqlConnection(_connectionString);
                using var cmd = new SqlCommand("spSaveTramasCarFinderSat", conn)
                {
                    CommandType = System.Data.CommandType.StoredProcedure
                };
                cmd.Parameters.Add(new SqlParameter("@IMEI", System.Data.SqlDbType.VarChar, 20) { Value = reportData.IMEI });
                cmd.Parameters.Add(new SqlParameter("@EnochDate", System.Data.SqlDbType.DateTime) { Value = reportData.FechaUTC });
                cmd.Parameters.Add(new SqlParameter("@Latitude", System.Data.SqlDbType.VarChar, 15) { Value = reportData.Latitud });
                cmd.Parameters.Add(new SqlParameter("@Longitude", System.Data.SqlDbType.VarChar, 15) { Value = reportData.Longitud });
                cmd.Parameters.Add(new SqlParameter("@Heading", System.Data.SqlDbType.Int) { Value = reportData.Heading });
                cmd.Parameters.Add(new SqlParameter("@IO1", System.Data.SqlDbType.Bit) { Value = InputBits[0] });
                cmd.Parameters.Add(new SqlParameter("@IO2", System.Data.SqlDbType.Bit) { Value = InputBits[1] });
                cmd.Parameters.Add(new SqlParameter("@OUT1", System.Data.SqlDbType.Bit) { Value = OutputBits[0] });
                cmd.Parameters.Add(new SqlParameter("@OUT2", System.Data.SqlDbType.Bit) { Value = OutputBits[1] });
                await conn.OpenAsync().ConfigureAwait(false);
                await cmd.ExecuteNonQueryAsync().ConfigureAwait(false);
            }, _logger, nameof(SaveLogTramasCarFinderSat));
        }
        public async Task UpdIgnitionStatusAsync(int ClienteId, short CajaId, int Status)
        {
            await ExceptionHandler.HandleAsync(async () =>
            {
                using var conn = new SqlConnection(_connectionString);
                using var cmd = new SqlCommand("spWebSetIgnitionStatus", conn)
                {
                    CommandType = System.Data.CommandType.StoredProcedure
                };

                cmd.Parameters.Add(new SqlParameter("@ClienteId", System.Data.SqlDbType.Int, 4) { Value = ClienteId });
                cmd.Parameters.Add(new SqlParameter("@CajaId", System.Data.SqlDbType.SmallInt, 2) { Value = CajaId });
                cmd.Parameters.Add(new SqlParameter("@Ignition", System.Data.SqlDbType.Int, 4) { Value = Status });

                await conn.OpenAsync().ConfigureAwait(false);
                await cmd.ExecuteNonQueryAsync().ConfigureAwait(false);

            }, _logger, nameof(UpdIgnitionStatusAsync));
        }
        public async Task InsHistoricoMensajesAsync(short CajaId, int ClienteId, DateTime Fecha, object Mensaje, object Descripcion, object Clave, object latitud, object longitud, object velocidad, object heading, object altitud, object fix, object tipoMensaje)
        {
            await ExceptionHandler.HandleAsync(async () =>
            {
                using var conn = new SqlConnection(_connectionString);
                using var cmd = new SqlCommand("spInsHistoricoMensajes", conn)
                {
                    CommandType = System.Data.CommandType.StoredProcedure
                };

                cmd.Parameters.Add(new SqlParameter("@CajaNegraId", System.Data.SqlDbType.SmallInt, 2) { Value = CajaId });
                cmd.Parameters.Add(new SqlParameter("@ClienteId", System.Data.SqlDbType.Int, 4) { Value = ClienteId });
                cmd.Parameters.Add(new SqlParameter("@Fecha", System.Data.SqlDbType.DateTime, 0) { Value = Fecha });
                cmd.Parameters.Add(new SqlParameter("@Mensaje", System.Data.SqlDbType.VarChar, 255) { Value = Mensaje });
                cmd.Parameters.Add(new SqlParameter("@Descripcion", System.Data.SqlDbType.VarChar, 255) { Value = Descripcion });
                cmd.Parameters.Add(new SqlParameter("@Clave", System.Data.SqlDbType.VarChar, 10) { Value = Clave });
                cmd.Parameters.Add(new SqlParameter("@Latitud", System.Data.SqlDbType.Float, 8) { Value = latitud });
                cmd.Parameters.Add(new SqlParameter("@Longitud", System.Data.SqlDbType.Float, 8) { Value = longitud });
                cmd.Parameters.Add(new SqlParameter("@Velocidad", System.Data.SqlDbType.Float, 8) { Value = velocidad });
                cmd.Parameters.Add(new SqlParameter("@Heading", System.Data.SqlDbType.Float, 8) { Value = heading });
                cmd.Parameters.Add(new SqlParameter("@Altitud", System.Data.SqlDbType.Float, 8) { Value = altitud });
                cmd.Parameters.Add(new SqlParameter("@Fix", System.Data.SqlDbType.TinyInt, 1) { Value = fix });
                cmd.Parameters.Add(new SqlParameter("@Tipo", System.Data.SqlDbType.Char, 1) { Value = tipoMensaje });

                await conn.OpenAsync().ConfigureAwait(false);
                await cmd.ExecuteNonQueryAsync().ConfigureAwait(false);

            }, _logger, nameof(InsHistoricoMensajesAsync));
        }
        public async Task UpdVoltagesAsync(int ClienteId, short CajaId, double PwrVolt, double BckVolt)
        {
            await ExceptionHandler.HandleAsync(async () =>
            {
                using var conn = new SqlConnection(_connectionString);

                using var cmd = new SqlCommand("spUpdVoltages", conn)
                {
                    CommandType = System.Data.CommandType.StoredProcedure
                };

                cmd.Parameters.Add(new SqlParameter("@ClienteID", System.Data.SqlDbType.Int, 4) { Value = ClienteId });
                cmd.Parameters.Add(new SqlParameter("@CajaID", System.Data.SqlDbType.SmallInt, 2) { Value = CajaId });
                cmd.Parameters.Add(new SqlParameter("@PwrVolt", System.Data.SqlDbType.Float, 8) { Value = PwrVolt });
                cmd.Parameters.Add(new SqlParameter("@BckVolt", System.Data.SqlDbType.Float, 8) { Value = BckVolt });

                await conn.OpenAsync().ConfigureAwait(false);
                await cmd.ExecuteNonQueryAsync().ConfigureAwait(false);

            }, _logger, nameof(InsHistoricoMensajesAsync));
        }
        public async Task UpdFlagsAsync(int ClienteId, int CajaId, bool isPoll, bool isIO)
        {
            await ExceptionHandler.HandleAsync(async () =>
            {
                using var conn = new SqlConnection(_connectionString);
                using var cmd = new SqlCommand("spUpdFlags", conn)
                {
                    CommandType = System.Data.CommandType.StoredProcedure
                };
                cmd.Parameters.Add(new SqlParameter("@ClienteId", System.Data.SqlDbType.Int, 4) { Value = ClienteId });
                cmd.Parameters.Add(new SqlParameter("@CajaId", System.Data.SqlDbType.SmallInt, 2) { Value = CajaId });
                cmd.Parameters.Add(new SqlParameter("@IsPoll", System.Data.SqlDbType.Bit, 1) { Value = isPoll });
                cmd.Parameters.Add(new SqlParameter("@IsIO", System.Data.SqlDbType.Bit, 1) { Value = isIO });

                await conn.OpenAsync().ConfigureAwait(false);
                await cmd.ExecuteNonQueryAsync().ConfigureAwait(false);

            }, _logger, nameof(InsHistoricoMensajesAsync));
        }
        public async Task<byte> ProcessFlightValidationsAsync(int ClienteId, short CajaId, double Latitud, double Longitud, double Speed, double Altitud)
        {
            await ExceptionHandler.HandleAsync(async () =>
            {
                using var conn = new SqlConnection(_connectionString);
                using var cmd = new SqlCommand("spProcessFlight", conn)
                {
                    CommandType = System.Data.CommandType.StoredProcedure
                };
                cmd.Parameters.Add(new SqlParameter("@ClienteID", System.Data.SqlDbType.Int, 4) { Value = ClienteId });
                cmd.Parameters.Add(new SqlParameter("@CajaID", System.Data.SqlDbType.SmallInt, 2) { Value = CajaId });
                cmd.Parameters.Add(new SqlParameter("@Latitud", System.Data.SqlDbType.Float, 8) { Value = Latitud });
                cmd.Parameters.Add(new SqlParameter("@Longitud", System.Data.SqlDbType.Float, 8) { Value = Longitud });
                cmd.Parameters.Add(new SqlParameter("@Velocidad", System.Data.SqlDbType.Float, 8) { Value = Speed });
                cmd.Parameters.Add(new SqlParameter("@Altitud", System.Data.SqlDbType.Float, 8) { Value = Altitud });
                await conn.OpenAsync();
                using (SqlDataReader reader = cmd.ExecuteReader())
                {
                    if (reader.Read())
                    {
                        FlightState = Convert.ToByte(reader.GetInt16(reader.GetOrdinal("Event")));
                        _logger.LogWarning("ClienteId: " + ClienteId + " CajaId: " + CajaId + " FlightState:  " + FlightState);
                    }
                }
            }, _logger, nameof(ProcessFlightValidationsAsync));
            return FlightState;
        }
        public async Task UpdGPSDataAsync(int ClienteID, short CajaID, double Speed, double Course, double Altitud)
        {
            await ExceptionHandler.HandleAsync(async () =>
            {
                using var conn = new SqlConnection(_connectionString);
                using var cmd = new SqlCommand("spUpdGPSData", conn)
                {
                    CommandType = System.Data.CommandType.StoredProcedure
                };
                cmd.Parameters.Add(new SqlParameter("@ClienteID", System.Data.SqlDbType.Int, 4) { Value = clienteId });
                cmd.Parameters.Add(new SqlParameter("@CajaID", System.Data.SqlDbType.SmallInt, 2) { Value = cajaId });
                cmd.Parameters.Add(new SqlParameter("@Speed", System.Data.SqlDbType.Float, 8) { Value = Speed });
                cmd.Parameters.Add(new SqlParameter("@Course", System.Data.SqlDbType.Float, 8) { Value = Course });
                cmd.Parameters.Add(new SqlParameter("@Altituds", System.Data.SqlDbType.Float, 8) { Value = Altitud });
                await conn.OpenAsync().ConfigureAwait(false);
                await cmd.ExecuteNonQueryAsync().ConfigureAwait(false);

            }, _logger, nameof(UpdGPSDataAsync));
        }
        public async Task<bool> EsClienteAereoAsync(int ClienteId)
        {
            await ExceptionHandler.HandleAsync(async () =>
            {
                using var conn = new SqlConnection(_connectionString);
                using (SqlCommand cmd = new SqlCommand("spGetTipoCliente", conn))
                {
                    cmd.CommandType = System.Data.CommandType.StoredProcedure;
                    cmd.Parameters.Add(new SqlParameter("@ClienteId", System.Data.SqlDbType.Int, 4) { Value = ClienteId });
                    await conn.OpenAsync();

                    using (SqlDataReader reader = cmd.ExecuteReader())
                    {
                        if (reader.Read())
                        {
                            resEsClienteAereo = reader.GetInt16(reader.GetOrdinal("TipoCliente")) == 2;
                        }
                    }
                }
            }, _logger, nameof(EsClienteAereoAsync));
            return resEsClienteAereo;
        }
        public string ObtenerConnectionString(int ModeloId) 
        {
            string resultado = "";
            if (ModeloId != 12)
            {
                resultado = _configuration.GetConnectionString("VoyagerCS");
            }
            else
            {
                resultado = _configuration.GetConnectionString("BDINMOSAT");
            }
            return resultado;
        }
        #endregion

        #region metodos sincronicos
        public byte GetInputBackStates(int ClienteId, short CajaId)
        {
            try
            {
                using var conn = new SqlConnection(_connectionString);

                using (SqlCommand cmd = new SqlCommand("spGetInputBackStates", conn))
                {
                    cmd.CommandType = System.Data.CommandType.StoredProcedure;
                    cmd.Parameters.Add(new SqlParameter("@ClienteId", System.Data.SqlDbType.Int, 4) { Value = ClienteId });
                    cmd.Parameters.Add(new SqlParameter("@CajaId", System.Data.SqlDbType.SmallInt, 2) { Value = CajaId });
                    conn.OpenAsync();

                    using (SqlDataReader reader = cmd.ExecuteReader())
                    {
                        if (reader.Read())
                        {
                            IOStates = reader.GetByte(reader.GetOrdinal("IOStates"));
                        }
                    }
                }
                return IOStates;
            }
            catch (SqlException sqlEx)
            {
                Console.Error.WriteLine($"Error SQL: {sqlEx.Message}");
                throw;
            }
        }
        public void UpdVoltages(int ClienteID, short CajaID, double PwrVolt, double BckVolt)
        {
            try
            {
                using var conn = new SqlConnection(_connectionString);

                using var cmd = new SqlCommand("spUpdVoltages", conn)
                {
                    CommandType = System.Data.CommandType.StoredProcedure
                };

                cmd.Parameters.Add(new SqlParameter("@ClienteID", System.Data.SqlDbType.Int, 4) { Value = ClienteID });
                cmd.Parameters.Add(new SqlParameter("@CajaID", System.Data.SqlDbType.SmallInt, 2) { Value = CajaID });
                cmd.Parameters.Add(new SqlParameter("@PwrVolt", System.Data.SqlDbType.Float, 8) { Value = PwrVolt });
                cmd.Parameters.Add(new SqlParameter("@BckVolt", System.Data.SqlDbType.Float, 8) { Value = BckVolt });

                conn.OpenAsync().ConfigureAwait(false);
                cmd.ExecuteNonQueryAsync().ConfigureAwait(false);
            }
            catch (SqlException sqlEx)
            {
                // Manejo especializado de errores SQL
                Console.Error.WriteLine($"Error SQL: {sqlEx.Message}");
                throw;
            }
        }
        public void SaveInputStates(int ClienteId, short CajaId, byte IOStatess)
        {
            
                try
                {
                    using var conn = new SqlConnection(_connectionString);

                    using var cmd = new SqlCommand("spSaveInputStates", conn)
                    {
                        CommandType = System.Data.CommandType.StoredProcedure
                    };

                    cmd.Parameters.Add(new SqlParameter("@ClienteId", System.Data.SqlDbType.Int, 4) { Value = ClienteId });
                    cmd.Parameters.Add(new SqlParameter("@CajaId", System.Data.SqlDbType.SmallInt, 2) { Value = CajaId });
                    cmd.Parameters.Add(new SqlParameter("@IOStates", System.Data.SqlDbType.TinyInt, 1) { Value = IOStates });

                    conn.OpenAsync().ConfigureAwait(false);
                    cmd.ExecuteNonQueryAsync().ConfigureAwait(false);
                }
                catch (SqlException sqlEx)
                {
                    // Manejo especializado de errores SQL
                    Console.Error.WriteLine($"Error SQL: {sqlEx.Message}");
                    throw;
                }
        }
        public string GetIMEI(int ClienteId, short CajaId)
        {
            try
            {
                using var conn = new SqlConnection(_connectionString);
                using (SqlCommand cmd = new SqlCommand("GetIMEIbyCaja", conn))
                {
                    cmd.CommandType = System.Data.CommandType.StoredProcedure;
                    cmd.Parameters.Add(new SqlParameter("@ClienteID", System.Data.SqlDbType.Int, 4) { Value = ClienteId });
                    cmd.Parameters.Add(new SqlParameter("@CajaID", System.Data.SqlDbType.SmallInt, 2) { Value = CajaId });
                    conn.OpenAsync();

                    using (SqlDataReader reader = cmd.ExecuteReader())
                    {
                        if (reader.Read())
                        {
                            resultIMEI = reader.GetString(reader.GetOrdinal("IMEI"));
                        }
                    }
                }
                return resultIMEI;
            }
            catch (SqlException sqlEx)
            {
                // Manejo especializado de errores SQL
                Console.Error.WriteLine($"Error SQL: {sqlEx.Message}");
                throw;
            }
        }
        public void UpdFlags(int ClienteId, int CajaId, bool isPoll, bool isIO)
        {
            try
            {
                using var conn = new SqlConnection(_connectionString);

                using var cmd = new SqlCommand("spUpdFlags", conn)
                {
                    CommandType = System.Data.CommandType.StoredProcedure
                };

                cmd.Parameters.Add(new SqlParameter("@ClienteId", System.Data.SqlDbType.Int, 4) { Value = ClienteId });
                cmd.Parameters.Add(new SqlParameter("@CajaId", System.Data.SqlDbType.SmallInt, 2) { Value = CajaId });
                cmd.Parameters.Add(new SqlParameter("@IsPoll", System.Data.SqlDbType.Bit, 1) { Value = isPoll });
                cmd.Parameters.Add(new SqlParameter("@IsIO", System.Data.SqlDbType.Bit, 1) { Value = isIO });

                conn.OpenAsync().ConfigureAwait(false);
                cmd.ExecuteNonQueryAsync().ConfigureAwait(false);
            }
            catch (SqlException sqlEx)
            {
                // Manejo especializado de errores SQL
                Console.Error.WriteLine($"Error SQL: {sqlEx.Message}");
                throw;
            }
        }
        public bool EsClienteAereo(int ClienteId)
        {
            try
            {
                using var conn = new SqlConnection(_connectionString);
                using (SqlCommand cmd = new SqlCommand("spGetTipoCliente", conn))
                {
                    cmd.CommandType = System.Data.CommandType.StoredProcedure;
                    cmd.Parameters.Add(new SqlParameter("@ClienteId", System.Data.SqlDbType.Int, 4) { Value = ClienteId });
                    conn.OpenAsync();

                    using (SqlDataReader reader = cmd.ExecuteReader())
                    {
                        if (reader.Read())
                        {
                            resEsClienteAereo = reader.GetInt16(reader.GetOrdinal("TipoCliente")) == 2;
                        }
                    }
                }
                return resEsClienteAereo;
            }
            catch (SqlException sqlEx)
            {
                // Manejo especializado de errores SQL
                Console.Error.WriteLine($"Error al validar si el cliente es aereo: {sqlEx.Message}");
                throw;
            }
        }
        public byte ProcessFlightValidations(int ClienteId, short CajaId, double Latitud, double Longitud, double Speed, double Altitud)
        {
            try
            {
                using var conn = new SqlConnection(_connectionString);

                using var cmd = new SqlCommand("spProcessFlight", conn)
                {
                    CommandType = System.Data.CommandType.StoredProcedure
                };

                cmd.Parameters.Add(new SqlParameter("@ClienteID", System.Data.SqlDbType.Int, 4) { Value = ClienteId });
                cmd.Parameters.Add(new SqlParameter("@CajaID", System.Data.SqlDbType.SmallInt, 2) { Value = CajaId });
                cmd.Parameters.Add(new SqlParameter("@Latitud", System.Data.SqlDbType.Float, 8) { Value = Latitud });
                cmd.Parameters.Add(new SqlParameter("@Longitud", System.Data.SqlDbType.Float, 8) { Value = Longitud });
                cmd.Parameters.Add(new SqlParameter("@Velocidad", System.Data.SqlDbType.Float, 8) { Value = Speed });
                cmd.Parameters.Add(new SqlParameter("@Altitud", System.Data.SqlDbType.Float, 8) { Value = Altitud });

                conn.OpenAsync();
                using (SqlDataReader reader = cmd.ExecuteReader())
                {
                    if (reader.Read())
                    {
                        FlightState = Convert.ToByte(reader.GetInt16(reader.GetOrdinal("Event")));
                        Trace.WriteLine("ClienteId: " + ClienteId + " CajaId: " + CajaId + " FlightState:  " + FlightState);
                    }
                }
            }
            catch (SqlException sqlEx)
            {
                // Manejo especializado de errores SQL
                Console.Error.WriteLine($"Error al actualizar ProcessFlightValidations\r\n: {sqlEx.Message}");
                throw;
            }
            return FlightState;
        }
        public void UpdGPSData(int ClienteID, short CajaID, double Speed, double Course, double Altitud)
        {
                try
                {
                    using var conn = new SqlConnection(_connectionString);

                    using var cmd = new SqlCommand("spUpdGPSData", conn)
                    {
                        CommandType = System.Data.CommandType.StoredProcedure
                    };

                    cmd.Parameters.Add(new SqlParameter("@ClienteID", System.Data.SqlDbType.Int, 4) { Value = clienteId });
                    cmd.Parameters.Add(new SqlParameter("@CajaID", System.Data.SqlDbType.SmallInt, 2) { Value = cajaId });
                    cmd.Parameters.Add(new SqlParameter("@Speed", System.Data.SqlDbType.Float, 8) { Value = Speed });
                    cmd.Parameters.Add(new SqlParameter("@Course", System.Data.SqlDbType.Float, 8) { Value = Course });
                    cmd.Parameters.Add(new SqlParameter("@Altituds", System.Data.SqlDbType.Float, 8) { Value = Altitud });

                    conn.OpenAsync().ConfigureAwait(false);
                    cmd.ExecuteNonQueryAsync().ConfigureAwait(false);
                }
                catch (SqlException sqlEx)
                {
                    Console.Error.WriteLine($"Error al actualizar ProcessFlightValidations\r\n: {sqlEx.Message}");
                    _logger.LogError($"ocurrio un error al actualizar ProcessFlightValidations\r\n: {sqlEx.Message}");
                    throw;
                }
        }
        public void UpdMsgCount(int DistId, int Count)
        {
            try
            {
                using var conn = new SqlConnection(_connectionString);

                using var cmd = new SqlCommand("spUpdMessageCount", conn)
                {
                    CommandType = System.Data.CommandType.StoredProcedure
                };
                cmd.Parameters.Add(new SqlParameter("@DistribuidorId", System.Data.SqlDbType.Int, 4) { Value = DistId });
                cmd.Parameters.Add(new SqlParameter("@CajaID", System.Data.SqlDbType.Int, 4) { Value = Count });
                conn.OpenAsync().ConfigureAwait(false);
                cmd.ExecuteNonQueryAsync().ConfigureAwait(false);
            }
            catch (SqlException sqlEx)
            {
                Console.Error.WriteLine($"Error al actualizar ProcessFlightValidations\r\n: {sqlEx.Message}");
                _logger.LogError($"ocurrio un error al actualizar UpdMsgCount\r\n: {sqlEx.Message}");
                throw;
            }
        }
        public string GetEconomico(int ClienteId, short CajaId)
        {
            try
            {
                using var conn = new SqlConnection(_connectionString);
                using (SqlCommand cmd = new SqlCommand("spGetIDTerminal", conn))
                {
                    cmd.CommandType = System.Data.CommandType.StoredProcedure;
                    cmd.Parameters.Add(new SqlParameter("@CajaNegraId", System.Data.SqlDbType.SmallInt, 2) { Value = CajaId });
                    cmd.Parameters.Add(new SqlParameter("@ClienteId", System.Data.SqlDbType.Int, 4) { Value = ClienteId });
                    conn.OpenAsync();

                    using (SqlDataReader reader = cmd.ExecuteReader())
                    {
                        if (reader.Read())
                        {
                            NoEco = reader.GetString(reader.GetOrdinal("spGetIDTerminal"));
                        }
                    }
                }
                return resultIMEI;
            }
            catch (SqlException sqlEx)
            {
                // Manejo especializado de errores SQL
                Console.Error.WriteLine($"Error al obtener información spGetIDTerminal\r\n:s {sqlEx.Message}");
                _logger.LogError($"ocurrio un error al ejecutar el metodo GetEconomico en el repositorio\r\n: {sqlEx.Message}");
                throw;
            }
        }
        public int GetMarcaGsmId(int clienteID, short cajaID)
        {
            try
            {
                using var conn = new SqlConnection(_connectionString);

                using (SqlCommand cmd = new SqlCommand("spSelMarcaGsmId", conn))
                {
                    cmd.CommandType = System.Data.CommandType.StoredProcedure;
                    cmd.Parameters.Add(new SqlParameter("@ClienteId", System.Data.SqlDbType.Int, 4) { Value = clienteID });
                    cmd.Parameters.Add(new SqlParameter("@CajaId", System.Data.SqlDbType.SmallInt, 2) { Value = cajaID });
                    conn.OpenAsync();

                    using (SqlDataReader reader = cmd.ExecuteReader())
                    {
                        if (reader.Read())
                        {
                            MarcaGsmId = (int)reader.GetInt32(reader.GetOrdinal("MarcaGSMId"));
                        }
                    }
                }
                return MarcaGsmId;
            }
            catch (SqlException sqlEx)
            {
                // Manejo especializado de errores SQL
                Console.Error.WriteLine($"Error SQL: {sqlEx.Message}");
                throw;
            }
        }
        public int GetModeloGsmId(int ClienteID, short CajaID)
            {
                try
                {
                    using var conn = new SqlConnection(_connectionString);

                    using (SqlCommand cmd = new SqlCommand("spSelModeloGsmId", conn))
                    {
                        cmd.CommandType = System.Data.CommandType.StoredProcedure;
                        cmd.Parameters.Add(new SqlParameter("@ClienteID", System.Data.SqlDbType.Int, 4) { Value = ClienteID });
                        cmd.Parameters.Add(new SqlParameter("@CajaID", System.Data.SqlDbType.SmallInt, 2) { Value = CajaID });
                        conn.Open();

                        using (SqlDataReader reader = cmd.ExecuteReader())
                        {
                            if (reader.Read())
                            {
                                ModeloGsmId = (int)reader.GetInt32(reader.GetOrdinal("ModeloGsmId"));
                            }
                        }
                    }
                    return ModeloGsmId;
                }
                catch (SqlException sqlEx)
                {
                    // Manejo especializado de errores SQL
                    Console.Error.WriteLine($"Error SQL: {sqlEx.Message}");
                    throw;
                }
            }
        public ClienteCajaFromIMEI GetClienteCajaFromIMEI(string IMEI)
        {
            var resultado = new ClienteCajaFromIMEI();
            try
            {
                using var conn = new SqlConnection(_connectionString);

                using (SqlCommand cmd = new SqlCommand("GetCajabyIMEI", conn))
                {
                    cmd.CommandType = System.Data.CommandType.StoredProcedure;
                    cmd.Parameters.Add(new SqlParameter("@IMEI", System.Data.SqlDbType.VarChar, 50) { Value = IMEI });
                    conn.OpenAsync();

                    using (SqlDataReader reader = cmd.ExecuteReader())
                    {
                        if (reader.Read())
                        {
                            resultado = new ClienteCajaFromIMEI
                            {
                                cajaID = (short)reader.GetInt16(reader.GetOrdinal("CajaId")),
                                clienteID = (int)reader.GetInt32(reader.GetOrdinal("ClienteId"))
                            };
                        }
                    }
                }
            }
            catch (SqlException sqlEx)
            {
                Console.Error.WriteLine($"Error SQL: {sqlEx.Message}");
                throw;
            }
            return resultado;
        }
        #endregion
    }
}
