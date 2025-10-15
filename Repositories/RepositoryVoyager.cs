using Inmosat.MigracionIridium.WorkerService.Helpers;
using Inmosat.MigracionIridium.WorkerService.Models.ResultadoMetodos;
using Inmosat.MigracionIridium.WorkerService.Repositories.Interfaces;
using Microsoft.Data.SqlClient;
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Net.NetworkInformation;
using System.Text;
using System.Threading.Tasks;

namespace Inmosat.MigracionIridium.WorkerService.Repositories
{
    public class RepositoryVoyager : IRepositoryVoyager
    {
        private readonly ILogger<RepositoryVoyager> _logger;
        private readonly string _connectionString;
        private int ModeloGsmId, MarcaGsmId = 0;
        private byte IOStates, FlightState = 0;
        private bool resEsClienteAereo;

        public RepositoryVoyager(IConfiguration configuration, ILogger<RepositoryVoyager> logger)
        {
            _connectionString = configuration.GetConnectionString("VoyagerCS");
            _logger = logger;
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
                Console.Error.WriteLine($"Error SQL: {sqlEx.Message}");
                throw;
            }
        }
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
                cmd.Parameters.Add(new SqlParameter("@ClienteID", System.Data.SqlDbType.Int, 4) { Value = ClienteID });
                cmd.Parameters.Add(new SqlParameter("@CajaID", System.Data.SqlDbType.SmallInt, 2) { Value = CajaID });
                cmd.Parameters.Add(new SqlParameter("@Speed", System.Data.SqlDbType.Float, 8) { Value = Speed });
                cmd.Parameters.Add(new SqlParameter("@Course", System.Data.SqlDbType.Float, 8) { Value = Course });
                cmd.Parameters.Add(new SqlParameter("@Altituds", System.Data.SqlDbType.Float, 8) { Value = Altitud });

                conn.Open();
                cmd.ExecuteNonQuery();
            }
            catch (SqlException sqlEx)
            {
                //Console.Error.WriteLine($"Error al actualizar ProcessFlightValidations\r\n: {sqlEx.Message}");
                //_logger.LogError($"ocurrio un error al actualizar ProcessFlightValidations\r\n: {sqlEx.Message}");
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
                conn.Open();
                cmd.ExecuteNonQuery();
            }
            catch (SqlException sqlEx)
            {
                // Manejo especializado de errores SQL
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

                conn.Open();
                cmd.ExecuteNonQuery();
            }
            catch (SqlException sqlEx)
            {
                // Manejo especializado de errores SQL
                Console.Error.WriteLine($"Error SQL: {sqlEx.Message}");
                throw;
            }
        }
        public CheckDistClient CheckDistClient(string IMEI)
        {
            var resultado = new CheckDistClient();

          
                using var conn = new SqlConnection(_connectionString);
                using (SqlCommand cmd = new SqlCommand("spChkIFDistClient", conn))
                {
                    cmd.CommandType = System.Data.CommandType.StoredProcedure;
                    cmd.Parameters.Add(new SqlParameter("@IMEI", System.Data.SqlDbType.VarChar, 50) { Value = IMEI });
                    conn.Open();
                    using (SqlDataReader reader = cmd.ExecuteReader())
                    {
                        if (reader.Read())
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
          

            return resultado;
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
            }, _logger, nameof(CheckDistClient));
            return resultado;
        }

        public async Task<ClienteCajaFromIMEI> GetClienteCajaFromIMEIAsync(string IMEI)
        {
            var resultado = new ClienteCajaFromIMEI();

            await ExceptionHandler.HandleAsync(async () =>
            {
                using var conn = new SqlConnection(_connectionString);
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
            }, _logger, nameof(GetClienteCajaFromIMEIAsync));

            return resultado;
        }
    }
}
