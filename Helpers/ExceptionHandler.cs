using Inmosat.MigracionIridium.WorkerService.Exceptions;
using Microsoft.Data.SqlClient;
using System.Data.Common;
using System.Net.Sockets;

namespace Inmosat.MigracionIridium.WorkerService.Helpers
{
    public static class ExceptionHandler
    {

        public static async Task HandleAsync(Func<Task> action, ILogger logger, string context = "")
        {
			try
			{
				await action();
			}
			catch (ValidationException ex)
			{
				logger.LogWarning(ex, $"[Validación] Error en  {context}: {ex.Message}");
			}
			catch (CustomBusinessException eCBE)
			{
				logger.LogError(eCBE, $"[Negocio] Excepción no controlada en {context} : {eCBE.Message}");
			}
			catch (SqlException Sqlex)
			{
				logger.LogError(Sqlex, $"[SQL Error] {context} : {Sqlex.Message} (Código: {Sqlex.Number})");
			}
			catch (DbException Dbex)
			{
				logger.LogError(Dbex, $"[BD Error] {context}: {Dbex.Message} (Origen: {Dbex.Source})");
			}
			catch (InvalidOperationException Ioex)
			{
				logger.LogError(Ioex, $"[Operación inválida] {context}: {Ioex.Message}");
			}
			catch (SocketException Sockex)
			{
				logger.LogError(Sockex, $"[Socket Error] {context}: {Sockex.Message} (Código: {Sockex.SocketErrorCode} )");
			}
			catch (HttpRequestException Httpex) 
			{
				logger.LogError(Httpex, $"[Http Error] {context} : {Httpex.Message}");
			}
			catch (Exception ex)
			{
				logger.LogError(ex, $"[Error general] {context}: {ex.Message}");
			}
        }

		public static void Handle(Action action, ILogger logger, string context = "")
		{
			try
			{
				action();
			}
            catch (ValidationException ex)
            {
                logger.LogWarning(ex, $"[Validación] Error en  {context}: {ex.Message}");
            }
            catch (CustomBusinessException eCBE)
            {
                logger.LogError(eCBE, $"[Negocio] Excepción no controlada en {context} : {eCBE.Message}");
            }
            catch (SqlException Sqlex)
            {
                logger.LogError(Sqlex, $"[SQL Error] {context} : {Sqlex.Message} (Código: {Sqlex.Number})");
            }
            catch (DbException Dbex)
            {
                logger.LogError(Dbex, $"[BD Error] {context}: {Dbex.Message} (Origen: {Dbex.Source})");
            }
            catch (InvalidOperationException Ioex)
            {
                logger.LogError(Ioex, $"[Operación inválida] {context}: {Ioex.Message}");
            }
            catch (SocketException Sockex)
            {
                logger.LogError(Sockex, $"[Socket Error] {context}: {Sockex.Message} (Código: {Sockex.SocketErrorCode} )");
            }
            catch (HttpRequestException Httpex)
            {
                logger.LogError(Httpex, $"[Http Error] {context} : {Httpex.Message}");
            }
            catch (Exception ex)
            {
                logger.LogError(ex, $"[Error general] {context}: {ex.Message}");
            }
        }
		
    }
}
