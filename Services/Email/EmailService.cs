using Inmosat.MigracionIridium.WorkerService.Models.SMTP;
using Inmosat.MigracionIridium.WorkerService.Workers;
using MailKit.Net.Smtp;
using MailKit.Security;
using Microsoft.Extensions.Options;
using MimeKit;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Net.Mail;
using System.Text;
using System.Threading.Tasks;

namespace Inmosat.MigracionIridium.WorkerService.Services.Email
{
    public class EmailService
    {
        private readonly SMTPSettings _smtp;
        private readonly ILogger<EmailService> _logger;
        private Task<bool> resEmailSended;

        public EmailService(IOptions<SMTPSettings>  smtpOptions)
        {
           _smtp = smtpOptions.Value;     
        }

        public async Task<bool> EnviarCorreoAsync(string IMEI,string PathFile, byte[] Msg)
        {
            try
            {
                var mensaje = new MimeMessage();
                mensaje.From.Add(MailboxAddress.Parse(_smtp.From));
                mensaje.To.Add(MailboxAddress.Parse(_smtp.Destinatario));
                mensaje.Priority = MessagePriority.Normal;
                mensaje.Subject = IMEI;

                var builder = new BodyBuilder
                {
                    TextBody = "Hola, adjuntamos el archivo con la información requerida, cualquier duda o aclaración, quedamos a la orden."
                };

                //mensaje.Body = new TextPart("plain") VALIDAR SI SE VA USAR.
                //{
                //};
                //CREAMOS EL ARCHIVO EN LA RUTA ESPECIFICADA Y CON EL MENSAJE INCLUIDO.
                CreateFile(PathFile, Msg);
                FileInfo info = new FileInfo(PathFile);
                if (!string.IsNullOrEmpty(PathFile) && info.Exists)
                {
                    builder.Attachments.Add(PathFile);
                }
                mensaje.Body = builder.ToMessageBody();

                using var client = new MailKit.Net.Smtp.SmtpClient();
                await client.ConnectAsync(_smtp.Host, _smtp.Port, SecureSocketOptions.StartTls);
                await client.AuthenticateAsync(_smtp.User, _smtp.Password);
                await client.SendAsync(mensaje);
                await client.DisconnectAsync(true);

                return true;
            }
            catch (Exception ex)
            {
                // Aquí puedes loguear el error si tienes ILogger disponible
                Console.WriteLine($"Error al enviar el correo: {ex.Message}");
                _logger.LogError($"Ocurrio un error en el metodo EnviarCorreoAsync: Detalle {ex.Message}");
                return false;
            }
        }
        private void CreateFile(string PathFile, byte[] Msg)
        {
            FileInfo fi = new FileInfo(PathFile);
            try
            {
                if (!Directory.Exists(@"C:\Temp"))
                {
                    Directory.CreateDirectory(@"C:\Temp");
                }
                if (fi.Exists)
                {
                    fi.Delete();
                }
                using (FileStream fs = fi.Create())
                {
                    //Byte[] txt = new UTF8Encoding(true).GetBytes(Msg);
                    fs.Write(Msg, 0, Msg.Length);
                    fs.Close();
                }
            }
            catch (Exception Ex)
            {
                _logger.LogError("Ocurrio un error al crear el archivo: " + Ex.ToString());
            }
        }
    }
}
