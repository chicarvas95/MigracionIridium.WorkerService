using Inmosat.MigracionIridium.WorkerService.Models.Interfaces;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Inmosat.MigracionIridium.WorkerService.Models
{
    public class Report : IGPS
    {
        public int ClienteId { get; set; }
        public short CajaId { get; set; }
        public uint ip { get; set; }
        public string IMEI { get; set; }
        public string MobileId { get; set; }
        public int MarcaGsmId { get; set; }
        public int ModeloGsmId { get; set; }
        public byte Cmdkey { get; set; }
        public GPS Gps { get; set; }
        public double pwrvolt { get; set; }
        public double bckvolt { get; set; }
        public string clave { get; set; }
        public string mensaje { get; set; }
        public string descripcion { get; set; }
        public byte ioindex { get; set; }
        public bool iostatus { get; set; }
        public byte modocom { get; set; }
        public double Latitud { get; set; }
        public double Longitud { get; set; }
        public double Velocidad { get; set; }
        public double Heading { get; set; }
        public double Altitud { get; set; }
        public DateTime FechaUTC { get; set; }
        public byte Fix { get; set; }
        public byte SatView { get; set; }
        public byte Glonass { get; set; }
        public byte Beidou { get; set; }
        public byte PDOP { get; set; }
        public byte HDOP { get; set; }
        public byte VDOP { get; set; }
        public byte RSSI { get; set; }
    }
}
