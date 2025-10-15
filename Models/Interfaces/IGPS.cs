using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Inmosat.MigracionIridium.WorkerService.Models.Interfaces
{
    public interface IGPS
    {
        public double Latitud { get; set; }
        public double Longitud { get; set; }
        public double Velocidad { get; set; }
        public double Heading { get; set; }
        public double Altitud { get; set; }
        DateTime FechaUTC { get; set; }
        byte Fix { get; set; }
        byte SatView { get; set; }
        byte Glonass { get; set; }
        byte Beidou { get; set; }
        byte PDOP { get; set; }
        byte HDOP { get; set; }
        byte VDOP { get; set; }
        byte RSSI { get; set; }
    }
}
