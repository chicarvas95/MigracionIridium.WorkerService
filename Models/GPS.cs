using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Inmosat.MigracionIridium.WorkerService.Models
{
    public class GPS
    {
        public double latitud { get; set; }
        public double longitud { get; set; }
        public double velocidad { get; set; }
        public double heading { get; set; }
        public double altitud { get; set; }
        public DateTime fechautc { get; set; }
        public byte fix { get; set; }
        public byte satview { get; set; }
        public byte glonass { get; set; }
        public byte beidou { get; set; }
        public byte pdop { get; set; }
        public byte hdop { get; set; }
        public byte vdop { get; set; }
        public byte rssi { get; set; }

    }
}
