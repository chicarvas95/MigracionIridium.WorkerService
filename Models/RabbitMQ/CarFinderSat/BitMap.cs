using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Inmosat.MigracionIridium.WorkerService.Models.RabbitMQ.CarFinderSat
{
    public class BitMap
    {
        public DateTime EnochDate { get; set; }
        public float Latitude { get; set; }
        public float Longitude { get; set; }
        public float Speed { get; set; }
        public float Altitude { get; set; }
        public float Heading { get; set; }
        public byte GpsFix { get; set; }
        public int GpsSatsView { get; set; }
        public bool HaveSerialDevice { get; set; }
        public string ValueSerialDevice { get; set; } = string.Empty;
        public IOs IOs { get; set; } = new IOs();

    }
}
