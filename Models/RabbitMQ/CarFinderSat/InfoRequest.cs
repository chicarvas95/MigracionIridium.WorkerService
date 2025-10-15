using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Inmosat.MigracionIridium.WorkerService.Models.RabbitMQ.CarFinderSat
{
    public class InfoRequest
    {
        public string IMEI { get; set; }
        public int ModeloId { get; set; }
        public List<BitMap> BitMap { get; set; }
    }
}
