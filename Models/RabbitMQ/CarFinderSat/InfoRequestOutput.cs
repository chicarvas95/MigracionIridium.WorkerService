using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Inmosat.MigracionIridium.WorkerService.Models.RabbitMQ.CarFinderSat
{
    public class InfoRequestOutput
    {
        public int Id { get; set; } 
        public string Msg { get; set; } = string.Empty;
        public string IMEI { get; set; } = string.Empty;
    }
}
