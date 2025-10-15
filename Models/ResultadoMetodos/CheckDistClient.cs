using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Inmosat.MigracionIridium.WorkerService.Models.ResultadoMetodos
{
    public class CheckDistClient
    {
        public int Distribuidor { get; set; }
        public string Nombre { get; set; }
        public string IPDest { get; set; }
        public int Port { get; set; }
        public int MsgCount { get; set; }
        public bool Activo { get; set; }
    }
}
