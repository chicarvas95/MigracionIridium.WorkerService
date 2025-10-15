using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Inmosat.MigracionIridium.WorkerService.Models.TablasBD
{
    public class Equipo
    {
        public int ClienteId { get; set; }

        public int EquipoId { get; set; }

        public int ModeloId { get; set; }

        public string IP { get; set; }

        public int ClienteIdCN { get; set; }

        public short CajaId { get; set; }

        public string NumeroSerie { get; set; }

        public string IMEI { get; set; }

        public string NumeroElectronico { get; set; }

        public DateTime FechaAlta { get; set; }

        public string IMEISat { get; set; }

        public bool Activo { get; set; }
    }
}
