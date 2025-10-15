using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Inmosat.MigracionIridium.WorkerService.SuperSocket.Models
{
    public class RawPackageInfo
    {
        public byte[] Data { get; }

        public RawPackageInfo(byte[] data)
        {
            Data = data;
        }

    }
}
