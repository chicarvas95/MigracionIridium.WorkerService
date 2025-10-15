using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading.Tasks;

namespace Inmosat.MigracionIridium.WorkerService.Structus
{
    public class Structs
    {
        [StructLayout(LayoutKind.Sequential, Pack = 1)]
        public struct tDateTime
        {
            public int year;
            public byte month;
            public byte day;
            public byte hour;
            public byte minute;
            public byte second;
        }

        [StructLayout(LayoutKind.Sequential, Pack = 1)]
        public struct HEADER
        {
            public byte bt_commandKey;
        }
    }
}
