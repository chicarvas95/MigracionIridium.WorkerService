using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading.Tasks;

namespace Inmosat.MigracionIridium.WorkerService.Structus
{
    public class Structs_Report
    {
        [StructLayout(LayoutKind.Sequential, Pack = 1)]
        public struct RE_GPS_REPORT
        {
            private int latitud;
            private int longitud;
            private byte speedHeading;
            const double gpsDiv = 1000000.0;
            public double Latitud
            {
                get
                {
                    return latitud / gpsDiv;
                }
            }
            public double Longitud
            {
                get
                {
                    return longitud / gpsDiv;
                }
            }
            public byte Speed
            {
                get
                {
                    return (byte)((speedHeading >> 4) * 10);
                }
            }
            public ushort Heading
            {
                get
                {
                    return (ushort)((speedHeading & 0x0F) * 22);
                }
            }
        }
    }
}
