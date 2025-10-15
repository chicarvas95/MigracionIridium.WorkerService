using System.Buffers;
using Inmosat.MigracionIridium.WorkerService.SuperSocket.Models;
using SuperSocket.ProtoBase;

namespace Inmosat.MigracionIridium.WorkerService.SuperSocket
{
    public class RawPipelineFilter : PipelineFilterBase<RawPackageInfo>
    {
        public override RawPackageInfo Filter(ref SequenceReader<byte> reader)
        {
            if (reader.Length == 0)
            {
                return null;
            }

            //Leemos todos los datos disponibles
            var data = reader.Sequence.ToArray();

            //Avanzamos hasta el final
            reader.Advance(reader.Length);

            return new RawPackageInfo(data);
        }
    }
}
