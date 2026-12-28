using DriverSimulator.Routing.Commands;
using System.Diagnostics.CodeAnalysis;
using System.Threading.Channels;

namespace DriverSimulator.Channels
{
    public sealed class DriverCommands : IDriverCommands
    {
        private readonly Channel<DriverCommand> _channel =
            Channel.CreateUnbounded<DriverCommand>(new UnboundedChannelOptions { SingleReader = true });

        public void Send(DriverCommand command) => _channel.Writer.TryWrite(command);

        public bool TryRead([NotNullWhen(true)] out DriverCommand? command) =>
            _channel.Reader.TryRead(out command);
    }
}
