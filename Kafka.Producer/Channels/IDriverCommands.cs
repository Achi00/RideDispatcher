using DriverSimulator.Routing.Commands;
using System.Diagnostics.CodeAnalysis;

namespace DriverSimulator.Channels
{
    public interface IDriverCommands
    {
        void Send(DriverCommand command);
        bool TryRead([NotNullWhen(true)] out DriverCommand? command);
    }

}
