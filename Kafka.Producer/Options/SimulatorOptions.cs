using System;
using System.Collections.Generic;
using System.Text;

namespace DriverSimulator.Options
{
    public sealed class SimulatorOptions
    {
        public const string Section = "Simulator";
        public double TimeScale { get; init; } = 1;
        public int IgnorePercent { get; init; } = 15;
        public int AcceptPercent { get; init; } = 65;
    }
}
