using System.Buffers.Binary;
using System.Runtime.InteropServices;
using Microsoft.Win32;

namespace CanSignalBridge;

internal sealed record CanFrame(uint Id, bool Extended, byte[] Bytes);

internal interface ICanInput : IDisposable
{
    CanFrame Read();
}

internal sealed unsafe class PcanInput : ICanInput
{
    private const byte ListenOnly = 0x08;
    private const uint ReceiveEmpty = 0x20;
    private readonly ushort handle;

    public PcanInput(int channel, uint rate)
    {
        if (channel is < 1 or > 16) throw new ArgumentOutOfRangeException(nameof(channel));
        handle = (ushort)(channel <= 8 ? 0x50 + channel : 0x500 + channel);
        var baud = rate switch
        {
            125000 => (ushort)0x031C, 250000 => (ushort)0x011C,
            500000 => (ushort)0x001C, 1000000 => (ushort)0x0014,
            _ => throw new ArgumentOutOfRangeException(nameof(rate))
        };
        uint enabled = 1;
        Check(CAN_SetValue(handle, ListenOnly, &enabled, sizeof(uint)), "preset hardware listen-only");
        Check(CAN_Initialize(handle, baud, 0, 0, 0), "initialise PCAN-USB");
        try
        {
            enabled = 0;
            Check(CAN_GetValue(handle, ListenOnly, &enabled, sizeof(uint)), "verify hardware listen-only");
            if (enabled != 1) throw new IOException("PCAN did not confirm hardware listen-only mode.");
        }
        catch { Dispose(); throw; }
    }

    public CanFrame Read()
    {
        var status = CAN_Read(handle, out var frame, 0);
        if (status == ReceiveEmpty) return null;
        Check(status, "read PCAN frame");
        if ((frame.Flags & ~2) != 0 || frame.Length > 8) return null;
        return new CanFrame(frame.Id, (frame.Flags & 2) != 0, new ReadOnlySpan<byte>(frame.Data, frame.Length).ToArray());
    }

    public void Dispose() => CAN_Uninitialize(handle);

    private static void Check(uint result, string action)
    {
        if (result != 0) throw new IOException($"Could not {action}. PCAN status 0x{result:X}.");
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct Frame { public uint Id; public byte Flags, Length; public fixed byte Data[8]; }

    [DllImport("PCANBasic.dll")] private static extern uint CAN_Initialize(ushort channel, ushort baud, byte type, uint port, ushort interrupt);
    [DllImport("PCANBasic.dll")] private static extern uint CAN_Uninitialize(ushort channel);
    [DllImport("PCANBasic.dll")] private static extern uint CAN_SetValue(ushort channel, byte parameter, uint* value, uint length);
    [DllImport("PCANBasic.dll")] private static extern uint CAN_GetValue(ushort channel, byte parameter, uint* value, uint length);
    [DllImport("PCANBasic.dll")] private static extern uint CAN_Read(ushort channel, out Frame frame, nint timestamp);
}

internal sealed unsafe class ScanmatikInput : ICanInput
{
    private const uint Can = 5, BothIdWidths = 0x800, ExtendedId = 0x100;
    private readonly nint library;
    private readonly Close close;
    private readonly Disconnect disconnect;
    private readonly ReadMessages read;
    private uint device;
    private uint channel;
    private bool opened, connected;
    private bool disposed;

    public ScanmatikInput(string path, uint rate)
    {
        if (string.IsNullOrWhiteSpace(path)) throw new InvalidOperationException("Select the installed Scanmatik J2534 DLL.");
        library = NativeLibrary.Load(path);
        try
        {
            close = Export<Close>("PassThruClose");
            disconnect = Export<Disconnect>("PassThruDisconnect");
            read = Export<ReadMessages>("PassThruReadMsgs");
            Check(Export<Open>("PassThruOpen")(0, out device), "open Scanmatik");
            opened = true;
            Check(Export<Connect>("PassThruConnect")(device, Can, BothIdWidths, rate, out channel), "connect raw CAN");
            connected = true;
            var filter = Export<Filter>("PassThruStartMsgFilter");
            AddFilter(filter, 0);
            AddFilter(filter, ExtendedId);
        }
        catch { Dispose(); throw; }
    }

    public static string RegisteredDriver()
    {
        using var registry = RegistryKey.OpenBaseKey(RegistryHive.LocalMachine, Environment.Is64BitProcess ? RegistryView.Registry64 : RegistryView.Registry32);
        using var drivers = registry.OpenSubKey(@"SOFTWARE\PassThruSupport.04.04");
        foreach (var index in drivers?.GetSubKeyNames() ?? [])
        {
            using var entry = drivers.OpenSubKey(index);
            var name = entry?.GetValue("Name") as string ?? index;
            if (name.Contains("Scanmatik", StringComparison.OrdinalIgnoreCase)
                && entry?.GetValue("FunctionLibrary") is string path && File.Exists(path)) return path;
        }
        return "";
    }

    private void AddFilter(Filter filter, uint flags)
    {
        NativeMessage mask = default, pattern = default;
        mask.Protocol = pattern.Protocol = Can;
        mask.Flags = pattern.Flags = flags;
        mask.Size = pattern.Size = 4;
        Check(filter(channel, 1, &mask, &pattern, null, out _), "install CAN pass filter");
    }

    public CanFrame Read()
    {
        NativeMessage message = default;
        uint count = 1;
        var status = read(channel, &message, ref count, 50);
        if (status is 0x09 or 0x10 || (status == 0 && count == 0)) return null;
        Check(status, "read CAN frame");
        // Ignore status notifications and transmit indications returned by the driver.
        if (message.Protocol != Can || message.Size is < 4 or > 12 || (message.Status & ~ExtendedId) != 0) return null;
        var data = new ReadOnlySpan<byte>(message.Data, (int)message.Size);
        return new CanFrame(BinaryPrimitives.ReadUInt32BigEndian(data), (message.Status & ExtendedId) != 0, data[4..].ToArray());
    }

    public void Dispose()
    {
        if (disposed) return;
        disposed = true;
        if (connected) disconnect(channel);
        if (opened) close(device);
        NativeLibrary.Free(library);
    }

    private T Export<T>(string name) where T : Delegate => Marshal.GetDelegateForFunctionPointer<T>(NativeLibrary.GetExport(library, name));
    private static void Check(int status, string action)
    {
        if (status != 0) throw new IOException($"Could not {action}. J2534 status 0x{status:X}.");
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct NativeMessage { public uint Protocol, Status, Flags, Timestamp, Size, Extra; public fixed byte Data[4128]; }

    [UnmanagedFunctionPointer(CallingConvention.StdCall)] private delegate int Open(nint name, out uint device);
    [UnmanagedFunctionPointer(CallingConvention.StdCall)] private delegate int Close(uint device);
    [UnmanagedFunctionPointer(CallingConvention.StdCall)] private delegate int Connect(uint device, uint protocol, uint flags, uint rate, out uint channel);
    [UnmanagedFunctionPointer(CallingConvention.StdCall)] private delegate int Disconnect(uint channel);
    [UnmanagedFunctionPointer(CallingConvention.StdCall)] private delegate int ReadMessages(uint channel, NativeMessage* data, ref uint count, uint timeout);
    [UnmanagedFunctionPointer(CallingConvention.StdCall)] private delegate int Filter(uint channel, uint type, NativeMessage* mask,
        NativeMessage* pattern, NativeMessage* flowControl, out uint filter);
}
