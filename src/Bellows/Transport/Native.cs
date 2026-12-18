using System.Runtime.InteropServices;

namespace Bellows.Transport;

/// <summary>
/// libc bindings for the M4 epoll reactor engine (B5b spike). Linux-only; gated at runtime by
/// <see cref="Os.Os.IsLinux"/>. LibraryImport + DisableRuntimeMarshalling — AOT-static by
/// construction, the same pattern Anvil's own interop uses.
/// </summary>
internal static unsafe partial class Native
{
    public const int EpollCtlAdd = 1;
    public const int EpollCtlMod = 3;
    public const int EpollIn = 0x001;
    public const int EpollOut = 0x004;
    public const int EpollErr = 0x008;      // reported implicitly; included for clarity
    public const int EpollHup = 0x010;
    public const int EpollEt = 0x20000000;

    public const int SolSocket = 1;
    public const int TcpNoDelay = 1;

    public const int AF_INET = 2;
    public const int SOCK_STREAM = 1;
    public const int SOCK_NONBLOCK = 0x800;
    public const int AcceptNonBlock = 0x8000; // SOCK_NONBLOCK for accept4
    public const int Backlog = 1024;

    public const int EAGAIN = 11;
    public const int EWOULDBLOCK = EAGAIN;
    public const int EINTR = 4;

    [StructLayout(LayoutKind.Sequential, Pack = 4)]
    public struct SockAddrIn
    {
        public ushort SinFamily;
        public ushort SinPort;               // host order here — we htons manually
        public uint SinAddr;                 // host order for inet writes via bytes
        public long Zero;
    }

    /// <summary>The kernel's struct epoll_event ABI is PER-ARCHITECTURE (probe9, M6): x86-64 is
    /// historically 12 bytes packed (data@4); arm64 and the other generic-ABI ports are 16 bytes
    /// with natural alignment (data@8). A single Pack=4 struct silently stores data=0 on arm64 —
    /// accept events fire with fd 0 and the reactor goes deaf (CI caught exactly this).
    /// So: raw byte slots sized by EpollAbi.Stride, fields read/written at the arch offsets.</summary>
    internal static class EpollAbi
    {
        public static readonly int Stride =
            System.Runtime.InteropServices.RuntimeInformation.ProcessArchitecture
                is System.Runtime.InteropServices.Architecture.X64 or System.Runtime.InteropServices.Architecture.X86
                ? 12 : 16;
        public static readonly int DataOffset = Stride == 12 ? 4 : 8;

        public static unsafe void Set(void* slot, uint events, ulong data)
        {
            *(uint*)slot = events;
            for (int b = 4; b < DataOffset; b++) ((byte*)slot)[b] = 0; // pad for 16B layout
            *(ulong*)((byte*)slot + DataOffset) = data;
        }

        public static unsafe uint GetEvents(void* slot) => *(uint*)slot;
        public static unsafe ulong GetData(void* slot) => *(ulong*)((byte*)slot + DataOffset);
    }

    [StructLayout(LayoutKind.Sequential)]
    public struct IOVec
    {
        public nint Base;
        public nuint Len;
    }

    [LibraryImport("libc", SetLastError = true)]
    public static partial int socket(int domain, int type, int protocol);

    [LibraryImport("libc", SetLastError = true)]
    public static partial int setsockopt(int fd, int level, int optname, byte* optval, int optlen);

    [LibraryImport("libc", SetLastError = true)]
    public static partial int bind(int fd, SockAddrIn* addr, int addrlen);

    [LibraryImport("libc", SetLastError = true)]
    public static partial int listen(int fd, int backlog);

    [LibraryImport("libc", SetLastError = true)]
    public static partial int accept4(int fd, SockAddrIn* addr, int* addrlen, int flags);

    [LibraryImport("libc", SetLastError = true)]
    public static partial int close(int fd);

    [LibraryImport("libc", EntryPoint = "recv", SetLastError = true)]
    public static partial nint Recv(int fd, byte* buf, nuint len, int flags);

    [LibraryImport("libc", EntryPoint = "send", SetLastError = true)]
    public static partial nint Send(int fd, byte* buf, nuint len, int flags);

    [LibraryImport("libc", EntryPoint = "writev", SetLastError = true)]
    public static partial nint Writev(int fd, IOVec* iovs, int iovcnt);

    [LibraryImport("libc", EntryPoint = "read", SetLastError = true)]
    public static partial nint Read(int fd, byte* buf, nuint len);

    [LibraryImport("libc", EntryPoint = "write", SetLastError = true)]
    public static partial nint Write(int fd, byte* buf, nuint len);

    [LibraryImport("libc", SetLastError = true)]
    public static partial int epoll_create1(int flags);

    [LibraryImport("libc", EntryPoint = "epoll_ctl", SetLastError = true)]
    public static partial int EpollCtl(int epfd, int op, int fd, void* ev);

    [LibraryImport("libc", EntryPoint = "epoll_wait", SetLastError = true)]
    public static partial int EpollWait(int epfd, void* events, int maxevents, int timeoutMs);

    [LibraryImport("libc", SetLastError = true)]
    public static partial int eventfd(uint initval, int flags);

    [LibraryImport("libc", EntryPoint = "getsockname", SetLastError = true)]
    public static partial int GetSockName(int fd, SockAddrIn* addr, int* len);

    [LibraryImport("libc", EntryPoint = "pthread_self")]
    public static partial nint PthreadSelf();

    [LibraryImport("libc", EntryPoint = "pthread_setaffinity_np", SetLastError = true)]
    public static partial int PthreadSetaffinity(nint thread, nuint cpusetsize, ulong* mask);

    public static ushort HostToNetworkShort(ushort v) => (ushort)((v << 8) | (v >> 8));

    public static int LastErr => Marshal.GetLastSystemError();
}
