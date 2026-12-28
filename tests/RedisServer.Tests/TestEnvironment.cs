using System.Runtime.CompilerServices;

namespace RedisServer.Tests;

/// <summary>
/// The harness runs every server session as an async loop on the thread pool, and
/// xunit runs test collections in parallel. On a loaded machine — CI running
/// alongside other work, or a developer building while testing — the default
/// minimum thread count lets those loops sit queued, so a test can see no reply at
/// all inside its timeout while the server itself is healthy. Raising the floor
/// keeps the session loops scheduled without changing what any test asserts.
/// </summary>
internal static class TestEnvironment
{
    private const int MinThreads = 32;

    [ModuleInitializer]
    internal static void RaiseThreadPoolFloor()
    {
        ThreadPool.GetMinThreads(out var workers, out var io);
        if (workers >= MinThreads && io >= MinThreads)
            return;
        ThreadPool.SetMinThreads(Math.Max(workers, MinThreads), Math.Max(io, MinThreads));
    }
}
