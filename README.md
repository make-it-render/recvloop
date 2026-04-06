# recvloop

Generic, comptime-based event loop for Zig.

Multiplexes events from multiple sources into a single stream using one thread per source.

## Features

- Comptime-generated tagged union from heterogeneous event sources
- One thread per source for concurrent polling
- Batched event delivery (blocks once, then drains all queued events)
- Automatic shutdown when all sources return `null`
- Generic `ThreadSafeQueue(T)` usable standalone as a growable, thread-safe ring buffer

## Usage

### Install

```sh
zig fetch --save git+https://github.com/make-it-render/recvloop
```

### build.zig

```zig
const loop_dep = b.dependency("loop", .{ .target = target, .optimize = optimize });
exe.root_module.addImport("loop", loop_dep.module("loop"));
```

### Example

Event sources must implement `fn receive(self: *Self) !?Event` -- blocks until
an event is available, returns `null` on shutdown.

```zig
const std = @import("std");
const anywin = @import("anywindow");
const loop = @import("loop");

// Any struct with a receive() method works as a source.
const TimerSource = struct {
    running: bool = true,
    mutex: std.Thread.Mutex = .{},

    pub const Event = enum { tick };

    pub fn receive(self: *@This()) !?Event {
        std.Thread.sleep(1 * std.time.ns_per_s);
        self.mutex.lock();
        defer self.mutex.unlock();
        if (!self.running) return null;
        return .tick;
    }

    pub fn stop(self: *@This()) void {
        self.mutex.lock();
        defer self.mutex.unlock();
        self.running = false;
    }
};

pub fn main() !void {
    var gpa = std.heap.GeneralPurposeAllocator(.{}){};
    defer std.debug.assert(gpa.deinit() != .leak);
    const allocator = gpa.allocator();

    var wm = try anywin.WindowManager.init(allocator);
    defer wm.deinit();

    var window = try wm.createWindow(.{ .title = "Clock" });
    defer window.deinit();
    try window.show();

    var timer_source = TimerSource{};
    var ev_loop = try loop.eventLoop(allocator, .{ .window = &wm, .timer = &timer_source });
    defer ev_loop.deinit();
    try ev_loop.start();

    main_loop: while (true) {
        const events = ev_loop.receive() orelse break;

        for (events) |wrapped| {
            switch (wrapped) {
                .timer => |event| switch (event) {
                    .tick => { /* redraw */ },
                },
                .window => |event| switch (event) {
                    .close => {
                        window.close();
                        timer_source.stop();
                        wm.stop();
                        break :main_loop;
                    },
                    else => {},
                },
            }
        }
    }
}
```

## API

### `eventLoop`

Convenience function that creates an `EventLoop` from a tuple of source pointers:

```zig
pub fn eventLoop(allocator: std.mem.Allocator, sources: anytype) !EventLoop(@TypeOf(sources))
```

Field names from the tuple become tags in the generated event union. Each source must provide `fn receive(self: *Self) !?Event` where returning `null` signals shutdown.

**Source lifecycle:** The event loop does not own its sources — the caller that creates each source is responsible for stopping it. Before calling `deinit()`, ensure every source's `stop()` has been called so its thread can return `null` and be joined. Failing to stop a source will cause `deinit()` to hang on `thread.join()`.

### `EventLoop(Sources)`

The core type, parameterized by the sources struct.

| Method | Description |
|--------|-------------|
| `init(allocator, sources)` | Create the loop and its internal queue |
| `start()` | Spawn one thread per source |
| `receive() ?[]Event` | Block until at least one event is available, then drain all queued events. Returns `null` when all sources have shut down and the queue is empty |
| `stop()` | Signal all sources to stop by closing the internal queue |
| `deinit()` | Close the queue, join all threads, and free resources |

The returned `Event` type is a comptime-generated tagged union. For sources `.{ .window = &wm, .timer = &timer }`, the union has fields `.window` and `.timer`, each holding the respective source's event type.

`receive()` returns a slice of events (up to 256 per call) rather than one at a time, allowing batch processing.

### `ThreadSafeQueue(T)`

A standalone, generic, thread-safe growable ring buffer. Used internally by `EventLoop`, but available for direct use.

```zig
var q = try ThreadSafeQueue(u8).init(allocator);
defer q.deinit();

q.push(42);                    // non-blocking, grows if full
const val = q.pull();          // non-blocking, returns null if empty
const val = q.receive();       // blocking, returns null when closed
const n = q.pullBatch(&buf);   // drain up to buf.len items in one lock
q.close();                     // unblock all waiting receivers
```

| Method | Description |
|--------|-------------|
| `init(allocator)` | Allocate with initial capacity of 256 |
| `push(item)` | Enqueue an item; grows the buffer if full |
| `pull() ?T` | Non-blocking dequeue; returns `null` if empty |
| `pullBatch(buf) usize` | Dequeue up to `buf.len` items in one lock; returns count written |
| `receive() ?T` | Blocking dequeue; waits until an item is available or the queue is closed |
| `close()` | Signal shutdown and wake all blocked receivers |
| `deinit()` | Free the backing buffer |

## Building

```sh
zig build          # build library
zig build test     # run tests
```

## License

MIT License

Copyright (c) Diogo Souza da Silva
