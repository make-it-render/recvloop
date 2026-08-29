/// Comptime-generic event loop, built on Zig 0.16's `std.Io` async model.
///
/// One concurrent task per source, fed into a shared queue that the consumer
/// drains. Built from:
///   - `std.Io.Group`    — one task per source, awaited/canceled as a unit
///   - `std.Io.Queue`    — threadsafe, closable, cancelable, batch get/put
///
/// `Sources` is the type of a struct whose fields are pointers to sources:
///   .{ .window = &window_source, .gamepad = &gamepad_source }
///
/// Each source must provide:
///   - `pub fn receive(self: *S, io: std.Io) !?Event`
///       blocks until the next event, null = source exhausted.
///
/// A source that does its blocking through `io` (sockets, sleeps, waits) makes
/// `receive` a cancelation point, so `deinit` interrupts a source parked
/// mid-read — no per-source stop flag needed.
///
/// The Event type is inferred from the return type of `receive`.
///
pub fn eventLoop(io: std.Io, allocator: std.mem.Allocator, sources: anytype) !EventLoop(@TypeOf(sources)) {
    return EventLoop(@TypeOf(sources)).init(io, allocator, sources);
}

/// A handle that makes a blocked `receiveUntil` return early. Obtained from
/// `EventLoop.waker`; usable from any thread for as long as the loop lives.
pub const Waker = struct {
    io: std.Io,
    ready: *std.Io.Event,

    /// Interrupt the consumer's current or next `receiveUntil`, which then
    /// returns an empty batch. A wake with nobody waiting is not lost.
    pub fn wake(self: Waker) void {
        self.ready.set(self.io);
    }
};

pub fn EventLoop(Sources: type) type {
    const source_fields = @typeInfo(Sources).@"struct".fields;

    // Build enum tag type
    const TagEnum = comptime blk: {
        const Tag = std.math.IntFittingRange(0, source_fields.len - 1);
        var field_names: [source_fields.len][:0]const u8 = undefined;
        var field_values: [source_fields.len]Tag = undefined;
        for (source_fields, 0..) |field, i| {
            field_names[i] = field.name;
            field_values[i] = @intCast(i);
        }
        break :blk @Enum(Tag, .exhaustive, &field_names, &field_values);
    };

    // Build tagged union of all source events
    const Event = comptime blk: {
        var field_names: [source_fields.len][:0]const u8 = undefined;
        var field_types: [source_fields.len]type = undefined;
        var field_attrs: [source_fields.len]std.builtin.Type.UnionField.Attributes = undefined;
        for (source_fields, 0..) |field, i| {
            const SourcePtr = field.type;
            const Source = @typeInfo(SourcePtr).pointer.child;
            const ReturnType = @typeInfo(@TypeOf(Source.receive)).@"fn".return_type.?;
            const MaybeErrorUnion = @typeInfo(ReturnType);
            const Optional = if (MaybeErrorUnion == .error_union)
                MaybeErrorUnion.error_union.payload
            else
                ReturnType;
            const SourceEvent = @typeInfo(Optional).optional.child;
            field_names[i] = field.name;
            field_types[i] = SourceEvent;
            field_attrs[i] = .{ .@"align" = @alignOf(SourceEvent) };
        }
        break :blk @Union(.auto, TagEnum, &field_names, &field_types, &field_attrs);
    };

    return struct {
        io: std.Io,
        sources: Sources,
        allocator: std.mem.Allocator,
        queue_buffer: []Event,
        queue: std.Io.Queue(Event),
        group: std.Io.Group = .init,
        active_sources: std.atomic.Value(usize) = .init(source_fields.len),
        batch_buf: [batch_capacity]Event = undefined,
        /// Set after every put and by `Waker.wake`; `receiveUntil` waits on it.
        ready: std.Io.Event = .unset,

        const Self = @This();
        const queue_capacity = 256;
        const batch_capacity = 256;

        /// The generated tagged union of all source events.
        pub const EventType = Event;

        pub fn init(io: std.Io, allocator: std.mem.Allocator, sources: Sources) !Self {
            const buffer = try allocator.alloc(Event, queue_capacity);
            return .{
                .io = io,
                .sources = sources,
                .allocator = allocator,
                .queue_buffer = buffer,
                .queue = .init(buffer),
            };
        }

        /// Spawn one concurrent task per source. Each source is guaranteed its
        /// own unit of concurrency (`concurrent`, not `async`): a source runs an
        /// indefinite loop, so it must not be allowed to run inline on the caller.
        /// Returns `error.ConcurrencyUnavailable` if the `Io` backend can't provide
        /// a task per source (e.g. single-threaded blocking IO).
        pub fn start(self: *Self) !void {
            inline for (source_fields) |field| {
                try self.group.concurrent(self.io, SourceTask(field.name, field.type).run, .{
                    self,
                    @field(self.sources, field.name),
                });
            }
        }

        /// Block until at least one event is available, then drain everything
        /// queued in the same call. Returns null when all sources have shut down
        /// and the queue is drained, or when the consuming task is canceled.
        pub fn receive(self: *Self) ?[]Event {
            // min=1: blocks for the first event, then greedily copies all that are
            // immediately available (up to batch_capacity). Closed-and-empty or a
            // cancelation request surfaces as an error → shutdown.
            const n = self.queue.get(self.io, &self.batch_buf, 1) catch return null;
            return self.batch_buf[0..n];
        }

        /// Like `receive`, but also returns — with an empty batch — once
        /// `timeout` passes or `Waker.wake` is called. Null means shutdown.
        pub fn receiveUntil(self: *Self, timeout: std.Io.Timeout) ?[]Event {
            const deadline = timeout.toDeadline(self.io);
            while (true) {
                // Reset before draining: a put that lands after the drain sets
                // `ready` again, so it cannot be missed.
                self.ready.reset();
                const queued = self.queue.get(self.io, &self.batch_buf, 0) catch return null;
                if (queued > 0) return self.batch_buf[0..queued];

                self.ready.waitTimeout(self.io, deadline) catch |err| switch (err) {
                    error.Canceled => return null,
                    // Also a spurious wakeup; only a passed deadline ends the wait.
                    error.Timeout => if (deadlinePassed(self.io, deadline)) return self.batch_buf[0..0] else continue,
                };

                // Set by a put (the drain finds it) or by a wake (it does not).
                const arrived = self.queue.get(self.io, &self.batch_buf, 0) catch return null;
                return self.batch_buf[0..arrived];
            }
        }

        /// A handle that interrupts `receiveUntil` from another task or thread.
        pub fn waker(self: *Self) Waker {
            return .{ .io = self.io, .ready = &self.ready };
        }

        /// Graceful stop: close the queue. Sources observe `error.Closed` on their
        /// next `putOne` and exit. Does not interrupt a source parked inside its
        /// own `receive` — use `deinit` (which cancels) for that.
        pub fn stop(self: *Self) void {
            self.queue.close(self.io);
        }

        /// Request cancelation on every source task and block until they all
        /// finish, then release resources. Cancelation propagates to each source
        /// at its next cancelation point — including blocking IO performed through
        /// `io` inside `receive`.
        pub fn deinit(self: *Self) void {
            self.group.cancel(self.io);
            self.queue.close(self.io);
            self.allocator.free(self.queue_buffer);
        }

        // Concrete per-source task type. `Group.concurrent` types its args via
        // `ArgsTuple`, which rejects `anytype` params — so the source pointer type
        // (`SourcePtr`) must be threaded in at comptime rather than left generic.
        fn SourceTask(comptime field_name: []const u8, comptime SourcePtr: type) type {
            return struct {
                fn run(self: *Self, source: SourcePtr) std.Io.Cancelable!void {
                    // `receive` failing (including `error.Canceled`) ends the source.
                    while (source.receive(self.io) catch null) |event| {
                        // `putOne` is a cancelation point and blocks under backpressure
                        // when the queue is full; `error.Closed`/`error.Canceled` end it.
                        self.queue.putOne(self.io, @unionInit(Event, field_name, event)) catch break;
                        self.ready.set(self.io);
                    }
                    // Last source to exit closes the queue so a blocked `receive` returns null.
                    if (self.active_sources.fetchSub(1, .seq_cst) == 1) {
                        self.queue.close(self.io);
                        self.ready.set(self.io);
                    }
                }
            };
        }
    };
}

fn deadlinePassed(io: std.Io, deadline: std.Io.Timeout) bool {
    return switch (deadline) {
        .none => false,
        .duration => unreachable, // `toDeadline` never yields a duration
        .deadline => |timestamp| timestamp.durationFromNow(io).raw.nanoseconds <= 0,
    };
}

test "comptime union generation" {
    const SourceA = struct {
        pub const Event = enum { ping };
        pub fn receive(_: *@This(), _: std.Io) !?Event {
            return null;
        }
    };
    const SourceB = struct {
        pub const Event = struct { value: u32 };
        pub fn receive(_: *@This(), _: std.Io) !?Event {
            return null;
        }
    };

    var a = SourceA{};
    var b = SourceB{};

    const Sources = @TypeOf(.{ .a = &a, .b = &b });
    const Loop = EventLoop(Sources);

    const info = @typeInfo(Loop.EventType);
    try std.testing.expectEqual(2, info.@"union".fields.len);
}

test "single source lifecycle" {
    const CountSource = struct {
        remaining: u32 = 3,

        pub const Event = u32;

        // Source state is owned solely by its own task — no lock needed.
        pub fn receive(self: *@This(), _: std.Io) !?Event {
            if (self.remaining == 0) return null;
            self.remaining -= 1;
            return self.remaining;
        }
    };

    var src = CountSource{};
    var ev_loop = try EventLoop(@TypeOf(.{ .counter = &src })).init(std.testing.io, std.testing.allocator, .{ .counter = &src });
    defer ev_loop.deinit();
    try ev_loop.start();

    var count: u32 = 0;
    while (ev_loop.receive()) |events| {
        for (events) |event| {
            switch (event) {
                .counter => count += 1,
            }
        }
    }

    try std.testing.expectEqual(3, count);
}

test "multiple sources" {
    const AlphaSource = struct {
        sent: bool = false,
        pub const Event = u8;
        pub fn receive(self: *@This(), _: std.Io) !?Event {
            if (self.sent) return null;
            self.sent = true;
            return 'A';
        }
    };
    const BetaSource = struct {
        sent: bool = false,
        pub const Event = u16;
        pub fn receive(self: *@This(), _: std.Io) !?Event {
            if (self.sent) return null;
            self.sent = true;
            return 1000;
        }
    };

    var a = AlphaSource{};
    var b = BetaSource{};

    var ev_loop = try EventLoop(@TypeOf(.{ .alpha = &a, .beta = &b })).init(std.testing.io, std.testing.allocator, .{
        .alpha = &a,
        .beta = &b,
    });
    defer ev_loop.deinit();
    try ev_loop.start();

    var got_alpha = false;
    var got_beta = false;

    while (ev_loop.receive()) |events| {
        for (events) |event| {
            switch (event) {
                .alpha => |v| {
                    try std.testing.expectEqual(@as(u8, 'A'), v);
                    got_alpha = true;
                },
                .beta => |v| {
                    try std.testing.expectEqual(@as(u16, 1000), v);
                    got_beta = true;
                },
            }
        }
    }

    try std.testing.expect(got_alpha);
    try std.testing.expect(got_beta);
}

test "cancellation interrupts a source blocked in IO" {
    // A source parked inside its own blocking call. The block goes through
    // `io.sleep`, so it is a cancelation point and `deinit` tears it down
    // promptly instead of hanging until the sleep elapses.
    const BlockingSource = struct {
        fired: bool = false,

        pub const Event = u8;

        pub fn receive(self: *@This(), io: std.Io) !?Event {
            if (!self.fired) {
                self.fired = true;
                return 'X';
            }
            // Block "forever". Cancelation makes this return error.Canceled.
            try io.sleep(std.Io.Duration.fromSeconds(3600), .awake);
            return null;
        }
    };

    var src = BlockingSource{};
    var ev_loop = try EventLoop(@TypeOf(.{ .blocker = &src })).init(std.testing.io, std.testing.allocator, .{ .blocker = &src });
    try ev_loop.start();

    // Consume the one real event, then tear down while the source is parked in sleep.
    const first = ev_loop.receive().?;
    try std.testing.expectEqual(@as(u8, 'X'), first[0].blocker);

    // Would hang for an hour if cancelation didn't interrupt the sleep.
    ev_loop.deinit();
}

// A source that never produces: `receiveUntil` can only return by timeout or wake.
const SilentSource = struct {
    pub const Event = u8;
    pub fn receive(_: *@This(), io: std.Io) !?Event {
        try io.sleep(std.Io.Duration.fromSeconds(3600), .awake);
        return null;
    }
};

test "receiveUntil returns an empty batch when the timeout passes" {
    var src = SilentSource{};
    var ev_loop = try EventLoop(@TypeOf(.{ .silent = &src })).init(std.testing.io, std.testing.allocator, .{ .silent = &src });
    defer ev_loop.deinit();
    try ev_loop.start();

    const started = std.Io.Clock.now(.awake, std.testing.io);
    const batch = ev_loop.receiveUntil(.{ .duration = .{ .raw = .fromMilliseconds(20), .clock = .awake } }).?;
    const elapsed = started.durationTo(std.Io.Clock.now(.awake, std.testing.io)).nanoseconds;
    try std.testing.expectEqual(@as(usize, 0), batch.len);
    try std.testing.expect(elapsed >= 20 * std.time.ns_per_ms);
    try std.testing.expect(elapsed < 2 * std.time.ns_per_s);
}

test "a wake from another task interrupts receiveUntil" {
    var src = SilentSource{};
    var ev_loop = try EventLoop(@TypeOf(.{ .silent = &src })).init(std.testing.io, std.testing.allocator, .{ .silent = &src });
    defer ev_loop.deinit();
    try ev_loop.start();

    const Waking = struct {
        fn run(io: std.Io, waker: Waker) void {
            io.sleep(std.Io.Duration.fromMilliseconds(10), .awake) catch return;
            waker.wake();
        }
    };
    var group: std.Io.Group = .init;
    try group.concurrent(std.testing.io, Waking.run, .{ std.testing.io, ev_loop.waker() });
    defer group.cancel(std.testing.io);

    const started = std.Io.Clock.now(.awake, std.testing.io);
    const batch = ev_loop.receiveUntil(.{ .duration = .{ .raw = .fromSeconds(30), .clock = .awake } }).?;
    const elapsed = started.durationTo(std.Io.Clock.now(.awake, std.testing.io)).nanoseconds;
    try std.testing.expectEqual(@as(usize, 0), batch.len);
    try std.testing.expect(elapsed < 5 * std.time.ns_per_s);
}

test "receiveUntil hands over queued events and then the shutdown" {
    const CountSource = struct {
        remaining: u32 = 2,
        pub const Event = u32;
        pub fn receive(self: *@This(), _: std.Io) !?Event {
            if (self.remaining == 0) return null;
            self.remaining -= 1;
            return self.remaining;
        }
    };
    var src = CountSource{};
    var ev_loop = try EventLoop(@TypeOf(.{ .counter = &src })).init(std.testing.io, std.testing.allocator, .{ .counter = &src });
    defer ev_loop.deinit();
    try ev_loop.start();

    var count: usize = 0;
    while (ev_loop.receiveUntil(.{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } })) |batch| {
        count += batch.len;
    }
    try std.testing.expectEqual(@as(usize, 2), count);
}

const std = @import("std");
