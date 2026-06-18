/// Comptime-generic event loop.
///
/// `Sources` is the type of a struct whose fields are pointers to sources:
///   .{ .window = &window_source, .gamepad = &gamepad_source }
///
/// Each source must provide:
///   - `pub fn receive(self: *S) !?Event` — blocks until next event, null = shutdown
///
/// The Event type is inferred from the return type of `receive`.
///
pub fn eventLoop(io: std.Io, allocator: std.mem.Allocator, sources: anytype) !EventLoop(@TypeOf(sources)) {
    return EventLoop(@TypeOf(sources)).init(io, allocator, sources);
}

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
        sources: Sources,
        queue: ThreadSafeQueue(Event),
        threads: [source_fields.len]?std.Thread = [_]?std.Thread{null} ** source_fields.len,
        active_sources: std.atomic.Value(u32) = std.atomic.Value(u32).init(source_fields.len),
        batch_buf: [256]Event = undefined,

        const Self = @This();

        /// The generated tagged union of all source events.
        pub const EventType = Event;

        pub fn init(io: std.Io, allocator: std.mem.Allocator, sources: Sources) !Self {
            return .{
                .sources = sources,
                .queue = try ThreadSafeQueue(Event).init(io, allocator),
            };
        }

        /// Spawn one thread per source.
        pub fn start(self: *Self) !void {
            inline for (source_fields, 0..) |field, i| {
                self.threads[i] = try std.Thread.spawn(
                    .{},
                    sourceThread(field.name),
                    .{
                        self,
                        @field(self.sources, field.name),
                    },
                );
            }
        }

        /// Block until at least one event is available, then drain all queued events.
        /// Returns null when all sources have shut down and the queue is drained.
        pub fn receive(self: *Self) ?[]Event {
            self.batch_buf[0] = self.queue.receive() orelse return null;
            const rest = self.queue.pullBatch(self.batch_buf[1..]);
            return self.batch_buf[0 .. 1 + rest];
        }

        /// Signal all sources to stop.
        pub fn stop(self: *Self) void {
            self.queue.close();
        }

        /// Join all threads and close the queue.
        pub fn deinit(self: *Self) void {
            self.queue.close();
            for (&self.threads) |*maybe_thread| {
                if (maybe_thread.*) |thread| {
                    thread.join();
                    maybe_thread.* = null;
                }
            }
            self.queue.deinit();
        }

        fn sourceThread(comptime field_name: []const u8) fn (*Self, anytype) void {
            return struct {
                fn run(self: *Self, source: anytype) void {
                    while (source.receive() catch null) |event| {
                        self.queue.push(@unionInit(Event, field_name, event));
                    }
                    // Last source done → close queue to unblock receive
                    if (self.active_sources.fetchSub(1, .seq_cst) == 1) {
                        self.queue.close();
                    }
                }
            }.run;
        }
    };
}

test "comptime union generation" {
    const SourceA = struct {
        pub const Event = enum { ping };
        pub fn receive(_: *@This()) !?Event {
            return null;
        }
    };
    const SourceB = struct {
        pub const Event = struct { value: u32 };
        pub fn receive(_: *@This()) !?Event {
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
        mutex: std.Io.Mutex = .init,
        io: std.Io,

        pub const Event = u32;

        pub fn receive(self: *@This()) !?Event {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);

            if (self.remaining == 0) return null;
            self.remaining -= 1;
            return self.remaining;
        }
    };

    var src = CountSource{ .io = std.testing.io };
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
        mutex: std.Io.Mutex = .init,
        io: std.Io,

        pub const Event = u8;

        pub fn receive(self: *@This()) !?Event {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);

            if (self.sent) return null;
            self.sent = true;
            return 'A';
        }
    };

    const BetaSource = struct {
        sent: bool = false,
        mutex: std.Io.Mutex = .init,
        io: std.Io,

        pub const Event = u16;

        pub fn receive(self: *@This()) !?Event {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);

            if (self.sent) return null;
            self.sent = true;
            return 1000;
        }
    };

    var a = AlphaSource{ .io = std.testing.io };
    var b = BetaSource{ .io = std.testing.io };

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

const std = @import("std");
const ThreadSafeQueue = @import("queue.zig").ThreadSafeQueue;
