const std = @import("std");
const log = std.log.scoped(.queue);

/// Thread-safe growable ring buffer.
/// Uses Mutex + Condition for blocking receive.
/// Capacity is always a power of two, doubles when full.
pub fn ThreadSafeQueue(Type: type) type {
    return struct {
        data: []?Type,
        head: usize = 0,
        len: usize = 0,
        capacity: usize,
        allocator: std.mem.Allocator,
        io: std.Io,
        mutex: std.Io.Mutex = .init,
        cond: std.Io.Condition = .init,
        closed: bool = false,

        const Self = @This();
        const initial_capacity = 256;

        pub fn init(io: std.Io, allocator: std.mem.Allocator) !Self {
            const data = try allocator.alloc(?Type, initial_capacity);
            @memset(data, null);
            return .{
                .data = data,
                .capacity = initial_capacity,
                .allocator = allocator,
                .io = io,
            };
        }

        pub fn deinit(self: *Self) void {
            self.allocator.free(self.data);
        }

        pub fn push(self: *Self, item: Type) void {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);

            if (self.len == self.capacity) {
                self.grow() catch {
                    log.warn("Event queue full and grow failed, dropping oldest event", .{});
                    self.head = (self.head + 1) & (self.capacity - 1);
                    self.len -= 1;
                };
            }
            const tail = (self.head + self.len) & (self.capacity - 1);
            self.data[tail] = item;
            self.len += 1;

            self.cond.signal(self.io);
        }

        /// Non-blocking pull. Returns null if empty.
        pub fn pull(self: *Self) ?Type {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);

            return self.pullUnlocked();
        }

        /// Pull up to `buf.len` items in one lock acquisition.
        /// Returns the number of items written to `buf`.
        pub fn pullBatch(self: *Self, buf: []Type) usize {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);

            var count: usize = 0;
            while (count < buf.len) {
                if (self.pullUnlocked()) |item| {
                    buf[count] = item;
                    count += 1;
                } else break;
            }
            return count;
        }

        /// Blocking receive. Waits until an item is available or the queue is closed.
        /// Returns null when closed and empty (shutdown signal).
        pub fn receive(self: *Self) ?Type {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);

            while (true) {
                if (self.pullUnlocked()) |item| {
                    return item;
                }
                if (self.closed) return null;
                self.cond.waitUncancelable(self.io, &self.mutex);
            }
        }

        /// Signal shutdown: wake all waiters so they can exit.
        pub fn close(self: *Self) void {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);

            self.closed = true;
            self.cond.broadcast(self.io);
        }

        fn pullUnlocked(self: *Self) ?Type {
            if (self.len == 0) return null;
            const item = self.data[self.head].?;
            self.data[self.head] = null;
            self.head = (self.head + 1) & (self.capacity - 1);
            self.len -= 1;
            return item;
        }

        fn grow(self: *Self) !void {
            const new_cap = self.capacity * 2;
            const new_data = try self.allocator.alloc(?Type, new_cap);
            @memset(new_data, null);

            for (0..self.len) |i| {
                new_data[i] = self.data[(self.head + i) & (self.capacity - 1)];
            }

            self.allocator.free(self.data);
            self.data = new_data;
            self.head = 0;
            self.capacity = new_cap;
        }
    };
}

test "basic push/pull" {
    var q = try ThreadSafeQueue(u8).init(std.testing.io, std.testing.allocator);
    defer q.deinit();
    q.push(42);
    try std.testing.expectEqual(@as(u8, 42), q.pull().?);
    try std.testing.expect(q.pull() == null);
}

test "blocking receive" {
    var q = try ThreadSafeQueue(u8).init(std.testing.io, std.testing.allocator);
    defer q.deinit();

    const t = try std.Thread.spawn(.{}, struct {
        fn run(io: std.Io, queue: *ThreadSafeQueue(u8)) void {
            std.Io.sleep(io, std.Io.Duration.fromMilliseconds(10), .awake) catch {};
            queue.push(99);
        }
    }.run, .{ std.testing.io, &q });

    const val = q.receive();
    try std.testing.expectEqual(@as(u8, 99), val.?);
    t.join();
}

test "close unblocks receive" {
    var q = try ThreadSafeQueue(u8).init(std.testing.io, std.testing.allocator);
    defer q.deinit();

    const t = try std.Thread.spawn(.{}, struct {
        fn run(io: std.Io, queue: *ThreadSafeQueue(u8)) void {
            std.Io.sleep(io, std.Io.Duration.fromMilliseconds(10), .awake) catch {};
            queue.close();
        }
    }.run, .{ std.testing.io, &q });

    const val = q.receive();
    try std.testing.expect(val == null);
    t.join();
}

test "grows beyond initial capacity" {
    var q = try ThreadSafeQueue(u8).init(std.testing.io, std.testing.allocator);
    defer q.deinit();
    for (0..512) |i| {
        q.push(@truncate(i));
    }
    for (0..512) |i| {
        try std.testing.expectEqual(@as(u8, @truncate(i)), q.pull().?);
    }
    try std.testing.expect(q.pull() == null);
}

test "pullBatch" {
    var q = try ThreadSafeQueue(u8).init(std.testing.io, std.testing.allocator);
    defer q.deinit();
    for (0..10) |i| {
        q.push(@truncate(i));
    }
    var buf: [32]u8 = undefined;
    const n = q.pullBatch(&buf);
    try std.testing.expectEqual(@as(usize, 10), n);
    for (0..10) |i| {
        try std.testing.expectEqual(@as(u8, @truncate(i)), buf[i]);
    }
    try std.testing.expect(q.pull() == null);
}

test "wraparound with grow" {
    var q = try ThreadSafeQueue(u8).init(std.testing.io, std.testing.allocator);
    defer q.deinit();
    // Fill half, drain half, then overfill to trigger grow with wrapped head.
    for (0..128) |i| {
        q.push(@truncate(i));
    }
    for (0..128) |_| {
        _ = q.pull();
    }
    // Now head is at 128. Push 300 items to force a grow while wrapped.
    for (0..300) |i| {
        q.push(@truncate(i));
    }
    for (0..300) |i| {
        try std.testing.expectEqual(@as(u8, @truncate(i)), q.pull().?);
    }
    try std.testing.expect(q.pull() == null);
}
