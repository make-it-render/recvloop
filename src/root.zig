pub const EventLoop = @import("loop.zig").EventLoop;
pub const eventLoop = @import("loop.zig").eventLoop;
pub const Waker = @import("loop.zig").Waker;

test {
    _ = @import("loop.zig");
}
