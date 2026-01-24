# Mint Fork - HTTP/2 Flow Control

This is a fork of [Mint](https://github.com/elixir-mint/mint) with added HTTP/2 receive-side flow control.

## Why This Fork?

Standard Mint sends `WINDOW_UPDATE` frames immediately when DATA frames are received. This prevents implementing backpressure from client to upstream server.

This fork adds the ability to **defer WINDOW_UPDATE frames** until the application signals it's ready for more data.

## New Features

### Connection Option: `auto_window_update`

```elixir
# Default behavior (immediate WINDOW_UPDATE)
{:ok, conn} = Mint.HTTP2.connect(:https, host, 443)

# Flow control mode (deferred WINDOW_UPDATE)
{:ok, conn} = Mint.HTTP2.connect(:https, host, 443, auto_window_update: false)
```

### New Functions

#### `acknowledge_data/3`

Sends WINDOW_UPDATE for a specific request after processing data:

```elixir
# Acknowledge all pending data for a request
{:ok, conn} = Mint.HTTP2.acknowledge_data(conn, request_ref, :all)

# Acknowledge a specific number of bytes
{:ok, conn} = Mint.HTTP2.acknowledge_data(conn, request_ref, 8192)
```

#### `acknowledge_data_by_stream_id/3`

Same as above but using stream_id (useful for pool implementations):

```elixir
{:ok, conn} = Mint.HTTP2.acknowledge_data_by_stream_id(conn, stream_id, :all)
```

#### `acknowledge_stream_data/3`

Sends stream-level WINDOW_UPDATE only (no connection-level update):

```elixir
# Acknowledge stream data without updating connection window
{:ok, conn} = Mint.HTTP2.acknowledge_stream_data(conn, request_ref, :all)

# Acknowledge specific bytes for stream only
{:ok, conn} = Mint.HTTP2.acknowledge_stream_data(conn, request_ref, 8192)
```

Use this for **per-stream backpressure** when you want to:
- Keep the connection window large (so fast streams aren't blocked by slow ones)
- Control each stream's flow independently based on client speed

#### `acknowledge_connection_data/2`

Sends connection-level WINDOW_UPDATE only:

```elixir
{:ok, conn} = Mint.HTTP2.acknowledge_connection_data(conn, :all)
```

#### `get_pending_window_update/2`

Check pending bytes for a stream or connection:

```elixir
Mint.HTTP2.get_pending_window_update(conn, :connection)
#=> 65536

Mint.HTTP2.get_pending_window_update(conn, {:request, request_ref})
#=> 16384
```

#### `set_auto_window_update/2`

Toggle auto window update at runtime:

```elixir
conn = Mint.HTTP2.set_auto_window_update(conn, false)
```

#### `auto_window_update?/1`

Check current setting:

```elixir
Mint.HTTP2.auto_window_update?(conn)
#=> true
```

## Usage Example: Per-Stream Backpressure in a Proxy

The recommended pattern for proxies is **per-stream backpressure**:
- Keep the connection window topped up (so fast streams aren't blocked)
- Control each stream independently based on downstream client speed

```elixir
defmodule MyProxy do
  @stream_ack_threshold 32_768  # 32KB - acknowledge when this much pending

  def handle_upstream_data(state, ref, data) do
    bytes = byte_size(data)

    # 1. ALWAYS acknowledge connection-level immediately
    #    This keeps the connection window large so other streams aren't blocked
    {:ok, conn} = Mint.HTTP2.acknowledge_connection_data(state.conn, bytes)

    # 2. Track stream-level pending (DON'T send yet)
    pending = Map.get(state.pending_stream_ack, ref, 0) + bytes
    state = put_in(state.pending_stream_ack[ref], pending)

    # 3. Forward data to downstream client writer
    send(state.writers[ref], {:data, data})

    %{state | conn: conn}
  end

  # When writer signals it's ready for more data
  def handle_writer_ready(state, ref, bytes_written) do
    pending = Map.get(state.pending_stream_ack, ref, 0)

    if pending >= @stream_ack_threshold do
      # Acknowledge stream data to allow more from upstream
      {:ok, conn} = Mint.HTTP2.acknowledge_stream_data(state.conn, ref, pending)
      state = put_in(state.pending_stream_ack[ref], 0)
      %{state | conn: conn}
    else
      state
    end
  end
end
```

### Why Per-Stream Backpressure?

HTTP/2 has **two flow control windows**:
1. **Connection window** - shared across ALL streams
2. **Stream window** - per-stream limit

If you delay connection-level WINDOW_UPDATE, **all streams slow down** even if only one client is slow. Per-stream backpressure solves this:

```
Stream A (fast client):  Connection window: LARGE ✓   Stream window: LARGE ✓  → Full speed
Stream B (slow client):  Connection window: LARGE ✓   Stream window: SMALL ←  → Throttled
```

## How It Works

### Standard Mint Behavior

```
DATA frame received
    ↓
Mint.HTTP.stream/2 called
    ↓
WINDOW_UPDATE sent immediately  ← No control here
    ↓
{:ok, conn, [{:data, ref, data}]} returned
```

### Fork Behavior (auto_window_update: false)

```
DATA frame received
    ↓
Mint.HTTP.stream/2 called
    ↓
Bytes tracked in pending_window_updates  ← Deferred!
    ↓
{:ok, conn, [{:data, ref, data}]} returned
    ↓
Application processes data...
    ↓
acknowledge_data/3 called when ready
    ↓
WINDOW_UPDATE sent  ← Controlled by application
```

## Important Notes

1. **You MUST call acknowledge eventually** - If you never acknowledge, the server's send window will reach zero and transmission will stall.

2. **Initial window is 64KB** - The server can send up to 64KB per stream before needing WINDOW_UPDATE.

3. **Connection vs Stream windows** - Both must have capacity for data to flow:
   - `acknowledge_data/3` - Updates **both** connection and stream windows
   - `acknowledge_stream_data/3` - Updates **stream window only**
   - `acknowledge_connection_data/2` - Updates **connection window only**

4. **Per-stream backpressure pattern** - For proxies handling multiple concurrent streams:
   - Call `acknowledge_connection_data/2` immediately (keeps connection window large)
   - Call `acknowledge_stream_data/3` based on downstream client speed (per-stream control)

5. **Passive mode synergy** - Combine with `mode: :passive` for full control:
   ```elixir
   {:ok, conn} = Mint.HTTP2.connect(:https, host, 443,
     mode: :passive,
     auto_window_update: false
   )
   ```

## Struct Changes

New fields added to `%Mint.HTTP2{}`:

```elixir
%Mint.HTTP2{
  # ... existing fields ...
  auto_window_update: true,              # boolean
  pending_window_updates: %{},           # %{stream_id => bytes}
  pending_connection_window_update: 0    # integer
}
```

## Compatibility

- 100% backwards compatible (default behavior unchanged)
- All existing tests pass
- Can be used as drop-in replacement
