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

### Connection Option: `notify_window_update`

Get notified when the server sends WINDOW_UPDATE frames (for outbound flow control awareness):

```elixir
{:ok, conn} = Mint.HTTP2.connect(:https, host, 443, notify_window_update: true)

# When streaming responses, you'll receive:
# {:window_update, :connection, bytes}        - connection window increased
# {:window_update, {:stream, ref}, bytes}     - stream window increased
```

This is useful when sending large request bodies and you want to know when you can send more data.

### New Functions

#### `acknowledge_data/2`

Sends WINDOW_UPDATE for both connection and stream after processing data:

```elixir
{:ok, conn} = Mint.HTTP2.acknowledge_data(conn, request_ref)
```

#### `acknowledge_stream_data_by_stream_id/2`

Same as `acknowledge_stream_data/2` but using stream_id (useful for pool implementations):

```elixir
{:ok, conn} = Mint.HTTP2.acknowledge_stream_data_by_stream_id(conn, stream_id)
```

#### `acknowledge_stream_data/2`

Sends stream-level WINDOW_UPDATE only (no connection-level update):

```elixir
{:ok, conn} = Mint.HTTP2.acknowledge_stream_data(conn, request_ref)
```

Use this for **per-stream backpressure** when you want to:
- Keep the connection window large (so fast streams aren't blocked by slow ones)
- Control each stream's flow independently based on downstream client speed

#### `acknowledge_connection_data/1`

Sends connection-level WINDOW_UPDATE only:

```elixir
{:ok, conn} = Mint.HTTP2.acknowledge_connection_data(conn)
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
  def handle_upstream_data(state, ref, data) do
    # Global backpressure: if system is overloaded, pause ALL streams
    if system_overloaded?() do
      # Don't acknowledge anything - all streams will stall
      state
    else
      # Per-stream backpressure: keep connection open, control individual streams
      {:ok, conn} = Mint.HTTP2.acknowledge_connection_data(state.conn)

      # Forward data to downstream client writer
      send(state.writers[ref], {:data, data})

      # Check: should this stream be throttled?
      if throttle?(ref) do
        # NO-GO: Don't acknowledge stream - backend will stall on THIS stream only
        %{state | conn: conn}
      else
        # GO: Acknowledge stream - backend can send more
        {:ok, conn} = Mint.HTTP2.acknowledge_stream_data(conn, ref)
        %{state | conn: conn}
      end
    end
  end

  defp system_overloaded?() do
    # Global backpressure triggers, e.g.:
    # - Memory pressure
    # - CPU overload
    # - Graceful shutdown in progress
    false
  end

  defp throttle?(ref) do
    # Per-stream backpressure logic, e.g.:
    # - Check downstream client buffer size
    # - Check message queue length
    # - Check if client is still connected
    false
  end
end
```

### Two Levels of Backpressure

HTTP/2 has **two flow control windows**:
1. **Connection window** - shared across ALL streams
2. **Stream window** - per-stream limit

This gives you two levels of control:

**Global backpressure** - Don't acknowledge connection data:
- ALL streams stall
- Use when entire system is overloaded (memory, CPU, shutdown)

**Per-stream backpressure** - Acknowledge connection, withhold stream:
- Only specific streams stall
- Use when individual clients are slow but system is healthy

```
Per-stream backpressure:
Stream A (fast client):  Connection window: LARGE ✓   Stream window: LARGE ✓  → Full speed
Stream B (slow client):  Connection window: LARGE ✓   Stream window: SMALL ←  → Throttled

Global backpressure:
Stream A:  Connection window: SMALL ←  → All streams stall
Stream B:  Connection window: SMALL ←  → All streams stall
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
acknowledge_data/2 called when ready
    ↓
WINDOW_UPDATE sent  ← Controlled by application
```

## Important Notes

1. **You MUST call acknowledge eventually** - If you never acknowledge, the server's send window will reach zero and transmission will stall.

2. **Initial window is 64KB** - The server can send up to 64KB per stream before needing WINDOW_UPDATE.

3. **Connection vs Stream windows** - Both must have capacity for data to flow:
   - `acknowledge_data/2` - Updates **both** connection and stream windows
   - `acknowledge_stream_data/2` - Updates **stream window only**
   - `acknowledge_connection_data/1` - Updates **connection window only**

4. **Per-stream backpressure pattern** - For proxies handling multiple concurrent streams:
   - Call `acknowledge_connection_data/1` immediately (keeps connection window large)
   - Call `acknowledge_stream_data/2` based on downstream client speed (per-stream control)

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
