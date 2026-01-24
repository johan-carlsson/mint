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

## Usage Example: Proxy with Backpressure

```elixir
defmodule MyProxy do
  def handle_upstream_data(conn, stream_id, data, writer_pid) do
    # Forward data to client writer
    send(writer_pid, {:data, data})

    # Check if writer is keeping up (watermark-based)
    {:message_queue_len, queue_len} = Process.info(writer_pid, :message_queue_len)

    if queue_len < @high_watermark do
      # Writer is keeping up, acknowledge data to allow more from upstream
      {:ok, conn} = Mint.HTTP2.acknowledge_data_by_stream_id(conn, stream_id, byte_size(data))
      {:ok, conn}
    else
      # Writer is falling behind, DON'T acknowledge
      # Upstream will eventually stop sending when window exhausted
      {:ok, conn}
    end
  end

  # When writer catches up, acknowledge pending data
  def handle_writer_ready(conn, stream_id) do
    {:ok, conn} = Mint.HTTP2.acknowledge_data_by_stream_id(conn, stream_id, :all)
    {:ok, conn}
  end
end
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

1. **You MUST call acknowledge_data eventually** - If you never acknowledge, the server's send window will reach zero and transmission will stall.

2. **Initial window is still 64KB** - The server can send up to 64KB per stream before needing WINDOW_UPDATE.

3. **Connection vs Stream windows** - Both must have capacity. `acknowledge_data/3` updates both.

4. **Passive mode synergy** - Combine with `mode: :passive` for full control:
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
