# Binary Market Data Feed Handler

A small C++20 market-data feed handler covering three building blocks:

- **ITCH-style parser** with zero-copy string views and symbol filtering
- **Sequence tracker** with gap detection, duplicate / out-of-order accounting, and bounded gap history
- **UDP multicast receiver** (Linux/POSIX) with a lock-free SPSC ring buffer feeding a single-threaded processor

> **Scope note:** this is a self-contained component library, not a drop-in
> Nasdaq production feed handler. It does **not** implement MoldUDP64 framing,
> the real ITCH 5.0 wire layout (stock locate / tracking number / 6-byte
> timestamps), or a soup/file replay loader. The message structs in
> `include/quant_feed/itch_messages.hpp` follow the ITCH 5.0 message types and
> field set with a simplified framing (8-byte timestamp, no locate/tracking
> fields). The parser and tests are self-consistent with those structs only.

## Layout

```
include/quant_feed/
  itch_messages.hpp      Wire-format message structs (big-endian fields)
  itch_parser.hpp        Zero-copy parser and ParsedMessage / Parsed* structs
  sequence_tracker.hpp   Per-channel sequence tracking and gap history
  udp_receiver.hpp       SPSC ring buffer + POSIX multicast receiver
  message_dispatcher.hpp FeedHandler: receiver + parser + callback
src/
  itch_parser.cpp
  sequence_tracker.cpp
  udp_receiver.cpp       Linux/POSIX only
  message_dispatcher.cpp Linux/POSIX only
test/
  itch_parser_test.cpp
  sequence_tracker_test.cpp
  udp_receiver_test.cpp
bench/
  feed_benchmark.cpp     Dependency-free microbenchmark
```

## Components

### ITCHParser

- Parses a packet of length-prefixed messages (`uint16` length + type byte +
  body, all big-endian) in a single pass.
- Returns the number of messages delivered to the handler in that packet.
- `ParsedMessage` fields hold `std::string_view`s into the input packet buffer
  (no heap allocation on the parse path). Views are valid only for the duration
  of the handler call / while the packet buffer is unchanged.
- Symbol filter (`set_symbol_filter`) prunes messages carrying a symbol field;
  symbol-less messages are always delivered.
- Message types: `AddOrder`, `AddOrderMPID`, `OrderExecuted`,
  `OrderExecutedWithPrice`, `OrderCancel`, `OrderDelete`, `OrderReplace`,
  `Trade`, `CrossTrade`, `BrokenTrade` (including `match_number`),
  `SystemEvent`, `StockDirectory`, `NOII`, `RPII`.
- Stats counters: messages parsed, bytes processed, parse errors, unknown
  message types. Unknown types and truncated trailing bytes are skipped safely.

### SequenceTracker

- Tracks expected/last sequence per channel; sequence `0` is treated as a feed
  reset (`expected = 1`, `last = 0`).
- Reports gaps via a callback (invoked outside the internal lock, so the
  callback may re-enter the tracker) and via `get_gaps()`, which returns the
  most recent gaps (capped at `kMaxRecordedGaps = 4096`; `reset_channel()` /
  `reset_all()` clear history).
- Duplicates and out-of-order / late messages are rejected and counted.
- Thread-safe: `process()` serialises the per-channel read-modify-write under
  a mutex.
- Standalone helper: not wired into `FeedHandler`, because the simplified
  packet framing in this repo carries no sequence number.

### UDPReceiver / FeedHandler

- `UDPReceiver` creates a non-blocking IPv4 UDP socket, binds, joins a multicast
  group, and runs a receive thread that timestamps packets with
  `SO_TIMESTAMPNS` (or wall clock fallback) and pushes them into an SPSC ring
  buffer (or invokes a callback directly).
- `start()` returns `false` (and cleans up) if the socket cannot be created,
  configured/bound, or joined; the multicast group is not joined if binding
  fails. Buffer sizes and `SO_BUSY_POLL` are best-effort.
- `FeedHandler` runs a dedicated processor thread that pops packets, parses
  them, and calls the message callback on that thread; optional CPU affinity
  (Linux). Both are **Linux/POSIX only**; the parser and sequence tracker are
  portable C++20.

## Building and testing

```bash
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
./build/itch_parser_tests
./build/sequence_tracker_tests
./build/udp_receiver_tests   # Linux/POSIX only
./build/feed_benchmark
```

Options: `-DQUANT_FEED_BUILD_BENCH=OFF` disables the benchmark.

CI runs the tests in Release, under ASan+UBSan, and under TSan.

## Benchmark

Measured with GCC 13 on WSL2 Ubuntu (`-O3 -DNDEBUG`, 16 hardware threads,
7 samples; median/min shown). Numbers depend on CPU, VM and scheduling; run
`./build/feed_benchmark` on your own machine.

| Benchmark | Median | Min |
|---|---|---|
| ITCH parse AddOrder (no handler) | 24.01 ns/msg (41.65 M msg/s) | 23.83 ns/msg |
| ITCH parse AddOrder (callback) | 24.31 ns/msg (41.14 M msg/s) | 24.11 ns/msg |
| ITCH parse mixed (Add/Exec/Cancel) | 22.83 ns/msg (43.80 M msg/s) | 22.07 ns/msg |
| SequenceTracker in-order | 12.07 ns/op (82.88 M msg/s) | 11.80 ns/op |
| SequenceTracker every other msg gapped | 3227.90 ns/op | 3150.41 ns/op |
| SPSC ring single-thread push+pop | 1.18 ns/op | 1.16 ns/op |
| SPSC ring 1P/1C throughput | 181.94 M msg/s | 168.67 M msg/s |

The gapped SequenceTracker case is dominated by gap-history bookkeeping; the
pointer-sized SPSC ring throughput is not representative of full ~2 KB UDP
packet copies.
