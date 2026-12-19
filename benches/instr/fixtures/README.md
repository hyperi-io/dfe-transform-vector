# benches/instr fixtures

The records the `instr` bench feeds the bridge.

| File | What it holds |
|---|---|
| `w1/events.ndjson` | 6 payloads, one a line: 4 JSON events (an access log, a database warning, an application error and a firewall deny), a plain text line and a JSON array. Hosts and addresses come from the documentation ranges and `example.net`. |

The bridge wraps a payload that isn't a JSON object as `{"message": <text>}`, so the text line and the array take that branch. Setup checks that each wrapped event reads back through Vector's own conversion as the event it came from.
