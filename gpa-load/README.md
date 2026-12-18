# gpa-load

`gpa-load` sends getProgramAccounts calls through the SDK `RpcClient` with the gPA cache on, as an application would. It reads a list of requests from a file, calls each one at a rate set by its weight, and serves Prometheus metrics until it gets SIGINT or SIGTERM.

Use it to see how the SDK cache behaves under a traffic mix you choose: latency, errors, cache size and process memory.

## Build

```bash
cargo build --release -p gpa-load
```

The binary is `target/release/gpa-load`. It has no command-line arguments.

## Run

```bash
export REQUESTS_FILE=./requests.json
export ACCOUNT_SYNC_URL=http://localhost:10000
export RPC_URL=https://your-rpc-endpoint
export RATE=20
target/release/gpa-load
curl -s localhost:9100/metrics
```

| Variable | Default | Meaning |
|---|---|---|
| `REQUESTS_FILE` | required | Path to the requests file. |
| `ACCOUNT_SYNC_URL` | required | The account-sync endpoint for the SDK cache. |
| `RPC_URL_FILE` | unset | Path to a file that holds the RPC URL. When set, `RPC_URL` is not read. |
| `RPC_URL` | required if `RPC_URL_FILE` is unset | The RPC URL. |
| `RATE` | `10` | Total calls per second over all requests. |
| `METRICS_ADDR` | `0.0.0.0:9100` | Address of the `/metrics` listener. |
| `CHECK_PERIOD` | `10` | Seconds between two SDK-versus-RPC checks. `0` turns checks off. |

The client uses the default commitment, `finalized`. A request that sets its own `commitment` uses that. The program never prints the RPC URL or SDK error text, because they can hold an API token.

## Requests file

The file is a JSON array. Each entry has:

- `name`: a unique, non-empty label for the request's metrics.
- `weight`: a number above zero. It is the request's share of the total rate.
- `request`: a JSON-RPC getProgramAccounts body, as an application would send it.

Example with made-up filter values:

```json
[
  {
    "name": "token-accounts-by-owner",
    "weight": 3,
    "request": {
      "jsonrpc": "2.0",
      "id": 1,
      "method": "getProgramAccounts",
      "params": [
        "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
        {
          "encoding": "base64",
          "commitment": "confirmed",
          "filters": [
            { "dataSize": 165 },
            { "memcmp": { "offset": 32, "bytes": "ExampLeWa11et111111111111111111111111111111" } }
          ]
        }
      ]
    }
  },
  {
    "name": "token-accounts-by-mint",
    "weight": 1,
    "request": {
      "jsonrpc": "2.0",
      "id": 1,
      "method": "getProgramAccounts",
      "params": [
        "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
        {
          "encoding": "base64",
          "filters": [
            { "dataSize": 165 },
            { "memcmp": { "offset": 0, "bytes": "ExampLeMint11111111111111111111111111111111" } }
          ]
        }
      ]
    }
  }
]
```

`params[1]` can be left out. Then the default config is used. The program stops at start when the file is empty, a name is empty or repeated, a weight is not above zero, the method is not `getProgramAccounts`, or `params` does not parse.

## Schedule

Request `i` runs every `sum_of_weights / (RATE * weight_i)` seconds. In the example, with `RATE=4`, the first request runs 3 times per second and the second runs once per second. First calls are spread over one period. Each call runs in its own task, so a slow call does not delay other calls.

## Metrics

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `gpa_load_call_duration_seconds` | histogram | `gpa_load_request_name` | Call latency, good or not. |
| `gpa_load_call_errors_total` | counter | `gpa_load_request_name` | Calls that returned an error. |
| `gpa_load_answer_accounts` | gauge | `gpa_load_request_name` | Accounts in the last good answer. |
| `gpa_load_calls_in_flight` | gauge | | Calls started and not yet finished. |
| `gpa_load_sdk_gpa_query_count` | gauge | `commitment` | Cached program queries. |
| `gpa_load_sdk_gpa_account_count` | gauge | `commitment` | Accounts over all cached queries. |
| `gpa_load_sdk_gpa_data_size_bytes` | gauge | `commitment` | Account data over all cached queries. |
| `gpa_load_sdk_gpa_queue_count` | gauge | `commitment` | Commands waiting in the gPA cache queue. |
| `gpa_load_sdk_gpa_stream_errors_total` | counter | `commitment` | gPA stream attempts that ended with an error, failed connects included. |
| `gpa_load_sdk_account_cached_count` | gauge | `commitment` | Accounts in the account cache. |
| `gpa_load_sdk_account_data_size_bytes` | gauge | `commitment` | Account data in the account cache. |
| `gpa_load_sdk_account_stream_errors_total` | counter | `commitment` | Account stream attempts that ended with an error. |
| `process_resident_memory_bytes` | gauge | | Resident memory, from `VmRSS` in `/proc/self/status`. Linux only. |
| `gpa_load_check_total` | counter | `gpa_load_request_name`, `result` | SDK-versus-RPC checks. `result` is `match`, `mismatch`, `rpc_error` or `sdk_error`. |
| `gpa_load_check_skipped_accounts_total` | counter | `gpa_load_request_name` | Accounts a matching check skipped, because they changed between the two RPC reads. |

The SDK cache and memory metrics update every 5 seconds. The `gpa_load_sdk_account_*` metrics fill only for `jsonParsed` requests to the token program, because only those need mint data.

## SDK-versus-RPC checks

Every `CHECK_PERIOD`, gpa-load checks the next request of the file, in order. It reads RPC with a plain client, then the SDK, then RPC again. The SDK must hold every account that both RPC reads hold, and no account that neither holds. An account must equal RPC only when both RPC reads agree on it. Data is compared decoded, so two zstd encoders of the same bytes match. A mismatch is checked again after 1 s, and counts only if it is still there. Its reason goes to stderr. A check makes two RPC calls, and a large answer needs memory for one extra copy while it is read.

## Reading the cache hit rate

A cached query that nobody reads for 60 seconds leaves the cache (`GpaConfig::default()`). A request with a period over 60 seconds therefore misses the cache on every call. The hit rate depends on `RATE` and on how much of real traffic the requests file covers. A file that covers only part of real traffic gives a lower hit rate than real users see.
