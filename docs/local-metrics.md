# Local metrics for Home Assistant

Opt-in Linux preview. No additional sampler, database, raw history, tracing or eBPF.
The normal New Relic configuration, license and collector startup checks still apply.
This is not an offline agent.

## Linux

Use a staging host first. For a Linux amd64 system with the packaged agent installed,
download the **newrelic-infra-linux-amd64** artifact from a successful **Local metrics
Linux** Actions run for the desired commit. Unpack and run
`sha256sum -c newrelic-infra.sha256` and `ldd ./newrelic-infra` on the target to
check file integrity and runtime dependencies. This is a development build, not a
signed package. Preserve the original service wrapper, arguments, ownership,
capabilities and config. Check `systemctl cat newrelic-infra` and
`getcap /usr/bin/newrelic-infra`. For a standard root service with no file
capabilities, after backing up the config and confirming the paths, use:

```sh
sudo cp -a /usr/bin/newrelic-infra /usr/bin/newrelic-infra.before-local-metrics
sudo install -m 0755 newrelic-infra /usr/bin/newrelic-infra.local
sudo mv /usr/bin/newrelic-infra.local /usr/bin/newrelic-infra
```

Keep the backup unique. Never overwrite an earlier rollback copy. Adapt the
installation for non-root packages or different binary locations. Package upgrades
may replace this build.

Add `local_metrics_enabled: true` to `/etc/newrelic-infra.yml` and restart
with `sudo systemctl restart newrelic-infra`. The default is disabled. Once
enabled, try `curl -fsS http://127.0.0.1:18083/v1/metrics/latest`. Expect
`{}` until native samples arrive. Check agent logs and normal reporting after
the restart. To roll back, restore the saved binary and config and restart.

For LAN access, prefer a TLS reverse proxy with the listener kept on loopback.
Alternatively on a trusted private network restrict the firewall to Home Assistant
and bind a specific LAN IP. Plain HTTP exposes the token and metrics to observers.
Never expose this endpoint to the Internet. Generate a dedicated token in a new
file readable only by the agent account (example for root):

```sh
sudo sh -c 'umask 077 && set -C && openssl rand -hex 32 > /etc/newrelic-local.token'
```

```yaml
local_metrics_enabled: true
local_metrics_address: "192.168.1.20:18083"
local_metrics_token_file: /etc/newrelic-local.token
```

Use a numeric IP and port. A token file is required off loopback and enforced
whenever configured. Use 32 or more random ASCII characters without whitespace
(maximum file size 1024 bytes). Restart after changing the file or config.
Missing credentials, invalid addresses, bind failures and collisions with enabled
Status or ingest ports disable local serving without failing agent startup.
The endpoint accepts GET only. Expect 401 on bad credentials and 429 on excessive
polling. It allows 16 simultaneous connections and one snapshot per 50 ms.

## Home Assistant

Use one [REST integration](https://www.home-assistant.io/integrations/rest/)
request for all sensors. In secrets.yaml set
`nr_local_auth: "Bearer <dedicated-token>"`. Adapt the URL, mount and interface in
configuration.yaml. Unavailable or stale samples must not be interpreted as zero.

```yaml
rest:
  - resource: "http://192.168.1.20:18083/v1/metrics/latest"
    scan_interval: 10
    timeout: 4
    headers:
      Authorization: !secret nr_local_auth
    sensor:
      - name: Server CPU
        unit_of_measurement: "%"
        state_class: measurement
        value_template: >-
          {% set s = value_json.get('SystemSample', {}).get('host', {}) %}
          {{ s.metrics.get('cpuPercent') if not s.get('stale', true) else none }}
      - name: Server root disk
        unit_of_measurement: "%"
        state_class: measurement
        value_template: >-
          {% set s = value_json.get('StorageSample', {}).get('/', {}) %}
          {{ s.metrics.get('diskUsedPercent') if not s.get('stale', true) else none }}
      - name: Server network RX
        unit_of_measurement: "B/s"
        state_class: measurement
        value_template: >-
          {% set s = value_json.get('NetworkSample', {}).get('eth0', {}) %}
          {{ s.metrics.get('receiveBytesPerSecond') if not s.get('stale', true) else none }}
```

## Data contract and isolation

Each event type maps resource IDs to objects such as
`{"timestamp":1800000000,"stale":false,"metrics":{"cpuPercent":12.5}}`.
Timestamp is the original Unix second. Samples at least 60 seconds old or dated
in the future are marked stale, including when a configured interval exceeds 60 s.
Missing metrics are omitted. Resource names can disclose mount paths and NIC names.

| Event | Resource | Numeric fields |
|---|---|---|
| SystemSample | host | cpuPercent, memoryUsedPercent, memoryUsedBytes, memoryTotalBytes, loadAverageOneMinute |
| StorageSample | mountPoint or device | diskUsedPercent, diskUsedBytes, diskFreeBytes, diskTotalBytes, readBytesPerSecond, writeBytesPerSecond |
| NetworkSample | interfaceName | receiveBytesPerSecond, transmitBytesPerSecond, receiveErrorsPerSecond, transmitErrorsPerSecond |

Linux registers native samplers in pkg/plugins/plugins_linux.go. The sampler
routines feed pkg/metrics/sender, which stamps each batch before SendEvent.
Sampler exclusions still apply. SendEvent handles truncation and process filtering.
Both metricsIngestSender and vortexEventSender set the entity, marshal once and
enforce the cloud size limit. After successful eventQueue admission only, the
local queue receives a read-only reference to that JSON for marked native events.
This indicates queue acceptance, not delivery. Entity resolution, batching,
compression, retries and HTTP upload remain independent. Status is loopback-only
and ingest accepts writes, so neither server is exposed to LAN readers.

The local worker decodes at most 64 pending buffers of up to 16 KiB each.
It retains the latest allowed values for up to 64 resources per type (IDs up to
256 bytes), evicting the oldest timestamp first. Oversized or excess events
are dropped locally. Slow readers never hold the cache lock during network I/O.
No cache survives restart. A process-wide OOM or CPU starvation can still affect
all agent components.

## Reproducing the measurements

The branch workflow runs native telemetry regressions, race tests and benchmarks.
test/local_metrics_linux.py runs the binary in an isolated network namespace with
a mock HTTP collector. It compares 20 seconds per mode with 2 GET/s when enabled,
reads process CPU, RSS and write_bytes from /proc and measures SystemSample
timestamp to receipt including batching and timestamp rounding. It checks matching
fields, disconnects 300 clients and restarts the agent. These short, sequential
trials cannot establish production latency or long-term resource overhead.

[Initial Linux trial](https://github.com/zhangraytk/infrastructure-agent/actions/runs/49214590003)
at 18283c2, five system events per mode:

| Mode | CPU (one core) | Mean RSS | Disk writes | Mean receipt delay |
|---|---:|---:|---:|---:|
| Off | 0.050% | 35293 KiB | 4096 B | 852.2 ms |
| On | 0.150% | 35582 KiB | 0 B | 283.1 ms |

Timing and page-write differences are noisy. Do not infer an upload speedup.
The saturated synthetic queue benchmark includes the asynchronous worker and
local drops. Median queue cost over three runs was 596 ns off and 1026 ns on.
