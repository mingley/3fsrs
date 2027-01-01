# Deploying 3fsrs

The [operator's guide](../docs/OPERATIONS.md) explains how to use these files.

| Path | What it is |
| --- | --- |
| `systemd/` | One unit per kind of process |
| `etc/threefs/` | Example configuration that the units read |
| `sysusers.d/`, `tmpfiles.d/` | The service user and its directories |
| `prometheus/` | Example configuration for Prometheus |
| `container/` | An image, and a trial cluster for Docker Compose |
| `src/` | `threefs-deploy`, which plans chains for new and lost disks |
| `examples/` | `steady_load`, which checks files on a mount during upgrades and repairs, and `rolling_upgrade`, which tries an upgrade and the way back with two builds |
| `trial/` | The image of a host for `rolling_upgrade` |
