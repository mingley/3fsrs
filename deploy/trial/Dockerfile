# A host for trials: systemd, and what the units need. Runs privileged, so only on
# a machine of your own. See examples/rolling_upgrade.rs.
FROM ubuntu:24.04
RUN apt-get update -q \
 && apt-get install -qy --no-install-recommends systemd systemd-sysv dbus fuse3 sudo \
 && systemctl mask systemd-resolved systemd-networkd getty@ console-getty \
    apt-daily.timer apt-daily-upgrade.timer
CMD ["/sbin/init"]
