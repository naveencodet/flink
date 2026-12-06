#!/usr/bin/env bash
# FLINK-40789 diagnostics (fork only, do not upstream): runner hardware and environment.
# Records only non-sensitive cloud fields (size, region, zone, OS image), no account or VM ids.
echo "== date"; date -u +%FT%T.%3NZ
echo "== runner"; echo "ImageOS=${ImageOS:-} ImageVersion=${ImageVersion:-} RUNNER_OS=${RUNNER_OS:-} RUNNER_ARCH=${RUNNER_ARCH:-}"
echo "== uname"; uname -a
echo "== os"; grep -E '^(NAME|VERSION)=' /etc/os-release
echo "== virtualization"; systemd-detect-virt 2>/dev/null || echo unknown
echo "== lscpu"; lscpu
echo "== cpuinfo cpu0"; awk '/^$/{exit} {print}' /proc/cpuinfo
echo "== cpu frequency"
for c in /sys/devices/system/cpu/cpu[0-9]*; do
  echo "$(basename "$c") cur=$(cat "$c/cpufreq/scaling_cur_freq" 2>/dev/null || echo n/a) governor=$(cat "$c/cpufreq/scaling_governor" 2>/dev/null || echo n/a)"
done
echo "== clocksource"; cat /sys/devices/system/clocksource/clocksource0/current_clocksource
echo "== memory"; free -m
echo "== disk"; df -h /; lsblk -d -o NAME,SIZE,ROTA,MODEL 2>/dev/null
echo "== cgroup"; cat /proc/self/cgroup; cat /sys/fs/cgroup/cpu.max 2>/dev/null || true
echo "== pressure"; for r in cpu memory io; do echo "$r: $(head -1 /proc/pressure/$r 2>/dev/null || echo n/a)"; done
echo "== schedstat"; head -1 /proc/schedstat 2>/dev/null; sysctl kernel.sched_schedstats 2>/dev/null || true
echo "== loadavg"; cat /proc/loadavg
echo "== top processes"; ps -eo pid,pcpu,pmem,etime,comm --sort=-pcpu | head -15
echo "== running services"; systemctl list-units --type=service --state=running --no-pager --no-legend 2>/dev/null | awk '{print $1}' | tr '\n' ' '; echo
echo "== cloud azure"
curl -s --max-time 2 -H Metadata:true "http://169.254.169.254/metadata/instance/compute?api-version=2021-02-01" \
  | python3 -c 'import sys,json; d=json.load(sys.stdin); print({k: d.get(k) for k in ("vmSize","location","zone","platformFaultDomain","offer","sku","version")})' 2>/dev/null \
  || echo unavailable
echo "== cloud aws"
tok=$(curl -s --max-time 2 -X PUT http://169.254.169.254/latest/api/token -H "X-aws-ec2-metadata-token-ttl-seconds: 60" 2>/dev/null)
if [ -n "$tok" ]; then
  for k in instance-type placement/availability-zone; do
    echo "$k: $(curl -s --max-time 2 -H "X-aws-ec2-metadata-token: $tok" "http://169.254.169.254/latest/meta-data/$k")"
  done
else
  echo unavailable
fi
