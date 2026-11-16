"""Scale, time and compute-unit estimate for the Colab realization (00z, 2024-03 onward).

Inputs are EWC measurements (ewc-realization/REALIZATION_COST.md, 02_LONG_TERM_REALIZATION.md,
runbook 2026-10-26) and this session's Colab measurements. Everything else is an assumption, marked A.
Run: python3 -I scale_estimate.py
"""
import datetime as dt
import sys

# ---- workload ---------------------------------------------------------------
DATES = (dt.date(2026, 11, 2) - dt.date(2024, 3, 1)).days + 1      # 977, 00z only
CH = int(sys.argv[1]) if len(sys.argv) > 1 else 39   # channels realized; usage: scale_estimate.py [CHANNELS]
MSG = round(126_000 * CH / 39)      # messages per date (CH ch x 51 members x 65 steps); 126 k at 39 channels, EWC
READ_GB = 99.3 * CH / 39            # GRIB read per date, EWC at 39 channels, scaled by channel count
REG_GB = 16.8 * CH / 39             # written per date, 321x261 box, EWC at 39 channels, scaled
GLOBAL_FACTOR = 1_038_240 / 83_781  # global grid points / box points = 12.39
GLB_GB = REG_GB * GLOBAL_FACTOR     # A: same compression ratio as the box (0.40 of raw float32)

# ---- Colab and platform -----------------------------------------------------
RATE_STD = 0.08                     # units/hr, standard, measured
RATE_HM = 0.26                      # units/hr, high-mem, measured
MAX_VMS = 5                         # concurrent runtimes, measured (standard shape only)
SESSION_H = 12.0
USEFUL_H = 11.25                    # A: 12 h less ~10 min bootstrap and a safety margin
BALANCE = 599.41                    # units after the soak, measured

# ---- per-VM speed (messages per second per 2 vCPU standard VM) --------------
# MEASURED on 5 Colab runtimes (smoke test 2026-11-04, 10 worker processes, read + decode, NO write): 6.8-9.9 msg/s per
# worker process, i.e. ~16 msg/s per 2 vCPU runtime (80 msg/s for the five). That is ~3x below the 50 msg/s per VM first
# assumed from EWC's 21 ms CPU per message; at 16 msg/s a VM spends ~125 ms of CPU per message if CPU-bound (not yet
# confirmed which resource binds). Central = the measurement; pessimistic/optimistic are +/- guesses around it.
REG_PER_VM = {"pessimistic": 12, "central": 16, "optimistic": 30}
# Global adds compressing 12x more bytes (~+40 ms of CPU per message on these CPUs); decode dominates, so ~0.75x the speed.
GLB_RATIO = 0.75
# source.coop write rate, MB/s aggregate. Central is the measured Ceph->source.coop mirror (126.5 MB/s, 24 threads).
WRITE_MBPS = {"pessimistic": 60, "central": 126.5, "optimistic": 250}


def hours(n_vm, per_vm, writes_gb_total=0.0, write_mbps=None):
    cpu = DATES * MSG / (n_vm * per_vm) / 3600
    wr = writes_gb_total * 1000 / write_mbps / 3600 if write_mbps else 0
    return max(cpu, wr), cpu, wr


def show(name, per_vm_map, write_gb_date, rate, vms, wmap):
    print(f"\n{name}  ({vms} VMs, {rate} units/hr each)")
    print(f"  written: {write_gb_date * DATES / 1000:.1f} TB  ({write_gb_date:.0f} GB/date)")
    print("  case          msg/s/VM  wall h    days  CPU-bound h  write-bound h  VM-hours  sessions  units    ~USD")
    for k in ("pessimistic", "central", "optimistic"):
        pv = per_vm_map[k]
        w, cpu, wr = hours(vms, pv, write_gb_date * DATES, wmap[k])
        vmh = w * vms
        print(f"  {k:<13} {pv:>7.0f}  {w:>7.0f}  {w/24:>6.1f}  {cpu:>10.0f}  {wr:>12.0f}  {vmh:>8.0f}  {vmh/USEFUL_H:>8.0f}  {vmh*rate:>6.0f}  {vmh*rate*0.0999:>6.0f}")


print(f"channels {CH}; dates {DATES}; messages {DATES*MSG/1e6:.0f} M; GRIB read {DATES*READ_GB/1000:.1f} TB")
show("A. Global read and decode, 321x261 box stored (the EWC store), standard VMs", REG_PER_VM, REG_GB, RATE_STD, MAX_VMS, WRITE_MBPS)
glb = {k: v * GLB_RATIO for k, v in REG_PER_VM.items()}
show("B. GLOBAL realized (721x1440 float32), standard VMs", glb, GLB_GB, RATE_STD, MAX_VMS, WRITE_MBPS)

print("\nA, central case: wall time against number of VMs (units are the same: only the wall time changes)")
for n in (1, 2, 3, 4, 5):
    w = hours(n, REG_PER_VM["central"])[0]
    print(f"  {n} VM: {w:>5.0f} h = {w/24:>5.1f} d,  {w*n/USEFUL_H:>3.0f} sessions,  {w*n*RATE_STD:>3.0f} units")
print("  10 VMs would need a second account or a higher limit (not allowed to rotate accounts)")

print(f"\nOne daily date ({MSG//1000}k messages), central case")
for n in (1, 5):
    s = MSG / (n * REG_PER_VM["central"])
    print(f"  {n} VM: {s/60:.0f} min, {s*n/3600*RATE_STD:.3f} units (~${s*n/3600*RATE_STD*0.0999:.3f})")

print("\nEWC for comparison (measured rate, same channel count): 48 readers = 168 msg/s on 0.25 deg seasons ->",
      f"{DATES*MSG/168/3600:.0f} h for these {DATES} dates; ~{DATES*MSG/(168*1.9)/3600:.0f} h at 96 readers (EWC projection)")
central_h = hours(5, REG_PER_VM["central"])[0]
print(f"Balance {BALANCE} units; fraction used: A central {central_h*5*RATE_STD/BALANCE*100:.0f}%")
print(f"\nC. Virtual store only (refs, no realization): ~17 MB per 00z date -> {DATES*17/1000:.1f} GB total;"
      f" build 12-19 s per date -> {DATES*19/3600:.1f} h serial, 0 compute units")
