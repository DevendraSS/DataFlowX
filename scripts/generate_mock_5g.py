#!/usr/bin/env python3
"""Generate a synthetic 5G/4G session-data JSON file for load-testing DataFlowX.

ALL identifiers (IMSI, IMEI, IPs, TEIDs) are randomly generated — this is fake
data, safe to share and commit. Matches the field shape of real session records.

The generator streams to disk and stops when the file reaches --target-mb, so
the output always fits under the API's upload cap.

Usage:
    python3 scripts/generate_mock_5g.py OUTPUT.json [--target-mb 150]

It also injects a small amount of "dirty" data on purpose:
  * ~1%   exact-duplicate rows   (exercises duplicate detection)
  * ~0.5% rows with a missing field (exercises invalid-row counting)
"""
import argparse
import json
import os
import random

# Fake MCC/MNC + operator sets (US-flavoured, matching the 4G->5G theme)
MCC_OPS = [
    (310, 260, "United States", "US", "T-Mobile USA"),
    (311, 480, "United States", "US", "Verizon Wireless"),
    (310, 410, "United States", "US", "AT&T Mobility"),
    (310, 120, "United States", "US", "Sprint"),
]
APPS = ["UDP", "HTTP", "QUIC", "DNS", "HTTPS"]


def _ipv6():
    return ":".join(f"{random.randint(0, 0xffff):04x}" for _ in range(8))


def _ipv4():
    return ".".join(str(random.randint(1, 254)) for _ in range(4))


def make_record(seq: int) -> dict:
    mcc, mnc, country, cc, op = random.choice(MCC_OPS)
    src6, dst6 = _ipv6(), _ipv6()
    sp, dp = random.randint(1024, 65000), random.randint(1024, 65000)
    proto = random.choice([6, 17])
    total_bytes = random.randint(200, 200000)
    pkts = random.randint(1, 1500)
    cr = random.randint(1_700_000_000_000_000_000, 1_800_000_000_000_000_000)
    is5g = random.random() < 0.6

    return {
        "Seq": seq, "HashIdx": 0,
        "TopicKey": f"{src6}+{dst6}+{sp}+{dp}+{proto}",
        "ASN_DEV_ID": f"ip-172-31-{random.randint(0,255)}-{random.randint(0,255)}",
        "ExpType": "NORMAL", "PayloadType": "NULL",
        "KPI_INT_AVG_BW": round(random.uniform(50, 9000), 3),
        "KPI_INT_BYTES": total_bytes,
        "KPI_INT_TIME": random.randint(1_000_000, 30_000_000_000),
        "KPI_INT_ACTIVE_AVG_BW": round(random.uniform(1e6, 5e7), 3),
        "KPI_INT_ACTIVE_BYTES": int(total_bytes * 0.95),
        "KPI_INT_ACTIVE_TIME": random.randint(1000, 300000),
        "KPI_INT_ID": 14, "CorrStatus": random.choice([True, False]),
        "InIPVer": 6, "InSrcIP": src6, "InDstIP": dst6,
        "InSrcPort": sp, "InDstPort": dp, "InProto": proto,
        "IPProto": "UDP" if proto == 17 else "TCP",
        "TEID": random.randint(1, 9_000_000), "Inner_TOS": 0,
        "OutSrcIP": _ipv4(), "OutDstIP": _ipv4(),
        "OutSrcPort": 2152, "OutDstPort": 2152, "OutProto": proto, "Outer_TOS": 0,
        "AppName": random.choice(APPS), "AppAttribute": "NULL",
        "AppProtocol": "NULL", "AppGroup": "NULL",
        "TotalBytes": total_bytes, "TotalPkts": pkts,
        "SessCrTime_ns": cr, "SessLSTime_ns": cr + random.randint(0, 200000),
        "PubTime_ns": cr + random.randint(200000, 50000000),
        "SessCrTime_ms": cr // 1_000_000, "SessLSTime_ms": cr // 1_000_000,
        "PubTime_ms": (cr + 50000000) // 1_000_000,
        "CalStartTime_ns": cr,
        "CalEndTime_ns": cr + random.randint(1, 30) * 1_000_000_000,
        "KPI_PKT_LOSS": random.randint(0, 5), "KPI_JITTER": random.randint(0, 50),
        "KPI_MIN_AVG_BW": random.randint(50, 300), "KPI_MAX_AVG_BW": total_bytes,
        "KPI_MIN_UP_LAT": 0, "KPI_MAX_UP_LAT": random.randint(0, 100),
        "KPI_MIN_DOWN_LAT": 0, "KPI_MAX_DOWN_LAT": random.randint(0, 100),
        "KPI_INT_AVG_UP_LAT": random.randint(0, 50),
        "KPI_INT_AVG_DOWN_LAT": random.randint(0, 50),
        "KPI_RETRANSMIT": random.randint(0, 10),
        "TR_TYPE": "5G-SA" if is5g else "4G-LTE",
        "IMSI": f"{mcc}{mnc:02d}{random.randint(0, 9999999999):010d}",
        "MCC": mcc, "MNC": mnc, "COUNTRY": country, "COUNTRY_CODE": cc,
        "MOBILE_NETWORK": op,
        "IMEI": f"{random.randint(10**14, 10**15 - 1)}",
        "APN": random.choice(["internet", "ims", "fast.t-mobile.com"]),
        "MSISDN": "NULL", "ECGI": "NULL", "NCELL_ID": "",
        "UE_IPv4_ADDR": _ipv4() if not is5g else "NULL",
        "UE_IPv6_ADDR": src6 if is5g else "NULL",
        "UE_IPv6_Prefix": 0 if is5g else -1,
        "RAT_TYPE": "NR" if is5g else "EUTRAN",
        "Direction": ("5G-SA " if is5g else "4G ") + random.choice(["Uplink", "Downlink"]),
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("output")
    ap.add_argument("--target-mb", type=float, default=150.0)
    args = ap.parse_args()

    limit = int(args.target_mb * 1024 * 1024) - 16  # leave room for closing "]"
    n = dups = nulls = 0
    written = 1  # opening "["
    prev = None

    with open(args.output, "w", encoding="utf-8") as f:
        f.write("[")
        first = True
        while True:
            if prev is not None and random.random() < 0.01:
                rec, dup = prev, True          # exact duplicate
            else:
                rec, dup = make_record(n + 1), False
                if random.random() < 0.005:    # inject a missing value
                    rec["TotalPkts"] = None
                    nulls += 1
            s = json.dumps(rec, separators=(",", ":"))
            add = len(s) + (0 if first else 1)
            if written + add > limit:
                break
            f.write(("" if first else ",") + s)
            written += add
            first = False
            prev = rec
            n += 1
            if dup:
                dups += 1
        f.write("]")

    size_mb = os.path.getsize(args.output) / 1024 / 1024
    print(f"Wrote {n:,} records to {args.output} ({size_mb:.1f} MB)")
    print(f"  exact-duplicate rows injected: {dups:,}")
    print(f"  rows with a missing field:     {nulls:,}")


if __name__ == "__main__":
    main()
