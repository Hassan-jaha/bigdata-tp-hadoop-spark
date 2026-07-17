import os
import glob
import random
import time
import subprocess
import sys

SRC_DIR = "/root/csv_data"
STAGING_DIR = "/root/staging"
HDFS_TARGET = "/streaming_input"
INTERVAL = 60  # secondes entre deux générations

os.makedirs(STAGING_DIR, exist_ok=True)


def perturb_value(v):
    v = v.strip()
    try:
        x = float(v.replace(",", "."))
    except ValueError:
        return v
    delta = x * random.uniform(-0.02, 0.02)  # perturbation realiste +/-2%
    return f"{x + delta:.2f}".replace(".", ",")


def perturb_file(src_path, dst_path):
    with open(src_path, encoding="utf-8-sig") as fin, open(dst_path, "w", encoding="utf-8") as fout:
        header = fin.readline()
        fout.write(header)
        for line in fin:
            parts = line.rstrip("\r\n").split(";")
            if len(parts) < 3:
                continue
            new_parts = parts[:2] + [perturb_value(p) for p in parts[2:]]
            fout.write(";".join(new_parts) + "\n")


def run_once(iteration):
    files = sorted(glob.glob(os.path.join(SRC_DIR, "*.csv")))
    ts = int(time.time())
    for f in files:
        name = os.path.splitext(os.path.basename(f))[0]  # SOCxx
        out_path = os.path.join(STAGING_DIR, f"{name}_{ts}.csv")
        perturb_file(f, out_path)

    cmd = f"hdfs dfs -put -f {STAGING_DIR}/*_{ts}.csv {HDFS_TARGET}/"
    subprocess.run(cmd, shell=True, check=True)
    print(f"[iteration {iteration}] {len(files)} fichiers perturbes envoyes vers HDFS "
          f"({HDFS_TARGET}), timestamp={ts}", flush=True)


if __name__ == "__main__":
    n_iterations = int(sys.argv[1]) if len(sys.argv) > 1 else 5
    for i in range(1, n_iterations + 1):
        run_once(i)
        if i < n_iterations:
            time.sleep(INTERVAL)
    print("Generation terminee.", flush=True)
