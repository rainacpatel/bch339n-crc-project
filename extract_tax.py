import os, re, sys, time
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.fs as pafs
import pyarrow.parquet as pq

BUCKET = "sra-pub-metadata-us-east-1"
PREFIX = "sra_tax_analysis_tool/tax_analysis/"
RUNS_FILE = "runs.txt"
OUT = "parts"
N_FILES = int(sys.argv[1]) if len(sys.argv) > 1 else None   # e.g. `python extract_tax.py 3` for a test
os.makedirs(OUT, exist_ok=True)

runs = sorted({l.strip() for l in open(RUNS_FILE) if re.match(r"^[SED]RR\d+$", l.strip())})
print(len(runs), "valid unique runs", flush=True)
run_array = pa.array(runs)

s3 = pafs.S3FileSystem(anonymous=True, region="us-east-1")
infos = s3.get_file_info(pafs.FileSelector(f"{BUCKET}/{PREFIX}", recursive=False))
paths = sorted(i.path for i in infos if i.type == pafs.FileType.File and i.size > 0)
if N_FILES:
    paths = paths[:N_FILES]
print(len(paths), "files to process", flush=True)

t0, done_now = time.time(), 0
for i, p in enumerate(paths):
    out = f"{OUT}/part_{i:04d}.parquet"
    if os.path.exists(out):
        continue                                   # resume: skip finished files
    d = ds.dataset(p, filesystem=s3, format="parquet")
    tbl = d.to_table(filter=pc.field("acc").isin(run_array))
    pq.write_table(tbl, out + ".tmp")
    os.rename(out + ".tmp", out)                   # file only appears once complete
    done_now += 1
    el = (time.time() - t0) / 60
    eta = el / done_now * (len(paths) - i - 1)
    print(f"{i+1}/{len(paths)} | {tbl.num_rows:,} rows | {el:.1f} min elapsed | ~{eta:.0f} min left", flush=True)

print("done")