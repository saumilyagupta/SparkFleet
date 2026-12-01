# Evaluation day runbook

This is a 15-minute script. Run every command from `C:\Users\saumi\Desktop\IBD` in **PowerShell**.

The demo opens with the problem the cluster is built to solve — counting words in a large file — and only then shows the engineering around it: fault tolerance, high availability, scaling, and the audit trail.

**Every number in this document comes from a real run on the four lab machines.** Where a number is quoted, the command that produced it is directly above it, so you can reproduce it live.

---

## 0. Before you start (5 minutes, once)

### 0.1 Turn off Proton VPN

The VPN's kill switch blocks every non-tunnel socket to `172.22.68.0/24`. Symptoms:

- `connect to host 172.22.68.221 port 22: Permission denied`
- `WSAEACCES` in any Python error

Turn the VPN **off**, then wait ~10 seconds. Do not re-enable it during the demo.

### 0.2 Confirm direct connection

```powershell
.venv\Scripts\python -m clusterctl inventory list
```

Expected first line:

```
jump host: (direct)
```

If it says `jump host: QWERTY-GPU-clg`, the inventory is still routing through the bastion. Fix it:

```powershell
# open inventory.yaml and set:  jump_host: null
```

### 0.3 Check the cluster

```powershell
.venv\Scripts\python -m clusterctl status
```

Expected:

```
master: ALIVE  workers alive: 3  cores: 72  memory: 43932 MB
  system-01    172.22.68.221    master  up   spark-master=active spark-history=active
  system-02    172.22.68.216    worker  up   zookeeper=active spark-master=active spark-worker=active worker=ALIVE
  system-03    172.22.68.217    worker  up   zookeeper=active spark-worker=active worker=ALIVE
  system-04    172.22.68.218    worker  up   zookeeper=active spark-worker=active worker=ALIVE
```

If a worker is missing:

```powershell
.venv\Scripts\python -m clusterctl start
.venv\Scripts\python -m clusterctl status
```

### 0.4 Start the tunnels

Open a **second terminal** and leave it running:

```powershell
.venv\Scripts\python -m clusterctl tunnel
```

It prints:

```
http://localhost:18080  ->  master UI (system-01)
http://localhost:14040  ->  running job UI (driver on master)
http://localhost:18090  ->  standby master UI (system-02)
http://localhost:19080  ->  History Server (finished jobs)
http://localhost:18081  ->  worker UI (system-02)
http://localhost:18082  ->  worker UI (system-03)
http://localhost:18083  ->  worker UI (system-04)
```

> **⚠️ Which master UI is live? Check every time — it changes.**
> This cluster runs Spark HA with `recoveryMode=ZOOKEEPER`, so exactly one master is **ALIVE** and the other is **STANDBY**. The tunnel labels are by *role in the inventory*, **not** by current state:
>
> | Port | Machine | Live only when… |
> |---|---|---|
> | `:18080` | system-01 | system-01 is **ALIVE** |
> | `:18090` | system-02 | system-02 is **ALIVE** |
>
> The STANDBY master's UI always reports **0 workers**. We watched the election flip between the two during testing, so never assume — run this first:
> ```powershell
> .venv\Scripts\python -m clusterctl ha
> ```
> Then use the port belonging to the machine that prints **ALIVE**. If the evaluator sees a "master UI with 0 workers", you are on the standby.

### 0.5 Start the dashboard

Open a **third terminal** and leave it running:

```powershell
.venv\Scripts\python -m clusterctl dashboard
```

It prints a URL with a token:

```
clusterctl dashboard: http://127.0.0.1:8765/?token=<random>
```

Open that link. The token is required; a bare `http://127.0.0.1:8765` returns 401.

### 0.6 Browser tabs, in this order

1. Dashboard — `http://127.0.0.1:8765/?token=...`
2. Master UI — `http://localhost:18090` (or whichever is ALIVE)
3. Job UI — `http://localhost:14040` (empty until a job runs; that is normal)
4. History Server — `http://localhost:19080`

![The full dashboard](images/dashboard-full.png)
*The dashboard as the evaluator sees it: cluster status, live load, physical nodes, Word Count, failure recovery, scaling, job history, and the audit log on one page.*

---

## 1. The problem: Word Count (start here)

### 1.1 State the problem

> *"We have text too big to comfortably count on one machine, and we need the count to be exact. So we built a 4-machine Spark cluster and wrote a distributed Word Count. Everything else in this demo exists to make that count trustworthy."*

Show the job source, `jobs/wordcount.py`:

```
textFile → flatMap(tokenize) → map(word, 1) → reduceByKey(+) → sortBy
```

Say:

- `reduceByKey` is the **shuffle boundary**, so the job runs as **2 stages**.
- Tokenizer is `[a-z0-9]+(?:'[a-z0-9]+)*` on lower-cased text, so `don't` stays one word.

### 1.2 The baseline: one machine, no Spark

This is the honest "before" number. Run it on the master with plain Python:

```powershell
ssh -i keys/control_ed25519 -o IdentitiesOnly=yes -o UserKnownHostsFile=keys/known_hosts ibd-team2-01@172.22.68.221 "cd /opt/spark-data/jobs && time python3 local_count.py /opt/spark-data/input/corpus-2000mb.txt > /tmp/local2000.tsv"
```

Measured output:

```
real    1m53.558s
```

> *"Two gigabytes, one machine, one core, almost two minutes."*

`jobs/local_count.py` writes the **exact same format and ordering** as the distributed job — `count` descending, then `word` ascending, `\n` line endings. That is what makes the next step a byte-level comparison and not a vibe check.

### 1.3 The distributed run

```powershell
.venv\Scripts\python -m clusterctl run --input corpus-100mb.txt --partitions 72 --top 10
```

Measured output:

```
[system-01] WORDCOUNT_DONE app_id=app-20261201121356-0000 driver=cselab2pc36
[system-01] input=file:///opt/spark-data/input/corpus-100mb.txt partitions=72 executors=3
[system-01] total_words=25327776 distinct_words=99 elapsed_s=6.6
[system-01] output=/opt/spark-data/output/wordcount-20261201-121356.tsv
[system-01] top 10:
[system-01]      4893021  the
[system-01]      2448671  of
[system-01]      1630966  and
[system-01]      1222605  to
[system-01]       978175  in
[system-01]       815152  a
[system-01]       698275  is
[system-01]       611424  that
[system-01]       544668  for
[system-01]       490205  it
result saved to C:\Users\saumi\Desktop\IBD\results\wordcount-20261201-121356.tsv
```

Point at the three numbers that matter:

| Field | Value | What it proves |
|---|---|---|
| `executors=3` | 3 executors | one per worker machine — really distributed |
| `partitions=72` | 72 partitions | 72 cores, 24 per machine |
| `total_words=25327776` | 25,327,776 | the answer |

While it runs (~7 s), switch to **`localhost:14040`** and show the **Executors** tab: three executors on three different IPs. Also show **Stages**: two stages, because of the shuffle.

### 1.4 Proof the answer is correct

This is the part an evaluator will actually probe. Count the same file on one machine and compare bytes:

```powershell
ssh -i keys/control_ed25519 -o IdentitiesOnly=yes -o UserKnownHostsFile=keys/known_hosts ibd-team2-01@172.22.68.221 "cd /opt/spark-data/jobs && time python3 local_count.py /opt/spark-data/input/corpus-100mb.txt > /tmp/local100.tsv && cmp /tmp/local100.tsv /opt/spark-data/output/wordcount-20261201-121356.tsv && echo IDENTICAL && sha256sum /tmp/local100.tsv /opt/spark-data/output/wordcount-20261201-121356.tsv"
```

Measured output:

```
real    0m5.045s
IDENTICAL
12af4f834e0941eb82ec0da18d6ada472f7d0fb353c93781c4083fe6eb5a79ce  /tmp/local100.tsv
12af4f834e0941eb82ec0da18d6ada472f7d0fb353c93781c4083fe6eb5a79ce  /opt/spark-data/output/wordcount-20261201-121356.tsv
```

The two files have the **same SHA-256**. `cmp` compares byte for byte. The cluster did not approximate anything.

> *"A distributed job is only useful if it gives the same answer as the simple one. That's what we check, every run."*

The dashboard's **Word Count** panel shows the same ✓ **identical to single-machine count** badge automatically.

### 1.5 Where the cluster actually pays off

At 100 MB the job is small, and the fixed cost — starting executors, scheduling, shuffle, collect — dominates. The single machine takes 5 s; the cluster takes 6.6 s. **That is not a failure of the cluster; it is Amdahl's law**, and it is worth saying out loud before the evaluator notices it.

The win appears at size. Run the scaling benchmark:

```powershell
.venv\Scripts\python -m clusterctl bench --sizes 100,500,1000,2000 --repeats 3
```

This takes roughly **20–25 minutes** (36 runs). If time is short, use the quick subset first and quote the full table already in `docs/ADVANCED.md` §2:

```powershell
.venv\Scripts\python -m clusterctl bench --sizes 2000 --repeats 1
```

Measured results across all sizes (27 Nov 2026, 36 runs, every output matching the single-machine count):

| Input | 1 worker | 2 workers | 3 workers | Speedup (3 w) | Efficiency |
|---|---|---|---|---|---|
| 100 MB | 9.1 s | 10.0 s | 8.7 s | 1.05× | 35% |
| 500 MB | 13.2 s | 12.2 s | 9.7 s | 1.36× | 45% |
| 1000 MB | 22.5 s | 17.5 s | 11.1 s | 2.03× | 68% |
| 2000 MB | 39.0 s | 28.1 s | 17.1 s | **2.28×** | **76%** |

> *"Same fixed overhead, more parallel work. On 2 GB, three machines finish in 17.1 s against 39 s on one machine — 2.28×, at 76% efficiency. Efficiency stays below 100% because of coordination and the shuffle crossing the network."*

Compare against the 113.5 s pure-Python baseline: **Spark on 3 machines is roughly 6.6× faster than plain Python on one**, and the numbers are identical.

---

## 2. Failure recovery — losing a worker mid-job

> *"The cluster is not just faster. If a machine dies while a job is running, the answer must still be correct — 24 cores disappear and the job finishes anyway."*

### 2.1 Run the demo

```powershell
.venv\Scripts\python -m clusterctl demo failure --input corpus.txt
```

It takes about **2 minutes** and does three things:

1. a clean **baseline** run on 3 workers / 72 cores
2. a **slowed-down** run (12 s per partition) so there is time to watch
3. after ~3 s, `systemctl stop spark-worker` on the busiest worker

### 2.2 Watch it live

While it runs, keep **the ALIVE master UI** on screen (`localhost:18090` on the current election):

- the killed worker moves to **DEAD** in the worker table
- **Cores in use** drops from **72 → 48**
- the application keeps running

Optionally show `localhost:14040` → **Stages**, where failed tasks appear, then succeed as attempt 1.

### 2.3 What the run proves

Measured from `results/demo-<stamp>.json`:

```json
{
  "victim":        { "name": "system-02", "ip": "172.22.68.216" },
  "partitions":    72,
  "identical":     true,
  "baseline":  { "sha256": "12af4f834e0941eb82ec0da18d6ada472f7d0fb353c93781c4083fe6eb5a79ce" },
  "recovered": { "sha256": "12af4f834e0941eb82ec0da18d6ada472f7d0fb353c93781c4083fe6eb5a79ce" }
}
```

Timeline from the same file:

| t (s) | event |
|---|---|
| 0.6 | baseline: clean run on 3 workers / 72 cores |
| 12.5 | job started (72 partitions, 6000 ms/partition) |
| 15.4 | tasks running on system-02; injecting failure |
| 16.8 | stopped `spark-worker` on system-02 |
| 20.4 | master reports system-02 no longer ALIVE; **job continues on survivors** |
| 32.6 | job finished despite the failure |
| 32.6 | result identical to baseline: **True** |
| 36.9 | system-02 re-registered with the master |

> *"The recovery and the baseline hash are the same. The failure changed the duration, not the answer."*

### 2.4 Explain why it recovered

- **Detection** — the RPC connection to the executor dropped.
- **Task retry** — each lost task re-ran as attempt `.1` on a live executor (`Starting task N.1` in the driver log).
- **Lineage** — the lost partitions were recomputed from the input file, which is on every node.
- **Determinism** — recomputation yields the same values, so the final answer is unchanged.
- **Rejoin** — the worker restarted and the cluster returned to 72 cores.

Confirm the cluster is whole again:

```powershell
.venv\Scripts\python -m clusterctl status
```

---

## 3. Master high availability — losing the master

> *"One master is a single point of failure. We run a ZooKeeper ensemble and a standby master, so losing the master does not stop the cluster."*

### 3.1 Show the current election

```powershell
.venv\Scripts\python -m clusterctl ha
```

Shape of the output (which master is ALIVE depends on the current election):

```
master HA: ENABLED   master URL: spark://172.22.68.221:7077,172.22.68.216:7077
  master     system-01   172.22.68.221   ALIVE       workers=3
  master     system-02   172.22.68.216   STANDBY     workers=0
  zookeeper  system-02   172.22.68.216   follower
  zookeeper  system-03   172.22.68.217   follower
  zookeeper  system-04   172.22.68.218   leader
```

Point at the pairing: exactly one `ALIVE`, exactly one `STANDBY`, three ZooKeeper nodes with one **leader** and two **followers**. A 3-node ensemble keeps a majority if one node is lost.

### 3.2 Run the failover

```powershell
.venv\Scripts\python -m clusterctl demo master-failover
```

Takes about **3 minutes**:

1. starts a Word Count
2. `systemctl stop spark-master` on the **ALIVE** master
3. ZooKeeper's session expires; the standby wins the election and becomes **ALIVE**
4. workers and the running application re-register with the new master
5. **the job finishes, identical**
6. the old master restarts and comes back as **STANDBY**

Measured (27 Nov): system-02 was stopped at +18.9 s; ZooKeeper elected **system-01**, **ALIVE 33 s later while the job was still running**; the job finished at +144 s; a brand-new application then ran on the new master at +157 s. Both results identical.

> *"HA protects the master service, not the driver. The driver still runs in client mode on system-01 — PySpark standalone has no cluster deploy mode. In production the driver would live on a separate gateway."*

Say that limit before you are asked.

### 3.3 Confirm afterwards

```powershell
.venv\Scripts\python -m clusterctl ha
```

The roles will have swapped. **Re-run `clusterctl ha` and re-check which port holds the ALIVE master UI** before continuing — the tab you were using is now the standby.

---

## 4. The rest of the system

### 4.1 Physical machines — the hard requirement

![The cluster at a glance](images/dashboard-cluster.png)
*What to point at: master ALIVE, 3/3 workers, 72 cores, four physical nodes, and the bare-metal badge.*

```powershell
.venv\Scripts\python -m clusterctl facts
```

Measured output:

```
  system-01   172.22.68.221   master  host=cselab2pc36  virt=none  HP HP Pro Tower 280 G9 E PCI Desktop PC
              13th Gen Intel(R) Core(TM) i7-13700 x24 | 15.3 GB | Ubuntu 24.04.3 LTS | openjdk 17.0.21.1
  system-02   172.22.68.216   worker  host=cselab4pc27  virt=none  ...
  system-03   172.22.68.217   worker  host=cselab4pc34  virt=none  ...
  system-04   172.22.68.218   worker  host=cselab4pc25  virt=none  ...
4/4 nodes report virtualization 'none' (bare metal)
```

Show it live on a machine too:

```powershell
ssh -i keys/control_ed25519 -o IdentitiesOnly=yes -o UserKnownHostsFile=keys/known_hosts ibd-team2-01@172.22.68.221 "hostname; systemd-detect-virt; systemctl status spark-master --no-pager | head -5"
```

Measured output:

```
cselab2pc36
none
● spark-master.service - Apache Spark standalone master (managed by clusterctl)
     Active: active (running) since Tue 2026-12-01 11:32:36 IST
```

> *"`systemd-detect-virt` prints `kvm`, `vmware` or `docker` inside a VM or container. All four print `none`."*

### 4.2 Live load

```powershell
.venv\Scripts\python -m clusterctl monitor
```

Samples every machine every 3 s — CPU, memory, load average, Spark cores. Run it **during** a Word Count and the workers jump to 24 cores each, then drop back. `Ctrl+C` to stop.

The dashboard's **Live load** panel shows the same data.

### 4.3 Security: vault, keys, audit log

Passwords exist only in an encrypted vault; logins after bootstrap use keys only.

```powershell
.venv\Scripts\python -m clusterctl vault list
```

Measured:

```
  system-01  (password stored)
  system-02  (password stored)
  system-03  (password stored)
  system-04  (password stored)
```

```powershell
.venv\Scripts\python -m clusterctl keys list
```

Measured:

```
active   control  laptop       SHA256:+j8mw29...Hz59g  on: system-01, system-02, system-04, system-03
active   node     system-02    SHA256:+s64raz...nFIU   on: -
active   node     system-04    SHA256:W75dRYC...ElEtg4 on: -
active   node     system-03    SHA256:75V9kKM...2ltPZs on: -
active   node     system-01    SHA256:UTIQV89...kVkPhg on: system-04, system-03, system-02
```

```powershell
.venv\Scripts\python -m clusterctl keys audit
```

Prints the append-only JSON log: `key_registered`, `key_installed`, `key_revoked`.

Say:

- Vault: **scrypt** (N=2^15, r=8, p=1) → **Fernet** (AES-128-CBC + HMAC-SHA256).
- Each node makes **its own** key; the private key never leaves the node.
- `keys/known_hosts` pins each node's host key — a changed key is **rejected**, not accepted.
- The whole stack is **direct SSH**; when a jump host is used, it is `direct-tcpip` (same as `ssh -J`), so node passwords never appear on it.

### 4.4 Job history and the History Server

```powershell
.venv\Scripts\python -m clusterctl history
```

Measured output (abridged):

```
  app-20261201121619-0002    FINISHED  cores=48     17.2s  WordCount-failure-20261201-121607
  app-20261201121607-0001    FINISHED  cores=72      8.6s  WordCount-baseline-20261201-121607
  app-20261201121356-0000    FINISHED  cores=72      6.9s  WordCount-wordcount-20261201-121356
```

Note the **48 cores** on the failure run against **72** on the clean ones — the lost worker is visible in history. The `app-2026112800xxxx` entries are the 36 benchmark runs.

Then open **`http://localhost:19080`** — the History Server keeps every finished application, including the failure runs with their failed and retried task attempts.

> *"The live UI on 4040 disappears when a job ends. The History Server keeps every run auditable."*

### 4.5 Advanced fault scenarios

Each checks its result byte for byte and puts the cluster back.

**Shuffle failure** — kill a worker while the reduce stage is reading its shuffle output (~2 min):

```powershell
.venv\Scripts\python -m clusterctl demo shuffle
```

Expected log evidence: `FetchFailed`, `Resubmitting ShuffleMapStage 0 ... due to fetch failure`, `Resubmitted ShuffleMapTask`.

> *"Task retry isn't enough here — the data the task needs is gone. Spark walks the lineage back across the stage boundary."*

Measured: system-02 killed 0.7 s into the reduce stage → 14 `FetchFailed` lines, 1 stage resubmission, finished in 51 s, identical.

**Straggler / speculative execution** — throttle a worker with a real cgroup quota (~2 min):

```powershell
.venv\Scripts\python -m clusterctl demo straggler
```

Uses `systemctl set-property --runtime spark-worker CPUQuota=100%`, not fake sleeps. The quota is always removed in a `finally` block.

Measured: 2 GB, 432 partitions, **97 tasks marked speculatable**, **64 speculative copies won**, 36.9 s against 17.1 s healthy, identical result.

> *"Fault tolerance isn't only crashes. A slow disk or a noisy neighbour would hold the whole job back. Speculation hides it."*

**Cascade** — two workers die (~2 min):

```powershell
.venv\Scripts\python -m clusterctl demo cascade
```

Measured: system-02 stopped at +5.7 s, system-03 at +28.8 s → 2 lost executors, 48 lost tasks, finished on system-04 alone at +111 s, identical.

### 4.6 Count **your own** file

This is the "show me with a file I bring" path. Any text file works.

**Step 1 — push it to every node**

```powershell
.venv\Scripts\python -m clusterctl data push data\myfile.txt
```

Measured output for a 3-line test file:

```
[system-01] uploading myfile.txt (0.0 MB)
[system-01] data push: present on master
[system-04] data push: copied from master over LAN
[system-02] data push: copied from master over LAN
[system-03] data push: copied from master over LAN
/opt/spark-data/input/myfile.txt
```

The laptop uploads **once** to the master. The master then fans it out to the workers over the cluster LAN using its own node key. Every node must hold a copy because Spark reads `file:///...` from wherever each task lands — there is no HDFS to fall back on.

**Step 2 — count it**

```powershell
.venv\Scripts\python -m clusterctl run --input myfile.txt --partitions 4 --top 10
```

Measured output on the same file:

```
total_words=18 distinct_words=12 elapsed_s=2.2
executors=2
           5  the
           2  dog
           2  fox
           1  and
           1  brown
```

Hand-check: the file was `the quick brown fox jumps over the lazy dog / the dog sleeps and the fox runs / the end`. `the` appears 5 times, `dog` and `fox` twice each, 18 words and 12 distinct — **the cluster's answer matches a manual count**.

**Do it all from the dashboard instead**, no typing a file path into a shell:

1. **Push data** panel → *local file (project dir)* → `data/sample.txt` → **Push data**
2. **Run Word Count** panel → *input name* → `sample.txt` → **Run Word Count**
3. The result appears in the **Word Count** panel with the top-20 chart and the ✓ identical badge

**Generate a large corpus** if you want a size demo:

```powershell
.venv\Scripts\python -m clusterctl data generate --size-mb 500
.venv\Scripts\python -m clusterctl run --input corpus-500mb.txt --partitions 72
```

`data generate` creates a fixed-seed corpus on the master, copies it to the workers, and also computes a single-machine reference count.

**Clean up generated corpora** when done:

```powershell
.venv\Scripts\python -m clusterctl data clean
```

### 4.7 Adding a machine is one line

```powershell
.venv\Scripts\python -m clusterctl inventory add system-05 172.22.68.219 ibd-team2-05
.venv\Scripts\python -m clusterctl up --limit system-05
```

Say: *"adding a machine is one line and one command — the same code path that built these four."*

### 4.8 A second, independent cluster

No extra hardware needed (~30 s):

`init` prompts interactively for a vault master password (≥8 characters), so run it **yourself** in a terminal rather than through a script:

```powershell
$env:CLUSTERCTL_HOME = "C:\Users\saumi\Desktop\IBD-second"
.venv\Scripts\python -m clusterctl init
```

The new root gets **its own** control key, inventory and vault — neither root can see or act on the other.

> To run it unattended, put the master password in `C:\Users\saumi\Desktop\IBD-second\.vault-pass`, or set `$env:CLUSTERCTL_VAULT_PASSWORD`. `init` checks the environment variable first, then the password file, and only then prompts.

> *"A cluster is a folder. The system is not tied to these four machines."*

Remove the variable afterwards:

```powershell
Remove-Item Env:\CLUSTERCTL_HOME
```

### 4.9 Evidence report

```powershell
.venv\Scripts\python -m clusterctl evidence
```

Writes `results\evidence-<stamp>.html` — one offline page with status, topology, machine facts, Word Count, recovery, scaling, job history and setup. Open it and **print to PDF** as a submission artefact.

The topology renders the control laptop connecting **directly** to the master; there is no jump-host box when `jump_host` is null.

### 4.10 Dashboard actions

![The dashboard operations panel and its live log](images/dashboard-operations.png)
*Every step is a button, and the live log underneath prints the command, the host it ran on, and the driver output.*

Everything above exists as a dashboard button: **Run Word Count now**, **Run failure demo now**, **Generate evidence report**, plus the vault, key registry, audit log and live log panels.

If an action reports **"vault locked"**, unlock it in the **Vault** panel — the master password is in `.vault-pass` — or use the CLI command instead.

---

## 5. Timing plan

| # | Section | Time |
|---|---|---|
| 0 | Pre-flight (done before the evaluator arrives) | 5 min |
| 1 | **Word Count problem**, baseline, distributed run, byte-identical proof | 5 min |
| 2 | Failure recovery | 3 min |
| 3 | Master HA | 3 min |
| 4 | Physical proof, security, history | 2 min |
| 4.5 | One advanced fault scenario, if time | 2 min |

The scaling benchmark is **not** in the live plan — it takes ~20 minutes. Quote its table and show the dashboard **Scaling benchmark** panel instead, keeping a full run for the day before.

---

## 6. If something goes wrong

| Problem | What to do |
|---|---|
| Every connection fails with `Permission denied` / `WSAEACCES` | Proton VPN kill switch is on. Turn the VPN off. |
| `inventory list` shows a jump host | Set `jump_host: null` in `inventory.yaml`. |
| A worker is not ALIVE | `clusterctl start`, then `clusterctl status`. A powered-off machine still leaves the cluster running on the others — good material for the fault-tolerance story. |
| The master UI shows **0 workers** | You are on the **STANDBY**. Run `clusterctl ha` and use the port for the `ALIVE` master (18080 = system-01, 18090 = system-02). |
| `localhost:18080` shows something else entirely | Another program owns the port. The `tunnel` terminal prints the port it actually bound. |
| `localhost:14040` says "not available" | No job is running. Start Word Count or the demo first. |
| `localhost:19080` says "not available" | The History Server is stopped. `clusterctl start --limit system-01`. |
| Dashboard returns 401 | The URL needs the token: `http://127.0.0.1:8765/?token=...`. |
| A dashboard action says "vault locked" | Unlock in the **Vault** panel (password in `.vault-pass`), or use the CLI. |
| `demo` fails partway | `clusterctl status`; restart the victim with `clusterctl start --limit system-02`; run the demo again. |
| Completely offline | Show the recorded evidence in `docs/evidence/`: `dashboard.png`, `evidence-report.html`, `failure-demo.md`, `failure-demo-driver.log`. They are committed, so they also work from GitHub. |

---

## 7. Day-before checklist

- [ ] Proton VPN off; `clusterctl inventory list` prints `jump host: (direct)`
- [ ] `clusterctl status` shows 3/3 workers
- [ ] `clusterctl ha` known — note which master is ALIVE and its UI port
- [ ] `clusterctl run --input corpus-100mb.txt --partitions 72` shows `total_words=25327776`
- [ ] The SHA-256 of cluster output equals the single-machine count (`cmp` → `IDENTICAL`)
- [ ] `clusterctl demo failure --input corpus.txt` prints `identical: True`
- [ ] `clusterctl evidence` produced a report; open it and **print to PDF** as a backup
- [ ] Dashboard opens and every panel shows data
- [ ] `systems.json` deleted from disk (passwords already in the vault); `.vault-pass` backed up
- [ ] A second terminal is ready for `tunnel`, a third for `dashboard`
