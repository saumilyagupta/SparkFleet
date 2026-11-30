# Presentation script — SparkFleet

**Course:** IBD (Introduction to Big Data), Group Project · **Team:** 2
**Title:** Implementation of a Spark Cluster and the Word Count Problem
**Evaluation:** 30 November 2026 · **Talk length:** 12 minutes, plus 3 minutes of questions
**Deck:** `tmp_ppt/deck_work.pptx` (18 slides)

> **Before the talk, the team must fill in:** on slide 1 and slide 18, replace `[Member 1]` to `[Member 4]`, their roll numbers, and `[Professor name]` with the real names. Nothing else in this script needs editing.

Every number below is taken from a file in this repository; the source of each figure is listed in the cheat-sheet at the end. Where a number is a design decision rather than a measurement, the script says so.

---

## Slide 1 — Implementation of a Spark Cluster and the Word Count Problem

**Time:** 0:00–0:30 (30 s)

**Say:**
Good morning. We are Team 2, and our project is the implementation of a Spark cluster and the Word Count problem. [Member 1], [Member 2], [Member 3], [Member 4]; we were guided by [Professor name].

We built a real Apache Spark cluster on four physical lab PCs, ran Word Count on it, and then tried to break it on purpose — killing machines while a job was running and checking whether the answer still came out right.

In the next twelve minutes we will show the setup, the code, the measured results, and what happened when a worker died mid-job.

**Do:** Stand at the left of the screen, hands free. Read the title once, then the four names, then advance to slide 2. Do not read the repo URL aloud.

**If asked:** "Which one is the master?" — system-01, 172.22.68.221; the other three are workers.

**If asked:** "Were these virtual machines?" — No; they are four separate desktop PCs, and we checked that with `systemd-detect-virt`, which reports none on all four.

---

## Slide 2 — Project Objective

**Time:** 0:30–1:05 (35 s)

**Say:**
These are the four requirements we were given, and the whole talk follows this order.

First, build a Spark cluster across separate physical machines — not virtual machines, not one machine running everything. Second, implement Word Count and run it on that cluster. Third, demonstrate the working system and explain the setup and the code. Fourth, fail a worker during a job and explain how Spark recovered.

Requirement four is the interesting one, because it is the only part where you have to prove something rather than just show something.

**Do:** Point at each card in turn as you name it — 01 top-left, 02 top-right, 03 bottom-left, 04 bottom-right. Tap the fourth card twice.

**If asked:** "Did you do anything beyond the brief?" — Yes: automated setup, a scaling benchmark of 36 runs, four extra fault scenarios, and master high availability; slides 13 and 15 cover those.

---

## Slide 3 — What is Apache Spark?

**Time:** 1:05–1:55 (50 s)

**Say:**
Spark is an open-source engine that splits a large processing job into small tasks and runs them in parallel across many machines. The data itself lives in what Spark calls an RDD, a resilient distributed dataset: an immutable collection cut into partitions, where each partition is one slice of the data. A partition is the unit of work — one task processes one partition.

Three properties matter for this project. In-memory processing: Spark keeps intermediate results in RAM instead of writing them to disk after every step, which is the design idea behind it being much faster than Hadoop MapReduce — that is a claim from the literature, not something we benchmarked. Distributed: each partition is processed on a different machine at the same time. Fault tolerant: Spark does not keep copies of your data; it remembers the recipe that produced each partition, and that recipe is called lineage.

That third point is the one to remember, because it is the reason slide 15 works at all: if a machine dies, Spark can cook the lost partition again from the recipe instead of from a backup.

**Do:** Point at the three cards in order: in-memory, distributed, fault tolerant. When you say "lineage", point at the word on the slide and hold there for a second.

**If asked:** "Where is the data actually stored?" — In our setup, in a text file on each node's local disk, read into memory by Spark; we do not use HDFS, and slide 4 explains how the input gets to every node.

---

## Slide 4 — Cluster Architecture

**Time:** 1:55–2:50 (55 s)

**Say:**
Here is the shape of the system. On the left is our control laptop, which runs our tool `clusterctl` and the dashboard; it is never part of the cluster. The laptop cannot reach the lab network directly, so all of its SSH traffic goes through a jump host, and each session to a machine is encrypted end to end.

Inside the lab there are four machines on one network. system-01 is the master and also runs the driver — the process that holds our Word Count program, splits it into tasks and collects the answer. system-02, -03 and -04 are workers; a worker is a machine that offers CPU and memory. On each worker, Spark starts an executor, which is the process that actually runs the tasks.

The numbers to read off the drawing: the master talks to workers on port 7077, the master's web UI is 8080, each worker's UI is 8081. In client mode the executors connect back to the driver on port 7078, and shuffle blocks move between executors on port 7079, because a shuffle — the step where data has to be regrouped by key across machines — happens over the network.

**Do:** Move the pointer along the arrows: laptop, jump host, then the LAN box. Circle the master box once, then sweep across the three workers. Finish on the "No HDFS — input copied to every node" note at the bottom, because slide 5 and the fault experiments depend on it.

**If asked:** "Why is the laptop not the master?" — The brief asked for a cluster on physical lab machines; our tool also refuses to make the laptop the master, so a missing laptop can never take the cluster down.

**If asked:** "Why no HDFS?" — Four machines, no shared storage requirement, and copying the input to a fixed path on each node was simpler; the trade-off is that a task cannot be scheduled where its data already lives, which we list as future work.

---

## Slide 5 — Our Hardware and Software

**Time:** 2:50–3:25 (35 s)

**Say:**
All four machines are identical: HP Pro Tower 280 G9 desktops, an Intel i7-13700 with 24 threads, and 15.3 GB of RAM each. The master is 172.22.68.221 and the three workers are .216, .217 and .218 — those IPs are in our report, so they are safe to say.

The roles are stacked. system-01 is master plus driver plus the History Server; system-02 is a worker and also the standby master; system-02, -03 and -04 all run ZooKeeper, which we come back to on slide 15.

The software is identical on every node: Ubuntu 24.04, Spark 3.5.10 built for Hadoop 3, OpenJDK 17 and Python 3.12. Identical Python versions are not a detail — PySpark fails if the driver and the executors disagree on the Python version, so our setup tool checks that across all four machines.

**Do:** Point along the table rows, then at the four software tiles underneath. Do not read every cell; say the roles and the three version numbers.

**If asked:** "Is 24 cores 24 physical cores?" — It is an i7-13700 reporting 24 threads, and Spark is configured to use all 24 per worker, which is where the 72 executor cores come from.

---

## Slide 6 — Setup Steps

**Time:** 3:25–4:05 (40 s)

**Say:**
This is the setup in eight steps, and we deliberately automated all of it, so that rebuilding the cluster is one command rather than an afternoon of typing.

Steps one and two: put all four machines on one network, then set the hostnames and write them into `/etc/hosts` so every machine can resolve every other machine by name. Step three: the same Java and Python on every machine. Step four: passwordless SSH from the master to every worker, because Spark's own start scripts fan out over SSH.

Steps five to eight: install Spark 3.5.10 with its SHA-512 checksum verified, generate the configuration files from templates, open the firewall if it is active, and start the services. Our services are systemd units, `spark-master` and `spark-worker`, and both are set to restart on failure — so a rebooted machine comes back on its own, but a deliberate stop stays stopped, which is exactly what the failure demo needs.

The pitfall worth naming is step two. Ubuntu maps a machine's hostname to the loopback address 127.0.1.1, and if you leave that in place Spark binds to loopback and no worker can reach it. Setting `SPARK_LOCAL_IP` to the real LAN address is the fix, and it is on the next slide.

**Do:** Walk the numbered circles 1 to 4 down the left column, then 5 to 8 down the right. Pause on step 4 and say "passwordless SSH" before moving on.

**If asked:** "How long does this take?" — One command, `clusterctl up`, runs bootstrap, provisioning, start and verification; adding a fifth machine is one inventory line plus `up --limit node-05`.

---

## Slide 7 — Configuration Files

**Time:** 4:05–4:50 (45 s)

**Say:**
Three files carry the configuration, and they are generated from templates on every node, so they cannot drift apart.

On the left, `conf/spark-env.sh`. The important line is `SPARK_LOCAL_IP`, which is different on each machine: it is that machine's LAN address, and it exists precisely to stop Spark binding to the 127.0.1.1 loopback entry. The same file sets the master host and port, the worker and master UI ports, and the worker's work and log directories.

Top right, `/etc/hosts`, in a managed block that our tool writes and can rewrite. It maps the four hostnames to the four IPs, and `system-01` also carries the alias `spark-master`.

Bottom right, `spark-defaults.conf`. Two lines to notice. `spark.master` lists both master URLs — .221 and .216 — which is the high-availability setup from slide 15. And `spark.task.maxFailures` is 4, which means a task may be retried four times before the job gives up; that line is why losing a worker does not lose the job. The driver host is pinned to system-01, because in client mode the executors have to connect back to it.

**Do:** Point at the `SPARK_LOCAL_IP` line first, then the `/etc/hosts` block, then `spark.master` and `spark.task.maxFailures`. Skip the ZooKeeper lines with a wave: "those are for slide 15".

**If asked:** "What happens if you edit these by hand?" — The next `provision` overwrites them; the header says so, and that is deliberate so the templates stay the single source of truth.

---

## Slide 8 — The Cluster is Running

**Time:** 4:50–5:25 (35 s)

**Say:**
This is the cluster actually running, from our dashboard. The master is ALIVE and all three workers are ALIVE, which gives us 72 executor cores and 42.9 GB of executor memory across three machines.

The right-hand side is the proof that these are four physical PCs and not a virtualised demo: each worker reports its own LAN IP, and `systemd-detect-virt` reports none on every one of them. Inside a virtual machine or a container that command prints kvm, vmware or docker.

If you want this live rather than as a screenshot, this is the first place we switch to the dashboard — it is the same picture, updating every three seconds.

**Do:** Point at the worker list in the image, then at the two tiles on the right. If the live dashboard is available, switch to it here and point at the status row; keep it on a second screen for the rest of the talk.

**If asked:** "How do you know the workers are alive right now?" — `clusterctl status` reads the master's own JSON endpoint and prints master ALIVE, workers alive 3, cores 72, memory 43,932 MB.

**If asked:** "Can you show the Spark UI?" — Yes: the master UI is on port 8080 on the master, forwarded to localhost 18080 through the tunnel; the job UI appears on 14040 while a job runs.

---

## Slide 9 — How Word Count Works in Spark

**Time:** 5:25–6:15 (50 s)

**Say:**
Word Count is five steps, read left to right.

`textFile` reads the input as lines and splits the file into partitions. `flatMap` turns every line into its words. `map` turns every word into a pair, the word and the number one. `reduceByKey` then adds the ones for each word — and this is the step that forces a shuffle, because the same word can arrive from any machine, so the pairs have to be regrouped by key across the network. Finally, `collect` is an action: it runs the whole job and brings the answer back to the driver.

The word "lazy" matters here. The first four steps are transformations: they only build a plan, and nothing runs on the cluster until an action asks for a result. That is why one `collect` at the end triggers all the work.

A concrete example, from the slide: "big data big spark" becomes four words, then four pairs, then three counts — big appears twice. That is the entire algorithm; everything else in this project is about running it in parallel and surviving failures.

**Do:** Sweep the pointer across the five boxes, left to right, and pause on `reduceByKey` when you say "shuffle". Then point at the example strip along the bottom and read the arrow chain once.

**If asked:** "What is a wide versus a narrow transformation?" — `flatMap` and `map` are narrow, each output partition depends on one input partition; `reduceByKey` is wide, because every output partition may depend on every input partition, and that is what the shuffle is for.

---

## Slide 10 — The Word Count Program

**Time:** 6:15–6:55 (40 s)

**Say:**
This is the actual code, `jobs/wordcount.py`, and it is short on purpose: read the file, split lines into words, make pairs, sum by word, sort by count descending, collect.

Two notes on the right. The first four lines are transformations and therefore lazy — they build the execution plan. `collect` is the action that makes the cluster do the work.

The third note is about partitions: the file is split into 72 partitions, one per executor core, because we have 72 cores. That is a deliberate choice: one partition per core means every core gets one task in the first wave, and no core sits idle while another has a queue.

One line is not in this snippet: a tokenizer function, which lower-cases each line and keeps words made of letters and digits, including an apostrophe inside a word. It is the same tokenizer the single-machine checker uses, which is how we compare the two answers byte for byte.

**Do:** Point at the code lines in order: `textFile`, `flatMap`, `map`, `reduceByKey`, `sortBy`, `collect`. Then the three notes down the right side.

**If asked:** "Why sort at all?" — The brief is Word Count, but sorting makes the result readable top-down, and it exercises a second shuffle, which is why the stage list on the next slide has more than two entries.

**If asked:** "Why is `collect` safe here?" — The result is 99 rows, so it is small; collecting a large result to the driver would not be.

---

## Slide 11 — Running the Job on the Cluster

**Time:** 6:55–7:35 (40 s)

**Say:**
We submit with `spark-submit` pointed at the master URL, and the driver runs on system-01 in client mode.

On the left, the executors: one per worker, on .217, .216 and .218, 24 cores each — 72 executor cores and 42.9 GB in total. That is the direct evidence that the work was spread over three separate machines, not done on the driver. The output file was byte-identical to the count on a single machine, by SHA-256.

On the right, the five stages of one run, with their times. The first is the shuffle map stage for `reduceByKey` at 2.86 seconds; the middle ones are `sortBy`, which has to sample the data to choose sort boundaries and then range-partition it; the last is the `collect` at a quarter of a second. Add them up and they account for about 6.2 of the 6.6 seconds the job took.

One honest note: the stage numbers skip 2 and 4, because the sampling job inside `sortBy` has stages of its own.

**Do:** Read the submit command, then point at the executor list, then at the stage list. Keep the command brief — the line that matters is `--partitions 72`.

**If asked:** "Why 72 partitions in the command?" — One partition per executor core on the three workers, so every core gets a task in the first wave. The failure demo raises it to 288 with a 12-second delay so the job lasts long enough to kill a worker mid-task; that setting is on slide 14.

**If asked:** "Why does `sortBy` create extra stages?" — `sortBy` samples the data to build range boundaries, so Spark runs an extra job; that job has its own shuffle stages, which is why the stage numbers skip 2 and 4.

---

## Slide 12 — Results

**Time:** 7:35–8:20 (45 s)

**Say:**
These are the measured results for one Word Count run on the cluster, and the terminal block on the left is copied verbatim from the run summary.

The input is a 100 MB text file, split into 72 partitions, on 3 executors. The job counted 25,327,776 words, of which 99 are distinct, in 6.6 seconds. The top five are "the" at 4,893,021, "of" at 2,448,671, "and" at 1,630,966, "to" at 1,222,605 and "in" at 978,175 — which looks like ordinary English text, and it is: the corpus is synthetic, generated with a fixed seed and Zipf-like word frequencies, so the same file always gives the same answer.

The number that matters most is not the 6.6 seconds; it is the badge on the right. Our output file was byte-identical to a single-machine count of the same file — the same SHA-256 — so 72 cores on three machines produced exactly the answer one machine produces.

The run is recorded in `docs/results/wordcount-20261127-023909.json`, and every fault experiment later compared against the same checksum.

**Do:** Point at the terminal block, then each of the four tiles in reading order: 6.6 s, 100 MB, 25,327,776, 99. Then tap the "byte-identical" note at the bottom.

**If asked:** "Why only 99 distinct words?" — Because the corpus is generated from a fixed, deliberately small vocabulary with Zipf-like frequencies; the single-machine count also returns 99, so it is a property of the input, not of Spark.

**If asked:** "Is 6.6 seconds good?" — On 100 MB, yes in the sense that it is dominated by startup; slide 13 shows why speed-up only appears as the input grows.

---

## Slide 13 — Does It Scale? Measured Speedup

**Time:** 8:20–9:15 (55 s)

**Say:**
This is the experiment an examiner usually asks for: does adding machines actually help. We ran 36 timed runs — four input sizes, one to three workers, three repeats each, median reported — and every one of those 36 produced output identical to the single-machine count.

Read the table bottom-up, because the interesting row is the last one. Two GB on one worker takes 39.0 seconds; on two workers 28.1; on three workers 17.1. That is a 2.28× speedup, which is 76 per cent of the ideal 3×. Throughput goes from about 51 MB/s on one machine to 117 MB/s on three.

Top row explains why we are not claiming more. On 100 MB, one worker takes 9.1 seconds and three workers take 8.7 — a speedup of 1.05×, and two workers are actually slower than one. The reason is Amdahl's law in practice: every Spark job has a fixed cost that does not shrink when you add machines — starting executors and Python workers, scheduling tasks, the shuffle, the extra sampling job inside `sortBy`, and collecting the result. On a small input that fixed cost is most of the runtime.

So the honest summary is: the parallel part of Word Count scales, and the overhead does not. Our efficiency at 3 workers rises from 35 per cent on 100 MB to 76 per cent on 2 GB, and it would keep improving on larger inputs.

**Do:** Point at the four tiles first, in reading order: 2.28×, 76%, 36 runs, 100% outputs identical. Then the table, starting at the bottom row and moving up. Tap the 1.05× cell when you say "top row".

**If asked:** "Why is two workers slower than one at 100 MB?" — Measured 10.0 s against 9.1 s, a speedup of 0.91; at that size the extra executor start-up and coordination cost more than the parallel gain.

**If asked:** "Why not test more than three workers?" — We have three workers; going further would need more machines, which is the future-work item rather than a result.

---

## Slide 14 — The Failure Test

**Time:** 9:15–10:10 (55 s)

**Say:**
Now the part the brief asked for: fail a machine while a job is running.

Step one: start Word Count with 288 partitions and a 12-second artificial delay per partition, so the job lasts long enough to observe. Step two, a few seconds in, once tasks are running on system-02, stop its Spark worker with `systemctl stop spark-worker`. Because the unit is configured so that stopping it kills the whole control group, that kills the worker process and its executor together — as far as Spark is concerned, the machine died.

Step three: detection. The executor's connection to the driver drops, Spark marks the executor lost, and every task that was running on it fails with `ExecutorLostFailure`; the master separately removes the worker because its connection was disassociated. Step four: 24 tasks were lost, and all 24 were retried as attempt point one on a surviving executor. Step five: the job finished with a SHA-256 identical to the clean baseline.

The log lines at the bottom are the ones an examiner will ask to see: executor 1 lost on 172.22.68.216 with exit code 143, task 41 attempt 0 lost, and task 24 attempt 1 started on .217 in the same second.

**Do:** Sweep the five numbered steps across the top, then point at the four log lines. If the live demo is available and you have been given a live slot, this is the slide to leave the deck on while you run `clusterctl demo failure` in the terminal; otherwise stay on the slide.

**If asked:** "Why 12 seconds per partition?" — Without the delay the job finishes in seconds and the fault lands after the work is already done; the delay is a deliberate slow mode in the job, not a change to the algorithm.

**If asked:** "Did the job get slower because of the failure?" — Yes: it finished at 103.5 seconds instead of the clean baseline, because 24 partitions had to be recomputed and 24 cores were gone.

---

## Slide 15 — How Spark Recovered

**Time:** 10:10–11:05 (55 s)

**Say:**
Four mechanisms, in order. Detection: when the executor process died, its connection to the driver closed and the executor was marked lost; heartbeats are the backstop for failures that do not close a connection, with a 60-second worker timeout. Lineage: Spark knows the recipe that produced every partition. Task rescheduling: each lost task goes back into the queue as a new attempt, `.1` after `.0`, onto a free core of a surviving executor, and a lost executor does not count against the four-attempt limit.

And the step people find surprising: recompute only what was lost. The input file exists at the same path on every node, so the lost partitions are rebuilt from the file, and because the transformations are deterministic and addition is associative, the recomputed partial counts are the same — which is why the checksum matches.

The panel on the right is the measured timeline for this run, seven lines: victim system-02, executor 1 lost with exit code 143, 24 tasks lost and retried as attempt `.1` and all 24 reran on system-03, executors going from 3 to 2, job finished at plus 103.5 seconds with an identical result, and system-02 back in the cluster at plus 107.7 seconds. Under it, one line: the SHA-256 matches the clean run.

There is a limitation we state plainly. High availability protects the master service: a three-node ZooKeeper ensemble on .216, .217 and .218 elects a standby master, and in our measured failover the standby was ALIVE 33 seconds after the active master was killed, while the running job finished under the new master. But in client mode the driver still runs on system-01, and standalone PySpark has no cluster deploy mode, so Spark cannot restart a lost driver. In production the driver would run on a separate gateway machine.

**Do:** Walk the four numbered points down the left. Then point at the summary panel on the right, line by line, ending on "rejoined". Then the four HA lines at the bottom right.

**If asked:** "Does Spark keep copies of the data?" — No; it keeps the recipe. That is why it can recompute a lost partition but cannot avoid recomputing it.

**If asked:** "What happens if the worker dies during a shuffle?" — We tested that too: 14 `FetchFailed` lines, one stage resubmission, and the map stage was re-run only for the missing partition; the result was identical.

---

## Slide 16 — Challenges and Solutions

**Time:** 11:05–11:30 (25 s)

**Say:**
A few of the problems we actually hit, because they explain some of the configuration choices.

The lab IPs were unreachable from the laptop, so every connection is tunnelled through a jump host. Workers bound to the wrong address because of Ubuntu's 127.0.1.1 entry, which is why `SPARK_LOCAL_IP` is set explicitly. Pulling the 400 MB Spark tarball through the jump host was slow, so each node downloads it itself and still verifies the official SHA-512. Parallel bootstrapping corrupted our key registry, so registry writes are now serialised with a lock.

Two more are worth mentioning because they cost real time: the Spark UI tunnel on the laptop showed a local Postgres page because something else already owned port 8080, so tunnel ports are now Spark ports plus 10000; and ZooKeeper's admin server also wanted port 8080, so it is switched off in its configuration and the Spark UI keeps the port.

**Do:** Point at four rows only — IPs, `SPARK_LOCAL_IP`, the tarball, and the Postgres port. Read the left column as "problem", the right as "fix", and do not read the whole table.

**If asked:** "Which of these was hardest?" — The address-binding one, because the symptom looks like a cluster problem when it is a hostname-resolution problem.

---

## Slide 17 — Conclusion

**Time:** 11:30–11:55 (25 s)

**Say:**
So, three outcomes. We built a real multi-node cluster: Spark Standalone across four physical machines on one network. We ran Word Count at scale: the job was split into 72 tasks, spread over three workers, and produced an answer identical to a single-machine count.

And we recovered from failure: Spark used lineage to re-run only the lost partitions, and the answer was unchanged — with the master protected by ZooKeeper failover as well.

The one-sentence version: Spark makes distributed processing simple to write and resilient to machine failure, and our measurements show both the benefit and the price of that resilience.

**Do:** Point at each of the three cards as you name it, then read the summary line at the bottom and stop talking.

**If asked:** "What would you do next?" — HDFS or another shared filesystem instead of copying the input to every node; an external shuffle service so losing an executor does not lose its shuffle files; a dedicated gateway for the driver; and larger inputs to push efficiency closer to the linear limit.

---

## Slide 18 — Thank You

**Time:** 11:55–12:00 (5 s)

**Say:**
Thank you. We are happy to take questions, and we can show the cluster live or re-run the failure demo if you would like to see it rather than hear about it.

**Do:** Stop at the front, leave the deck on this slide, keep the dashboard open on the second screen. Do not fill the silence — wait for the first question.

**If asked:** "Can we see it running now?" — Yes; go to the demo plan below, starting with `clusterctl status`.

---

## Timing summary

| Slide | Topic | Seconds | Ends at |
|---|---|---|---|
| 1 | Title and team | 30 | 0:30 |
| 2 | Project objective | 35 | 1:05 |
| 3 | What is Spark | 50 | 1:55 |
| 4 | Cluster architecture | 55 | 2:50 |
| 5 | Hardware and software | 35 | 3:25 |
| 6 | Setup steps | 40 | 4:05 |
| 7 | Configuration files | 45 | 4:50 |
| 8 | Cluster is running | 35 | 5:25 |
| 9 | How Word Count works | 50 | 6:15 |
| 10 | The program | 40 | 6:55 |
| 11 | Running the job | 40 | 7:35 |
| 12 | Results | 45 | 8:20 |
| 13 | Scaling | 55 | 9:15 |
| 14 | Failure test | 55 | 10:10 |
| 15 | Recovery and HA | 55 | 11:05 |
| 16 | Challenges | 25 | 11:30 |
| 17 | Conclusion | 25 | 11:55 |
| 18 | Thank you | 5 | 12:00 |
| **Total** | | **720 s** | **12:00** |

Budget checkpoints, if you are running long: at the end of slide 8 you should be at 5:25; at the end of slide 12, at 8:20. If you are more than 30 seconds behind at either point, drop the "honest note" asides on slides 11 and 12 (about 15 seconds) and shorten slide 16 to three problems.

---

## Demo plan and fallback

The twelve-minute script above is deck-led. Run the live demo only where you have a slot for it: a 90-second version on slide 8 and the failure demo after slide 15 or during questions. The failure demo alone takes about two minutes, so it does not fit inside the 55-second slide-14 slot.

### Setup, 30 minutes before

Run everything from `C:\Users\saumi\Desktop\IBD` in PowerShell. Three terminals:

- Terminal 1: health check, then keep it free for commands.
  ```
  .venv\Scripts\python -m clusterctl status
  ```
  Expected: `master: ALIVE  workers alive: 3  cores: 72`.
- Terminal 2: `clusterctl tunnel`, left running. Opens the master UI on localhost 18080, the running job UI on 14040, worker UIs on 18081 to 18083.
- Terminal 3: `clusterctl dashboard`, left running. Open the `http://127.0.0.1:8765/?token=...` link it prints.

Browser tabs in this order: dashboard, localhost 18080 (master UI), localhost 14040 (job UI, empty until a job runs), and the latest `docs/results/evidence-*.html` (regenerate with `clusterctl evidence` if you want a fresh one).

### Step 1 — the cluster is up (slide 8, about 60 seconds)

Commands: `clusterctl status`; then the dashboard.

What to show: master ALIVE, 3/3 workers, 72 cores; the physical-node cards showing four hostnames with four IPs and `virt=none`; the master UI at 18080 listing three workers at 24 cores each.

If it fails: a worker not ALIVE → `clusterctl start`, then `status`. A whole machine rebooted → wait a minute, systemd brings Spark back. Network or jump host down → go straight to the image fallbacks in the last subsection.

### Step 2 — Word Count live (slide 12, about 90 seconds)

Command: `.venv\Scripts\python -m clusterctl run --input corpus.txt --partitions 72`

What to show: while it runs, switch to 14040 and show the Stages tab and the Executors tab (three executors on three machines). When it finishes, the dashboard Word Count panel shows the total, the top-20 chart, and the "identical to single-machine count" badge. Expected terminal markers: `total_words=25327776 distinct_words=99`, `executors=3`, and an elapsed time in the same order of magnitude as the recorded 6.6 s.

If it fails: show `docs/results/wordcount-20261127-023909.json` (the recorded summary, top words, executors, stage times) and `docs/images/dashboard-cluster.png` for the panel. If the job runs but the job UI tab says nothing is available, that is expected before a job starts; do not debug it on stage.

### Step 3 — the failure demo (slide 14 or questions, about 2 minutes)

Command: `.venv\Scripts\python -m clusterctl demo failure --input corpus.txt`

What to show: keep the master UI (18080) on screen while it runs. The killed worker disappears from the ALIVE list and the application drops from 72 to 48 cores while the job continues. On the job UI, failed attempts appear and then succeed as attempt 1. At the end, the dashboard Failure-recovery panel shows the timeline, 24 lost and 24 retried, and the matching checksums.

If it fails: `clusterctl status`, then `clusterctl start --limit system-02`, then run the demo again once. If it still fails, show `docs/results/demo-20261127-023625.md` (timeline and key log lines) and `docs/results/demo-20261127-023625.log` (the 24 `Lost task` lines and the `Starting task …1` lines). A committed, offline copy of an earlier run is in `docs/evidence/failure-demo.md` and `docs/evidence/failure-demo-driver.log`, which also works from GitHub.

### If the cluster or the network is down

Show the recorded evidence, in this order, and say plainly that these are recorded runs from 26 and 27 November 2026:

- `docs/evidence/evidence-report.html` — one offline page with status, topology, machines, Word Count, recovery, job history and setup proof. Open it in a browser; no network needed.
- `docs/evidence/dashboard.png` — the live dashboard.
- `docs/images/dashboard-cluster.png`, `docs/images/dashboard-operations.png`, `docs/images/dashboard-full.png` — the glance panel, the operations buttons with the live log, and every panel stacked.
- `docs/results/dashboard-final.png` and `docs/results/evidence-report-full.png` — full-height screenshots.
- `docs/results/bench-20261127-020353.json` — the 36 benchmark runs, if asked to justify the scaling numbers.
- `docs/results/demo-cascade-20261127-022713.md`, `docs/results/demo-master-failover-20261127-023317.md` — the two-worker and master-failover timelines, if questions go further than the recorded failure demo.

Security on the day: every command above runs over the existing key-based SSH. Do not open the keys directory, do not type any password on screen, and do not paste credentials into a terminal that is being projected. If a dashboard action refuses because the vault is locked, use the CLI command instead.

---

## Q&A prep

**1. Why is the speedup only 2.28× on three workers?**
Because a Spark job has a fixed cost that adding machines cannot reduce: executor and Python worker start-up, scheduling, the shuffle, the sampling job inside `sortBy`, and collecting the result. On a 2 GB input, one worker takes 39.0 s, two take 28.1 s and three take 17.1 s, which is 2.28× and 76 per cent of the ideal 3×. At 100 MB the fixed cost dominates and three workers give 1.05× — two workers are even slightly slower than one, at 10.0 s against 9.1 s. Efficiency rises with input size, from 35 per cent at 100 MB to 76 per cent at 2 GB.

**2. How do you know the distributed answer is correct?**
We count the same file on one machine with `jobs/local_count.py` using the same tokenizer, and compare the output files byte for byte. The cluster output has SHA-256 `12af4f834e0941eb82ec0da18d6ada472f7d0fb353c93781c4083fe6eb5a79ce`, identical to the single-machine count, and the run summary records that match explicitly. Every fault experiment compared against the same checksum, and all 36 benchmark runs matched their reference. So correctness is not asserted; it is checked on every run.

**3. Why exactly 99 distinct words?**
The corpus is synthetic text generated with a fixed seed and Zipf-like word frequencies from a deliberately small vocabulary, so 25,327,776 words collapse to 99 distinct tokens. The single-machine count of the same file also returns 99, which is why we treat it as a property of the input rather than an artefact of Spark. A real book corpus would have a much larger distinct count and a bigger shuffle.

**4. What happens if two workers die?**
We tested that: system-02 stopped at plus 5.7 s and system-03 at plus 28.8 s. Two executors were lost, 48 tasks were lost and 96 retried, and 48 completed map outputs had to be recomputed because they had died with the machines. The job finished at plus 111.3 s on system-04 alone, with 24 cores, and the result was identical; both workers were back ALIVE by plus 116.3 s.

**5. What if all three workers die?**
We did not measure that case, and we do not claim a result for it. Without executors the job cannot make progress: Spark waits for resources, which is the "Initial job has not accepted any resources" symptom documented in our setup guide, and our task-retry limit applies per task, not to losing the whole cluster. What we can say is that the services are systemd units that restart on failure, so the cluster returns when the machines do; master high availability protects the master, not total worker loss.

**6. Why client mode, and not a cluster deploy mode?**
In client mode the driver runs on system-01 and the executors connect back to fixed ports, 7078 for the driver and 7079 for the block manager, which we can open in a firewall. PySpark on a standalone cluster has no cluster deploy mode, so Spark cannot supervise or restart the driver — we state that as the limitation of our setup, and in production the driver would run on a separate gateway machine. The practical benefit for us is that the driver log is on the master and streams back to the laptop in real time.

**7. Why ZooKeeper, and is the master still a single point of failure?**
With one standalone master, the master is the single point of failure: running jobs continue, but no new application or worker can register. We run a three-node ZooKeeper ensemble on .216, .217 and .218, which keeps a majority with one node down, plus a standby master on system-02 and both master URLs in every client's configuration. In the measured failover, the active master was stopped at plus 18.9 s and the standby was ALIVE 33 s later while the job kept running; the job finished at plus 144.4 s and a new application ran at plus 156.8 s, both with identical results. The master service is therefore covered, but the driver is not — that is the limitation from the previous question.

**8. Why not YARN or Kubernetes?**
Standalone is Spark's own built-in cluster manager, so it adds no extra layer to operate on four machines: our tool installs it as two systemd units, and high availability comes from ZooKeeper rather than from a scheduler. We also have no HDFS, so we would not gain YARN's data-locality scheduling, and the brief was a cluster on physical lab machines, not a container platform. On a shared or much larger cluster, YARN or Kubernetes would be the reasonable choice.

**9. Why 72 partitions, and why 288 in the demo?**
72 is one partition per executor core — three workers at 24 cores each — so every core gets a task in the first wave instead of some cores queueing behind others. The failure demo uses 288 partitions with a 12-second delay per partition: more, smaller tasks plus the slow mode make the job last long enough to stop a worker while tasks are genuinely running, which is why that demo takes about 100 seconds instead of about 7. The scaling benchmark used 216 partitions for all 36 runs.

**10. What are the limitations of this project?**
Five, and we list them in the report. There is no HDFS, so the input is copied to every node and checked with SHA-256 rather than scheduled where it lives. There is no external shuffle service, so losing an executor also loses its shuffle files — our shuffle experiment produced 14 `FetchFailed` lines and one stage resubmission, which is precisely that limitation. The driver is not supervised in client mode. Security covers key-based SSH with pinned host keys, passwords encrypted at rest and a localhost-only dashboard that needs a token per request, but it is not a hardened deployment. And the corpus is synthetic, with four machines, so we cannot claim results beyond three workers.

---

## Numbers cheat-sheet

| Figure | Value | Source |
|---|---|---|
| Machines, roles | 4 PCs; system-01 master + driver + History Server; system-02 worker + standby master + ZooKeeper; system-03, -04 workers + ZooKeeper | `docs/PROJECT_REPORT.md` §2.1, §5.5 |
| Hostnames | cselab2pc36 (.221), cselab4pc27 (.216), cselab4pc34 (.217), cselab4pc25 (.218) | `docs/PROJECT_REPORT.md` §2.1; `docs/images/dashboard-cluster.png` |
| Hardware per node | HP Pro Tower 280 G9, i7-13700 24 threads, 15.3 GB RAM | `docs/PROJECT_REPORT.md` §2.1 |
| Cluster capacity | 72 executor cores (3 × 24), 42.9 GB executor memory; `status` prints 43,932 MB | `docs/PROJECT_REPORT.md` §2.2; `docs/results/demo-run.log` |
| Software versions | Spark 3.5.10 (Hadoop 3), OpenJDK 17.0.21, Python 3.12, Ubuntu 24.04 | `docs/PROJECT_REPORT.md` §2.1; `docs/SETUP.md` §1 |
| Ports | master 7077, master UI 8080, worker UI 8081, driver 7078, block manager 7079, job UI 4040; ZooKeeper 2181/2888/3888 | `docs/PROJECT_REPORT.md` §2.2; `docs/SETUP.md` §4; `clusterctl/templates/zoo.cfg` |
| Local tunnel ports | master UI 18080, job UI 14040, worker UIs 18081–18083 | `docs/SETUP.md` §5 |
| Word Count input | 100 MB synthetic corpus, 72 partitions, 3 executors, 24 cores each | `docs/results/wordcount-20261127-023909.json` |
| Word Count result | 25,327,776 words, 99 distinct, 6.6 s elapsed | `docs/results/wordcount-20261127-023909.json` |
| Top words | the 4,893,021 · of 2,448,671 · and 1,630,966 · to 1,222,605 · in 978,175 | `docs/results/wordcount-20261127-023909.json` |
| Result checksum | `12af4f834e0941eb82ec0da18d6ada472f7d0fb353c93781c4083fe6eb5a79ce` | `docs/results/wordcount-20261127-023909.json` |
| Stage times | 2.863 s (ShuffleMapStage 0), 2.449 s (ResultStage 1), 0.302 s (ResultStage 3), 0.352 s (ShuffleMapStage 5), 0.25 s (ResultStage 6) | `docs/results/wordcount-20261127-023909.json` |
| Benchmark design | 36 runs, 4 inputs × 3 worker counts (1/2/3) × 3 repeats, median, 216 partitions | `docs/results/bench-20261127-020353.json` |
| Benchmark medians | 100 MB: 9.1 / 10.0 / 8.7 s; 500 MB: 13.2 / 12.2 / 9.7 s; 1 GB: 22.5 / 17.5 / 11.1 s; 2 GB: 39.0 / 28.1 / 17.1 s | `docs/results/bench-20261127-020353.json` |
| Speedup at 3 workers | 1.05×, 1.36×, 2.03×, 2.28× | `docs/results/bench-20261127-020353.json` |
| Efficiency at 3 workers | 35%, 45%, 68%, 76% | `docs/results/bench-20261127-020353.json` |
| Throughput at 2 GB | 51.3 MB/s on 1 worker, 117.0 MB/s on 3 workers | `docs/results/bench-20261127-020353.json` |
| Benchmark correctness | 36 of 36 outputs matched the reference | `docs/results/bench-20261127-020353.json`; `docs/PROJECT_REPORT.md` §6 |
| Failure demo setup | 288 partitions, 12,000 ms delay per partition, victim system-02 | `docs/results/demo-20261127-023625.json` |
| Failure demo timeline | +13.8 job start, +16.7 fault injected, +17.4 worker stopped, +20.8 worker gone, +103.5 finished, +103.8 restarted, +107.7 rejoined | `docs/results/demo-20261127-023625.md` |
| Failure demo impact | executor 1 lost (exit code 143), 24 tasks lost, 24 retried, executors 3 → 2, checksum unchanged | `docs/results/demo-20261127-023625.json`; `.log` |
| Shuffle experiment | 144 partitions; 23 lost, 19 retried, 14 FetchFailed, 1 stage resubmitted; job 51.3 s | `docs/results/demo-shuffle-20261127-022456.md` |
| Straggler experiment | 2 GB, 432 partitions, CPU quota 100% at +3.6 s; 97 speculatable, 64 speculative wins; 36.9 s vs 17.1 s | `docs/results/demo-straggler-20261127-022619.md` |
| Cascade experiment | system-02 at +5.7 s, system-03 at +28.8 s; 48 lost, 96 retried, 48 map tasks resubmitted; finished +111.3 s on system-04; all ALIVE +116.3 s | `docs/results/demo-cascade-20261127-022713.md` |
| Master failover | 864 partitions; killed +18.9 s; elected +52.2 s (33 s); job finished +144.4 s; new app +156.8 s; rejoin +161.8 s | `docs/results/demo-master-failover-20261127-023317.md` |
| ZooKeeper | 3.8.8 ensemble on .216, .217, .218; recovery mode ZOOKEEPER | `docs/PROJECT_REPORT.md` §5.5; `clusterctl/templates/spark-env.sh` |
| Task retry limit | `spark.task.maxFailures` 4; worker timeout 60 s | `docs/PROJECT_REPORT.md` §5.1; `clusterctl/templates/spark-defaults.conf` |
| Test suite | 324 automated tests | `docs/PROJECT_REPORT.md` §8 |
| Second cluster | `alpha` / `beta` rehearsal: two control keys, empty `beta` vault after hosts imported into `alpha` | `docs/PROJECT_REPORT.md` §2.3 |
| Jump host | QWERTY-GPU-clg | `docs/PROJECT_REPORT.md` §3.3; `docs/SETUP.md` §1 |
| Recorded run date | 26–27 November 2026 | `docs/PROJECT_REPORT.md` header |

---

## Where the deck and the evidence disagreed (all resolved)

Every item below was found during an audit of the deck against the repository evidence, and every one has since been corrected in the deck. Nothing here is an open issue. They are kept on record so the team can explain a change if the evaluator compares the slides with an older copy.

1. **Slide 11 submit command versus slides 10 and 12 — fixed.** The command used to read `--partitions 288` while slide 12 showed a 72-partition, 6.6 s run; the 288-partition run in `docs/results/demo-run.log` took 9.1 s. Slide 11 now uses `--partitions 72`, so the command, the run and the result all agree.
2. **Slide 13 tile "36 timed runs: 3 repeats × 4 inputs × 3 sizes" — fixed.** The benchmark JSON records 4 input sizes × 3 worker counts (1, 2, 3) × 3 repeats. The tile now reads "3 worker counts".
3. **Slide 13 tile "76% strong scaling efficiency at 3 workers" — fixed.** 76% is the 2 GB figure; the four inputs give 35%, 45%, 68% and 76%. The tile now says "at 3 workers, 2 GB".
4. **Slides 14 and 15: "retried as attempt .1 on system-03 and system-04" — fixed.** In `docs/results/demo-20261127-023625.log` all 24 attempt `.1` tasks started on 172.22.68.217 (system-03) and none on system-04. Both slides now say system-03 only.
5. **Slide 5 table omitted ZooKeeper on system-02 — fixed.** The row now reads "Worker / + standby master / + ZooKeeper", matching §2.1 of the report and slide 15's mention of the three-node ensemble.
6. **Slides 14 and 15 described detection as "heartbeats stop" — fixed.** The executor was marked lost because its connection closed (exit code 143); heartbeats (`spark.worker.timeout` 60 s) are the backstop for a silent failure, not the observed mechanism. Both slides now describe the closed connection.
7. **Memory units — deliberately kept as shown.** Slides 8 and 11 say 42.9 GB of executor memory; `clusterctl status` and `docs/results/demo-run.log` print 43,932 MB, and `docs/SETUP.md` §1 rounds it to 43.9 GB. These are the same quantity: 43,932 MB is 42.9 GiB. If asked, say 42.9 GiB of executor memory, which is the 43,932 MB the cluster reports.
8. **Slide 5 said "Ubuntu 24.04" — softened.** `docs/PROJECT_REPORT.md` §2.1 records a mix of 24.04.3 and 24.04.5 across the four machines, so the card now reads "Ubuntu 24.04.x". If asked, quote the per-machine versions rather than the card.
