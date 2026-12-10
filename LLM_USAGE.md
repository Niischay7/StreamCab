# LLM usage

## Tools
* **Claude Code (Claude Sonnet 5.5)**, run inside VS Code. It wrote the code, ran the experiments and drafted the README from the measured results.

## Five important prompts (TEAM: replace by your own verbatim prompts before submitting)
These are the requests in the session that shaped the system. The team must check them against the real chat history.
1. "Lets cook" + the assignment PDF (it was actually a .docx saved as .pdf): build the whole Kafka taxi pipeline.
2. Choice of engine: "PySpark Structured Streaming" and dataset: the Jan-2026 yellow taxi parquet.
3. "is it taking a toll on the laptop?" / "is docker really required?": this led to dropping Docker and running Kafka natively (the Docker VM held ~8 GB and pushed the Mac into swap).
4. "shall i restart the laptop ...?": clean machine before rerunning the experiments.
5. "if docker is not necessary dont use it": native Kafka via Homebrew + rerun of the contaminated runs.

## Cases where generated code/advice was wrong or unsuitable (and what changed)
* **DGIM expiry.** The first version removed expired buckets only once per batch. Merges then mixed expired and live buckets and gave 31% error on k=10,000 (worst case 50%, but average should be much lower). Fix: expire the oldest bucket before every merge. A brute-force exact check and a sweep over r showed the real error/memory trade-off (r=2: ~13–16% avg error, r=8: ~2%), so `dgim_r` defaults to 8.
* **Consumer lag in Stage 1.** The first version computed lag only from the partitions present in the batch (a false 10k lag spike) and triggered a second Spark job that re-read Kafka. Fix: track consumed offsets per partition cumulatively, take offsets from the already collected batch.
* **Bad input data.** The first Stage 1 accepted a trip of 116,656 miles, which made the mean-distance reservoir error 82%. Fix: validity bounds in Stage 1 (`max_trip_distance`, `max_fare`).
* **Memory.** Docker Desktop's 8 GB VM plus three Spark JVMs filled swap. The first P3/P4/K2/R-high numbers were collapsed (p50 28 s) and are not trustworthy; they were discarded (`runs/_contaminated/`) and the series was rerun on native Kafka.
* Smaller: a macOS `sed -i` call failed silently in a chain; PySpark 3.5 needed `setuptools` for `distutils` on Python 3.12.

## What the team can explain without the LLM (TEAM: write this paragraph yourselves)
TODO: one short paragraph, e.g. the topic flow, why Bloom flags instead of dropping, how DGIM buckets merge, why event sampling is biased for "distinct" statistics, the LSH banding S-curve, why 6 consumers do not beat 4 on 4 partitions, and what the watermark does.
