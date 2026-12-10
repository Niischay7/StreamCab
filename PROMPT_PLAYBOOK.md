# Prompt playbook: build a streaming/BDA assignment step by step with an LLM

Goal: you understand and control every step. The LLM is a tutor, a pair programmer and a reviewer. You are the author.
Replace `<...>` with your own text. Keep one chat (or one Claude Code session) per assignment so the LLM sees plan.md and reference.md.

## The two tracking files (create once, then every prompt updates them)

* **plan.md** is the *what and when*: goal, decisions you made (with reasons), checklist of tasks with status (`[ ]` / `[x]`), open questions, risks.
* **reference.md** is the *what exists*: one section per file/module (purpose, inputs, outputs, key functions), config parameters, how to run each piece, results/measurements so far, known bugs/limitations, and a **change log** (date, what changed, why).

### Standard closing clause: paste at the END of every prompt below
```
When you are done:
1. Update plan.md: tick finished tasks, record any decision I made or you recommended (with the reason), add new open questions/risks.
2. Update reference.md: add or edit the sections for every file you touched, update parameters and how-to-run, and append a change-log line "date | what | why".
3. Then tell me in 5 lines or fewer what changed in each file, so I can review the diff.
Do not change anything I did not ask for.
```

---

## Phase 0: Setup of the working method

**0.1 Create the tracking files**
```
I am doing this assignment: <paste the assignment text or path>. Do NOT write any project code yet.
Create plan.md and reference.md in the project root with these sections.
plan.md: Goal, Deliverables (from the assignment's submission list), Marking scheme (with marks), Decisions (empty table: decision | options | choice | reason), Task checklist (empty), Open questions, Risks.
reference.md: Overview, File map (empty), Configuration (empty), How to run (empty), Measurements (empty), Known issues (empty), Change log (empty).
Then fill plan.md "Deliverables" and "Marking scheme" exactly from the assignment.
```

**0.2 Make the LLM read the assignment critically**
```
Read the assignment carefully. List: (a) every mandatory requirement as a checkbox, (b) every number/parameter it fixes (rates, sizes, names), (c) anything ambiguous or contradictory, (d) what the TA will most likely test live. Put (a) into plan.md as the task checklist, (b) into reference.md Configuration, (c) as Open questions. Ask me about each ambiguity before assuming.
```

**0.3 Check the environment**
```
Check my machine without installing anything: OS, CPU, RAM, free disk, Java, Python versions, Docker, brew packages. Tell me what is missing and give me the lightest way to run each needed component (I have <RAM> of RAM, so avoid anything that needs a VM if a native option exists). Record the machine config in reference.md.
```

---

## Phase 1: Design (no code)

**1.1 Architecture options**
```
Propose 2-3 architectures for the assignment. For each: components, data flow, where state lives, what is easy and what is hard, expected bottlenecks, and which requirements it satisfies best. Give a recommendation, but do not decide for me. Record the options in plan.md Decisions.
```

**1.2 Explain each decision in plain words**
```
Explain the trade-off between <option A> and <option B> as if I will have to defend it to the TA. Give one concrete example from this assignment where each option wins. Then I will tell you my choice.
```
(You choose. Prompt: "I choose <X> because <your reason>. Record it in plan.md.")

**1.3 Data contract first**
```
Before any code, define the exact JSON schema of every Kafka topic (field, type, who adds it, why). Mark fields that the assignment requires versus fields you recommend adding, and justify each added field. Put this in reference.md under "Data contracts".
```

**1.4 Technology fit check**
```
Which parts of my plan would be hard in <framework>? List the 3 riskiest parts and a small throwaway experiment (under 30 lines) to test each risk BEFORE I commit.
```

**1.5 Folder structure**
```
Propose the folder structure from the assignment's submission section. Create only empty folders and a stub README. Add the file map to reference.md.
```

---

## Phase 2: Infrastructure, one small piece at a time

**2.1 Config file**
```
Create config.yaml containing exactly the assignment's parameters plus any extra ones marked as "mine". Each key needs a one-line comment. Write a small loader that supports command-line overrides (--set key=value). Explain the loader to me line by line.
```

**2.2 Run the message broker**
```
Give me the lightest way to start a single-node Kafka on my machine and a script to start and stop it. Show me how to verify it works by producing and consuming one message by hand. Explain what each setting in the config does.
```

**2.3 Topic helper**
```
Write a helper that deletes and recreates the four topics with a given partition count, so every experiment starts clean. Explain why a clean start matters for lag and offsets.
```

**2.4 Verify**
```
Write a 10-line smoke test that produces 5 messages, consumes them, and prints the partition and offset of each. Run it and explain the output.
```

---

## Phase 3: Producer

**3.1 Data profiling before coding**
```
Profile the dataset: row count, columns, time range, missing values, impossible values (negative fares, huge distances, wrong dates), rows per hour, zone count. Show me the numbers and tell me which cleaning rules you recommend and why. Add the findings to reference.md.
```

**3.2 Producer, minimal**
```
Write the producer that reads the data sorted by time and sends it to the raw topic at a fixed rate. Nothing else yet (no duplicates or delays). Keep it under 80 lines and explain the rate-limiting loop.
```

**3.3 Accurate rate measurement**
```
Add measurement of the ACTUAL events per second (measured over the main sending phase, not including shutdown). Explain why requested rate and actual rate can differ, and write the stats to a JSON file per run.
```

**3.4 Duplicates and delays**
```
Add the 2% duplicates (same event_id) and the 2% delayed events (1-20 s). Explain how a delayed event becomes out of order in the stream. Log a few examples of each (event_id, delay) so I can find them later.
```

**3.5 Partition key option**
```
Add the key mode option: key = pickup_zone, or none with explicit round-robin. Report the per-partition message counts and the skew (fraction in the busiest partition) in the stats file.
```

**3.6 Test**
```
Run the producer for 20,000 events. Show me the offsets of each partition, 2 sample messages, and the stats file. Check that duplicates carry the same event_id. Explain anything surprising.
```

---

## Phase 4: Stage 1 (clean + Bloom filter)

**4.1 Bloom filter from scratch, in isolation**
```
Implement a Bloom filter class myself-style: explain the formulas for the bit-array size and number of hashes from (expected items, target false-positive rate), then implement it. Write a test that inserts N ids and measures the observed false-positive rate against the theory. Do not connect it to Kafka yet.
```

**4.2 Ground truth**
```
How can I measure false positives and false negatives of the Bloom filter in a stream? Propose a way to get exact ground truth, say what it costs in memory, and explain what the assignment means by "ground truth is available because the producer knows". Then implement the one I choose.
```

**4.3 Stage 1 logic**
```
Implement Stage 1: read the raw topic, validate, add the derived fields, run the Bloom test, write the clean topic. Rule: a Bloom "seen before" flag must never drop an event. List the validity rules you apply and why each one exists (use the data profile).
```

**4.4 Verify**
```
Run producer + Stage 1 for 30,000 events. Show: events in, events out, rejected count (and why), Bloom true/false positives and negatives, and 2 messages from the clean topic. Check that every deliberate duplicate was flagged.
```

**4.5 Review**
```
Review Stage 1 as an adversary: what could silently go wrong (ordering, restarts, lag calculation, memory growth)? List the 5 most likely bugs and how to test each.
```

---

## Phase 5: Stage 2 algorithms, one at a time (each: explain → implement alone → test vs brute force → integrate)

**5.1 Reservoir sampling**
```
Explain reservoir sampling (Algorithm R) and why it gives a uniform sample. Implement it for fare and distance. Write a test comparing the sample mean with the exact mean for k=100, 1000, 10000. Explain why the error shrinks like 1/sqrt(k).
```

**5.2 Event vs entity sampling**
```
Explain, with a tiny numeric example, why "fraction of diverse pickup zones" is a non-linear statistic and why sampling events fails for it. Then implement both samplers with the SAME storage budget (say how you define the budget). Report bias and spread over many windows, not one window.
```

**5.3 HyperLogLog**
```
Explain HyperLogLog (hash, register index, leading zeros, harmonic mean, small-range correction). Implement it vectorised. Test bias and standard deviation over 40 random streams against the theoretical 1.04/sqrt(m). Report memory of the sketch versus an exact set.
```

**5.4 DGIM**
```
Explain DGIM with a small hand-worked example (10 bits). I must implement DGIM myself: first give me a skeleton with TODOs and the invariants to maintain, and let me write the merge step. Then review my code, and write a brute-force test over random streams and queries k=1000/5000/10000. Report error and bucket count versus r (buckets per size).
```

**5.5 Event time and watermarks**
```
Explain event time vs processing time, tumbling windows, watermarks and allowed lateness using THIS data. Compute how many seconds of event time pass per wall-clock second at my producer rate, and what a 20 s delay means in event time. Then propose a lateness policy and tell me what is included, updated, or discarded.
```

**5.6 Stage 2 integration**
```
Integrate the algorithms into Stage 2: read the clean topic, update all sketches in arrival order, close windows with the watermark, publish reports. List the fields of every report and where each number comes from. Add periodic reports and window-final reports.
```

**5.7 Latency, throughput, lag instrumentation**
```
Add: producer eps (from producer timestamps), stage eps, consumer lag (log-end offset minus next offset to read, per partition), per-event latency (publish time minus producer timestamp) stored so I can compute exact p50/p95 later. Explain how each is defined and its limitations.
```

**5.8 Verify**
```
Run the pipeline on 40,000 events. Print one window-final message and check every number by hand against an independent calculation (pandas on the source file) for one window.
```

---

## Phase 6: Stage 3 (LSH)

**6.1 MinHash + banding in isolation**
```
Explain MinHash and banding with a tiny example (5 elements, 4 hashes, 2 bands). Implement MinHash and LSH candidate generation. Test that the MinHash estimate is unbiased against exact Jaccard on random sets.
```

**6.2 S-curve**
```
Compute the probability that a pair with Jaccard s becomes a candidate for 20x5, 50x2 and 10x10 bands. Tabulate for s = 0.3, 0.5, 0.7, 0.9. Predict the recall and candidate count for each before we run anything.
```

**6.3 Stage 3**
```
Implement Stage 3 per window: destination sets for zones with >= 20 trips, signatures, candidates, exact Jaccard of candidates only, and (evaluation only) exact all-pairs ground truth. Compute recall, candidate precision, candidate reduction and both latencies. Evaluate at least two band/row settings on the same signatures.
```

**6.4 Interpret**
```
Compare the measured recall and candidate counts with the S-curve predictions. Explain any difference. Also tell me honestly whether LSH was faster than exact all-pairs at this scale and why.
```

---

## Phase 7: Final consumer and orchestration

**7.1 Final consumer**
```
Write the final consumer that reads both output topics, merges the window-final metrics with the LSH result of the same window, de-duplicates by report id, prints a one-line summary and appends one JSON object per report to results.jsonl in the mandatory format.
```

**7.2 One-command experiment runner**
```
Write a runner script: parameters (run id, partitions, consumers, key mode, rate, events, overrides) → fresh topics and checkpoints → start all stages → wait until ready → run the producer → wait until everything is drained and flushed → stop everything → compute the summary row. Explain how it decides that the run is finished.
```

**7.3 Summary table**
```
Write a summariser that turns run logs into one CSV row per run with the columns the assignment's tables need. Define each column in reference.md (how it is computed, its caveats).
```

**7.4 Reproducibility**
```
Write run_all.sh so that a fresh checkout can reproduce the default run with one command. List the prerequisites in the README. Then simulate a TA: run it from a clean state and report anything that breaks.
```

---

## Phase 8: Experiments (decide hypotheses BEFORE running)

**8.1 Predictions**
```
Before running anything, predict for each experiment (P1-P4, key test, rate test) what you expect and why: throughput, lag, latency, skew. Write the predictions in plan.md. After the runs we will compare.
```

**8.2 Calibrate capacity**
```
Find the capacity of my pipeline: run one short experiment at a very high rate and report the busy-batch capacity of each stage. Propose low / medium / high rates for the rate experiment from the measurement.
```

**8.3 Run the partition and key experiments**
```
Run P1-P4 and the key experiment at the medium rate. Make sure the machine is quiet (tell me what to close). Then give me the table and tell me which differences are bigger than run-to-run noise. Repeat one configuration to estimate the noise.
```

**8.4 Contamination check**
```
Before accepting any result, check the machine: memory pressure, swap, CPU load, other processes. If a run looks inconsistent (a run with the same settings as another but very different results), say so and propose a rerun instead of explaining it away.
```

**8.5 Rate experiment**
```
Run low / medium / high. For each: produced/s, processed/s, p50, p95, max lag, and result quality (HLL, DGIM, LSH recall, late-event drops). Explain the mechanism of every change, and separately say what did NOT change and why (sketch error vs lag).
```

**8.6 Restart experiment**
```
Run the restart test: stop Stage 2 with kill -9 while the producer runs, restart it with the same checkpoint. Report lag over time, offsets, state restored, final event count reconciliation (sent - rejected - late = processed), and whether duplicates could occur and how they are handled. Say honestly if the duplicate path was not triggered.
```

**8.7 Late-event demonstration**
```
Find one late event in the results: show whether it was included, updated a previous result or discarded, with the event time, watermark and window. Cross-check it against the producer's delay log.
```

---

## Phase 9: Debugging with the LLM (use these patterns whenever something fails)

**9.1 Error report pattern**
```
Here is the exact error and the last 30 lines of the log: <paste>. Here is what I ran: <command>. Here is what I expected: <expected>. Give me 3 hypotheses ranked by likelihood and the cheapest test for each. Do not change code yet.
```

**9.2 Wrong-number pattern**
```
This result looks wrong: <metric> = <value>, I expected about <value> because <reason>. Do not "fix" it. First write a brute-force calculation of the same quantity on a small input and show where the two differ.
```

**9.3 Minimal reproduction**
```
Reduce this failure to the smallest input and the fewest lines that still fail. Show me that example, then fix it, then add it as a regression test.
```

**9.4 Performance pattern**
```
The stage handles only <X> events/s. Measure first: time each step of one batch (parse, bloom, sketches, publish, snapshot) and show me the breakdown. Only then propose an optimisation and estimate the gain before implementing it.
```

**9.5 Explain-the-fix pattern**
```
Explain why the bug happened in two sentences a classmate would understand, and what invariant I should check next time. Add it to plan.md Risks and reference.md Known issues.
```

**9.6 Suspicion check**
```
What else in the code could be wrong in the same way as this bug? Search for similar patterns and list them, without changing anything.
```

---

## Phase 10: Understanding checks (do these WITHOUT the LLM open afterwards)

**10.1 Quiz me**
```
Quiz me on this project one question at a time, from easy to hard: Kafka topic flow, partitions vs consumers, Bloom filter, reservoir, event vs entity sampling, HLL, DGIM, watermarks, LSH S-curve, restart behaviour. Wait for my answer, then correct me and explain. Keep score in plan.md.
```

**10.2 TA simulation**
```
Act as the TA from section "TA Evaluation / Demonstration" of the assignment. Ask me the questions one by one, including a request for a small code change (for example change the DGIM k or the reservoir size and rerun). Judge my answers strictly.
```

**10.3 Weakest points**
```
Review the whole project as a sceptical examiner: where are claims not supported by measurements, which numbers are within noise, what limitations did we not write down? Update the README limitations and plan.md Risks.
```

**10.4 Rewrite from memory**
```
Pick the file I understand least. Delete its body, leave the function signatures and comments, and let me rewrite it. Then diff my version against the original and explain the differences.
```

---

## Phase 11: Documentation and submission

**11.1 README from reference.md**
```
Write README.md (max 4 pages) from reference.md and the measured results only. Include: exact commands, technology choice and reason, machine config, one paragraph per experiment with the main observation, known limitations. Every number must come from a file in results/; list the source file next to each table.
```

**11.2 LLM_USAGE.md**
```
Draft LLM_USAGE.md from the change log in reference.md: tools used, five prompts that mattered (I will paste my own real ones), cases where generated code was wrong and what changed. Leave the "what I can explain without the LLM" paragraph as TODO for me to write.
```

**11.3 Final checklist**
```
Walk through the assignment's final checklist item by item and show the file or result that proves each one. Mark gaps. Update plan.md so every box is either ticked with evidence or listed as a known limitation.
```

**11.4 Clean-checkout test**
```
Copy the project to a fresh folder, delete caches and run_all.sh from scratch. Report every step that fails or needs an undocumented manual action, fix the docs, and update reference.md "How to run".
```

---

## Habits to keep for every assignment

* **Predict before you run.** Write what you expect in plan.md; compare afterwards. Surprises are where you learn.
* **One small step per prompt**, and read the diff before the next prompt.
* **Always demand a brute-force check** for any algorithm and a hand check for any headline number.
* **Never accept a result from a stressed machine** (check memory/swap/CPU first).
* **Keep the change log honest**: wrong turns go into reference.md and LLM_USAGE.md, they are marks, not shame.
* **After each phase, close the chat window and explain that phase out loud** (or write 5 lines) before moving on.
