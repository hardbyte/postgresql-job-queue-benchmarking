#!/usr/bin/env python3
"""Soak awa's unique keys while the queue ring prunes finished jobs.

    DATABASE_URL=postgres://... <awa checkout>/awa-python/.venv/bin/python \
        scripts/awa_unique_soak.py --seconds 10800 --out DIR

Runs one awa runtime against an empty database, with the awa Python bindings
of the interpreter that runs it, and keeps its own ledger of every insert and
every handler call. It needs awa 0.6.21 or later (unique_opts "period").

Producers:
- plain: a pool of keys with the default unique options. A key may be accepted
  again only once its last job has finished, and must be accepted again once the ring has
  rotated --bound times since.
- period: a pool of keys held with unique_opts={"period": N}. A key is accepted
  at most once in a window (windows start at multiples of N seconds since the
  epoch), however often its job is pruned, and again in a later window.
- cancel: small batches with the next job to be claimed cancelled, so claims
  keep meeting a cancelled job at the head of a lane.
- filler: ordinary jobs, to keep the ring rotating and pruning.

Every accepted job must complete exactly once, except cancelled ones, which may
run at most once. Writes summary.json; exits 1 on a violation, 2 when the run
proves nothing (no key was refused, or the ring did not turn over).
"""

import argparse
import asyncio
import collections
import json
import os
import random
import time
from dataclasses import dataclass
from pathlib import Path

import awa


@dataclass
class PlainKey:
    key: int


@dataclass
class PeriodKey:
    key: int


@dataclass
class Batch:
    n: int


@dataclass
class Filler:
    n: int


class Soak:
    def __init__(self, options):
        self.o = options
        self.client = awa.AsyncClient(os.environ["DATABASE_URL"], max_connections=30)
        self.completed = collections.Counter()
        self.finished_at = {}
        self.finished_gen = {}
        self.generation = 0
        self.accepted = {}
        self.cancelled = set()
        self.counts = collections.Counter()
        self.violations = []
        self.samples = []
        self.stop = asyncio.Event()

    def violation(self, kind, **detail):
        self.counts[f"violation_{kind}"] += 1
        if len(self.violations) < 200:
            self.violations.append({"kind": kind, "at": time.time(), **detail})
            print("VIOLATION", kind, detail, flush=True)

    def register(self):
        for args_type, queue, pause in (
            (PlainKey, "plain", 0.01),
            (PeriodKey, "period", 0.01),
            (Batch, "cancel", 0.05),
            (Filler, "filler", 0.0),
        ):

            def bind(pause, queue):
                async def handle(job):
                    if pause:
                        await asyncio.sleep(pause)
                    self.completed[job.id] += 1
                    self.finished_at[job.id] = time.time()
                    if queue == "plain":
                        self.finished_gen[job.id] = self.generation

                return handle

            self.client.task(args_type, queue=queue)(bind(pause, queue))

    async def insert(self, lane, args, **kwargs):
        try:
            job = await self.client.insert(args, queue=lane, **kwargs)
        except awa.UniqueConflict:
            self.counts[f"{lane}_refused"] += 1
            return None
        self.counts[f"{lane}_accepted"] += 1
        self.accepted[job.id] = lane
        return job.id

    def overdue(self, owner):
        """Whether the ring has turned over since the job finished.

        An unclaimed job stops the ring, and rightly keeps every key with it,
        so the bound counts rotations, not seconds.
        """
        done = self.finished_gen.get(owner)
        return done is not None and self.generation - done > self.o.bound

    async def plain(self, keys):
        """Each key belongs to one producer, so its inserts never overlap."""
        owner = {}
        while not self.stop.is_set():
            key = random.choice(keys)
            overdue = self.overdue(owner.get(key))
            job = await self.insert(
                "plain", PlainKey(key), unique_opts={"by_args": True}
            )
            last = owner.get(key)
            if job is not None:
                if last is not None and not self.completed[last]:
                    self.violation(
                        "plain_accepted_while_owner_live", key=key, owner=last, job=job
                    )
                owner[key] = job
            elif last is None:
                self.violation("plain_refused_without_owner", key=key)
            elif overdue:
                self.violation(
                    "plain_key_not_released",
                    key=key,
                    owner=last,
                    rotations=self.generation - self.finished_gen[last],
                )
            await asyncio.sleep(random.uniform(0, 0.05))

    async def period(self, keys):
        owner = {}
        length = self.o.period
        while not self.stop.is_set():
            key = random.choice(keys)
            first = int(time.time()) // length
            job = await self.insert(
                "period",
                PeriodKey(key),
                unique_opts={"by_args": True, "period": length},
            )
            last = int(time.time()) // length
            held = owner.get(key)
            if job is not None:
                # Only an insert that began and ended in one window has a known window.
                if held is not None and first == last == held[1] == held[2]:
                    pruned = time.time() - self.finished_at.get(held[0], time.time())
                    self.violation(
                        "period_accepted_twice",
                        key=key,
                        window=first,
                        jobs=[held[0], job],
                        after_s=pruned,
                    )
                owner[key] = (job, first, last)
            elif held is None or held[2] < first:
                self.violation("period_refused_in_new_window", key=key, window=first)
            else:
                done = self.finished_at.get(held[0])
                if done is not None:
                    age = time.time() - done
                    self.counts["period_longest_hold_s"] = max(
                        self.counts["period_longest_hold_s"], int(age)
                    )
            await asyncio.sleep(random.uniform(0, 0.05))

    async def cancel(self):
        n = 0
        batch = []
        while not self.stop.is_set():
            # A backlog here would stop the ring.
            if any(j not in self.cancelled and not self.completed[j] for j in batch):
                await asyncio.sleep(0.05)
                continue
            jobs = batch = []
            for _ in range(8):
                n += 1
                jobs.append(await self.insert("cancel", Batch(n)))
            # The queue's two workers hold the first two, so the third is next.
            try:
                await self.client.cancel(jobs[2])
                self.cancelled.add(jobs[2])
                self.counts["cancelled"] += 1
            except awa.AwaError as error:
                # awa reports a finished job this way; it must then have run.
                if "job not found" not in str(error):
                    raise
                self.counts["cancelled_too_late"] += 1

    async def filler(self):
        n = 0
        while not self.stop.is_set():
            n += 1
            await self.insert("filler", Filler(n))
            await asyncio.sleep(
                1 / self.o.filler_rate * random.uniform(0, 2) * self.o.filler_tasks
            )

    async def query(self, sql):
        tx = await self.client.transaction()
        try:
            return await tx.fetch_one(sql)
        finally:
            await tx.rollback()

    async def find_ring(self):
        """Pick the relation that holds the queue ring's generation.

        0.7 records rotations in a ledger, and sets the generation in
        `queue_ring_state` to -1 once the ledger is authoritative. It keeps the
        ledger up to date before that too.
        """
        row = await self.query(
            "SELECT to_regclass('awa.queue_ring_rotations') IS NOT NULL AS ledger"
        )
        self.ring = (
            "(SELECT max(generation) AS generation FROM awa.queue_ring_rotations) AS ring"
            if row["ledger"]
            else "awa.queue_ring_state"
        )

    async def sample(self):
        ring = await self.query(
            "SELECT generation, (SELECT count(*) FROM awa.job_unique_claims) AS claims, "
            "(SELECT count(*) FROM awa.job_unique_claims WHERE job_id < 0) AS holds "
            f"FROM {self.ring}"
        )
        row = {"at": time.time(), **ring, "pending": self.pending()}
        self.samples.append(row)
        return row

    def pending(self):
        return sum(
            1
            for j in self.accepted
            if j not in self.cancelled and not self.completed[j]
        )

    async def watch_ring(self):
        while not self.stop.is_set():
            ring = await self.query(f"SELECT generation FROM {self.ring}")
            self.generation = ring["generation"]
            await asyncio.sleep(1)

    async def sampler(self):
        while not self.stop.is_set():
            print(json.dumps({**await self.sample(), **self.counts}), flush=True)
            try:
                await asyncio.wait_for(self.stop.wait(), 30)
            except TimeoutError:
                pass

    async def run(self):
        await self.client.migrate()
        await self.find_ring()
        self.register()
        await self.client.start(
            [("plain", 16), ("period", 16), ("cancel", 2), ("filler", 16)],
            leader_election_interval_ms=1000,
        )
        tasks = [self.sampler(), self.watch_ring(), self.cancel()]
        for i in range(8):
            tasks.append(self.plain(range(i, self.o.keys, 8)))
            tasks.append(self.period(range(i, self.o.keys, 8)))
        tasks += [self.filler() for _ in range(self.o.filler_tasks)]
        running = [asyncio.create_task(t) for t in tasks]
        done, _ = await asyncio.wait(
            running, timeout=self.o.seconds, return_when=asyncio.FIRST_EXCEPTION
        )
        self.stop.set()
        crashed = [repr(t.exception()) for t in done if t.exception()]
        await asyncio.gather(*running, return_exceptions=True)
        deadline = time.time() + self.o.drain
        while self.pending() and time.time() < deadline:
            await asyncio.sleep(0.5)
        # Long enough for a second run of a finished job to show itself.
        await asyncio.sleep(5)
        await self.sample()
        await self.client.shutdown(10000)

        for job, lane in self.accepted.items():
            runs = self.completed[job]
            if runs > 1:
                self.violation("ran_twice", lane=lane, job=job, runs=runs)
            elif runs == 0 and job not in self.cancelled:
                self.violation("lost", lane=lane, job=job)
        rotations = self.samples[-1]["generation"] - self.samples[0]["generation"]
        problems = list(crashed)
        # Twice the bound, so a key kept past it had time to show. 0.6 rotates about
        # once a second and 0.7 far less often, so time is no guide.
        if rotations <= 2 * self.o.bound:
            problems.append(f"the queue ring rotated only {rotations} times")
        if not self.counts["cancelled"]:
            problems.append("no job was cancelled")
        for lane in ("plain", "period"):
            if not self.counts[f"{lane}_refused"]:
                problems.append(f"no {lane} key was refused")
        if not self.violations and self.counts["plain_accepted"] <= self.o.keys:
            problems.append("no plain key was used twice")
        summary = {
            "awa": getattr(awa, "__version__", None),
            "options": vars(self.o) | {"out": str(self.o.out)},
            "jobs": len(self.accepted),
            "ring_rotations": rotations,
            "max_holds": max(s["holds"] for s in self.samples),
            "counts": dict(self.counts),
            "violations": self.violations,
            "inconclusive": problems,
            "samples": self.samples,
        }
        self.o.out.mkdir(parents=True, exist_ok=True)
        (self.o.out / "summary.json").write_text(json.dumps(summary, indent=1))
        print(
            json.dumps({k: v for k, v in summary.items() if k != "samples"}, indent=1)
        )
        return 1 if self.violations else 2 if problems else 0


def main():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--seconds", type=int, default=600)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--keys", type=int, default=400, help="keys in each pool")
    p.add_argument(
        "--period", type=int, default=120, help="seconds a period key is held"
    )
    p.add_argument(
        "--bound",
        type=int,
        default=40,
        help="ring rotations a finished job may keep its key for",
    )
    p.add_argument(
        "--filler-rate", type=float, default=100, help="ordinary jobs a second"
    )
    p.add_argument("--filler-tasks", type=int, default=8)
    p.add_argument("--drain", type=int, default=120)

    async def go():
        return await Soak(p.parse_args()).run()

    raise SystemExit(asyncio.run(go()))


if __name__ == "__main__":
    main()
