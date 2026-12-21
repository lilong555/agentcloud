"""Single-backend Program admission at an External Harness.

Shares one live queue between the two rule sets. No future action, output
length or arrival is visible. Decode progress is charged at the SSE usage tail.
"""

from dataclasses import dataclass
from threading import Condition
import time

TICK = 5.0
CAPACITY = 10240


@dataclass
class Program:
    tokens: int
    direct: bool
    acting: float | None = None
    paused: bool = False
    defer: bool = False


class Budget:
    def __init__(self, reserve, capacity=CAPACITY, clock=time.monotonic):
        self.reserve = reserve
        self.capacity = capacity
        self.programs = {}
        self.lock = Condition()
        self.clock = clock
        self.tick = clock() + TICK
        self.events = []

    def active(self):
        return [p for p in self.programs.values() if not p.paused]

    def charge(self, now):
        active = self.active()
        reasoning = sum(p.tokens for p in active if p.acting is None)
        half_life = 5 if self.reserve else 1
        acting = sum(
            p.tokens * 2 ** (-(now - p.acting) / half_life)
            for p in active
            if p.acting is not None
        )
        if self.reserve:
            acting = min(acting, max(0, self.capacity - reasoning) * 0.25)
        return reasoning + int(acting) + self.padding * len(active)

    @property
    def padding(self):
        return 100 if self.reserve else 0

    def available(self, now):
        remaining = self.capacity - self.charge(now)
        pending = [p for p in self.programs.values() if p.paused and p.acting is None]
        if not self.reserve or not pending or remaining < 0:
            return remaining
        free = (
            self.capacity
            - sum(p.tokens for p in self.active() if p.acting is None)
            - self.padding * len(self.active())
        )
        if any(p.direct for p in pending):
            return free
        # One likely returning context, with the study's 60 s aging and loan.
        headroom = max(
            (
                int(p.tokens * min(1, 60 / max(1, now - p.acting)))
                for p in self.programs.values()
                if p.acting is not None
            ),
            default=0,
        )
        headroom = min(headroom, self.capacity // 4)
        if len(pending) > 1:
            borrowed = max(
                0,
                headroom - max(0, free - min(p.tokens + self.padding for p in pending)),
            )
            if borrowed:
                self.events.append(dict(event="loan", tokens=borrowed))
                headroom -= borrowed
        return min(remaining, max(0, free - headroom))

    def reevaluate(self, now):
        if now < self.tick:
            return
        self.tick += TICK * (1 + int((now - self.tick) // TICK))
        if self.charge(now) > self.capacity:
            # In-flight work may yield only after completion. Idle work yields first.
            projected = self.charge(now)
            for sid, p in sorted(
                self.programs.items(),
                key=lambda v: (v[1].acting is None, v[1].tokens, v[0]),
            ):
                if projected <= self.capacity:
                    break
                if p.paused:
                    continue
                if p.acting is not None:
                    p.paused = True
                    projected = self.charge(now)
                else:
                    projected -= p.tokens + self.padding
                    p.defer = True
            return
        for sid, p in sorted(
            self.programs.items(),
            key=lambda v: (v[1].acting is not None, v[1].tokens, v[0]),
        ):
            if not p.paused:
                continue
            cost = (
                p.tokens
                if p.acting is None
                else int(
                    p.tokens * 2 ** (-(now - p.acting) / (5 if self.reserve else 1))
                )
            )
            if cost + self.padding <= self.available(now):
                p.paused = False
                self.events.append(dict(event="restore", session=sid))
        self.lock.notify_all()

    def acquire(self, sid, prompt, direct):
        start = self.clock()
        if not 0 < prompt <= self.capacity - self.padding:
            raise ValueError("outside logical budget")
        with self.lock:
            self.reevaluate(start)
            prior = self.programs.get(sid)
            if prior and prior.acting is None:
                raise ValueError("concurrent call within a serial Program")
            busy = sum(p.tokens for p in self.active() if p.acting is None)
            reason = "active"
            if prior is None:
                queued = (
                    any(p.paused for p in self.programs.values())
                    or self.charge(start) + prompt + self.padding > self.capacity
                )
                reason = "initial" if queued else "active"
            elif prior.paused:
                queued = True
                reason = "paused"
            elif (
                self.reserve
                and not direct
                and busy
                and busy + prompt > self.capacity * 0.75
            ):
                queued = True
                reason = "user_reserve"
            else:
                queued = False
            p = Program(prompt, direct, paused=queued)
            self.programs[sid] = p
            self.events.append(
                dict(
                    session=sid,
                    event=reason,
                    request_tokens=prompt,
                    reasoning=busy,
                    direct=direct,
                )
            )
            while p.paused:
                now = self.clock()
                if now - start >= 90:
                    del self.programs[sid]
                    self.events.append(dict(event="timeout", session=sid))
                    self.lock.notify_all()
                    raise TimeoutError("logical admission deadline")
                self.lock.wait(max(0.001, min(self.tick, start + 90) - now))
                self.reevaluate(self.clock())
            return self.clock() - start, reason

    def finish(self, sid, usage, terminal=False):
        with self.lock:
            now = self.clock()
            self.reevaluate(now)
            p = self.programs[sid]
            if p.acting is not None or p.paused:
                raise RuntimeError("missing active Program")
            if terminal:
                del self.programs[sid]
            else:
                p.tokens = usage
                p.acting = now
                p.paused = p.defer
                p.defer = False
            self.lock.notify_all()
