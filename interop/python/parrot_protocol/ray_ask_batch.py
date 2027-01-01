# SPDX-License-Identifier: AGPL-3.0-only
"""Collect ready results from independent, gateway-admitted Ray ASK calls."""
from collections import deque
import threading

from .trace import transferred_scope
from .wire import ERR_OVERLOADED, split_reply_to, with_reply_to_prefix

# Ray transports a top-level bytes argument directly. Bound the additional
# copies for large payloads and retain one independent ObjectRef per ASK.
PACK_LIMIT = 4096


class RayAskBatch:
    def __init__(self, size, pool, worker, ray, route_error, reply, fail):
        self.size = size
        self.pool = pool
        self.worker = worker
        self.packed = getattr(getattr(worker, 'ask_packed', None), 'remote', None)
        self.ray = ray
        self.route_error = route_error
        self.reply = reply
        self.fail = fail
        self.queued = deque()
        self.stopped = threading.Event()
        self.submission = threading.Condition()
        self.submitting = False

    def add(self, cid, address, path, key, payload, permit):
        self.queued.append((cid, address, path, key, payload, permit))
        if len(self.queued) == self.size:
            self.flush()

    @staticmethod
    def _discard(items):
        while items:
            items.popleft()[-1].release()

    def close(self):
        with self.submission:
            self.stopped.set()
            self.submission.notify_all()
        self._discard(self.queued)

    def flush(self):
        if not self.queued:
            return
        items, self.queued = self.queued, deque()
        try:
            task = self.pool.submit(self._run, items)
        except Exception:
            error = dict(ok=False, code=ERR_OVERLOADED, detail='gateway ASK scheduling unavailable')
            while items:
                cid, address, _, _, _, permit = items.popleft()
                self._complete((cid, address, permit), error)
            return
        except BaseException:
            self._discard(items)
            raise
        # A cancelled executor job never transferred its permits to Ray.
        task.add_done_callback(lambda future: self._discard(items) if future.cancelled() else None)

    def _complete(self, owner, result):
        cid, address, permit = owner
        try:
            if isinstance(result, bytes):
                pair = split_reply_to(result)
                if pair is None:
                    raise ValueError('invalid packed ASK reply')
                result = dict(ok=True, key=pair[0], payload=pair[1])
            self.reply(cid, address, result)
        except BaseException as error:
            self.fail(cid, address, error)
        finally:
            permit.release()

    def _submit_one(self, item, pending):
        cid, address, path, key, payload, permit = item
        if self.stopped.is_set():
            permit.release()
            return
        try:
            error = self.route_error(path)
            if error is not None:
                self._complete((cid, address, permit), error)
                return
            if self.packed is not None and len(payload) + len(path) + len(key) <= PACK_LIMIT:
                ref = self.packed(with_reply_to_prefix(path, with_reply_to_prefix(key, payload)))
            else:
                ref = self.worker.ask.remote(path, key, payload)
            pending[ref] = (cid, address, permit)
        except BaseException as error:
            try:
                self.fail(cid, address, error)
            finally:
                permit.release()

    def _finish_refs(self, ready, pending, *, probe=False):
        try:
            results = self.ray.get(ready, timeout=0.001) if probe else self.ray.get(ready)
        except BaseException:
            if probe:
                # A timeout or a failed result says nothing about the other
                # tasks. Only read individual results after checking readiness.
                return False
            # One failed Ray task can fail the list operation. Inspect the
            # original references individually without resubmitting user work.
            for ref in ready:
                owner = pending.pop(ref)
                try:
                    result = self.ray.get(ref)
                except BaseException as error:
                    try:
                        self.fail(owner[0], owner[1], error)
                    finally:
                        owner[2].release()
                else:
                    self._complete(owner, result)
        else:
            for ref, result in zip(ready, results):
                self._complete(pending.pop(ref), result)
        return True

    def _run(self, items):
        pending = {}
        # Concurrent submissions on a single Ray handle contend in the driver.
        # Other groups can still collect results while this group submits.
        with self.submission:
            self.submission.wait_for(lambda: not self.submitting or self.stopped.is_set())
            if self.stopped.is_set():
                self._discard(items)
                return
            self.submitting = True
        try:
            with transferred_scope(None):
                while items:
                    self._submit_one(items.popleft(), pending)
        finally:
            with self.submission:
                self.submitting = False
                self.submission.notify()
        # Use the existing one-millisecond collection window for a single
        # bulk read. Slow groups fall back to incremental collection.
        probe = len(pending) > 1
        if probe and self._finish_refs(list(pending), pending, probe=True):
            return
        while pending:
            refs = list(pending)
            ready = refs
            if len(refs) > 1:
                try:
                    ready, _ = self.ray.wait(refs, num_returns=len(refs), timeout=0 if probe else 0.001)
                    probe = False
                    if not ready:
                        ready, _ = self.ray.wait(refs, num_returns=1)
                except Exception:
                    # A driver failure still requires a terminal disposition
                    # for every already submitted reference.
                    ready = refs
            self._finish_refs(ready, pending)
