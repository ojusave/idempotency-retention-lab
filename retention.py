"""Local HTTP reproduction with controlled logical time; no external services."""
from __future__ import annotations
import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from http.client import HTTPConnection, RemoteDisconnected
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import platform
import sqlite3
import threading
from pathlib import Path

TTL = 10  # logical ticks; expiry boundary is inclusive
POLICIES = ('admission', 'response', 'pending-only', 'completion', 'cancel-signal')
KEY = '"example-key"'

@dataclass
class Operation:
    ident: int
    key: str
    payload: bytes
    admitted: int
    expires: int | None
    early: bool
    state: str = 'pending'
    terminal: int | None = None
    done: threading.Event = field(default_factory=threading.Event)
    cancel_requested: bool = False

class Resource:
    def __init__(self, policy: str):
        self.policy = policy
        self.now = 0
        self.lock = threading.RLock()
        self.changed = threading.Condition(self.lock)
        self.by_key: dict[str, Operation] = {}
        self.ops: dict[int, Operation] = {}
        self.trace = []
        self.db = sqlite3.connect(':memory:', check_same_thread=False)
        # Deliberately no uniqueness constraint on the logical key: observe
        # duplicate effects rather than masking them with secondary deduplication.
        self.db.execute('create table effects (operation integer primary key, key text)')
    def log(self, event, **data):
        self.trace.append(dict(t=self.now, event=event, **data))
    def at(self, tick):
        with self.lock:
            if tick < self.now:
                raise ValueError("time must be monotonic")
            self.now = tick
            self.log('advance')
            self.sweep()
    def sweep(self):
        # Called only with the lock held.
        for key, op in list(self.by_key.items()):
            if op.expires is not None and self.now >= op.expires:
                del self.by_key[key]
                self.log('expire', op=op.ident, state=op.state, deadline=op.expires)
    def admit(self, key, payload, early):
        with self.changed:
            self.sweep()
            op = self.by_key.get(key)
            if op is not None:
                code = 422 if op.payload != payload else {
                    'pending': 409, 'succeeded': 201, 'cancelled': 410
                }[op.state]
                self.log('retry', op=op.ident, status=code)
                return code, op, False
            ident = len(self.ops) + 1
            # Under the response policy, an early 202 starts the timer.
            deadline = self.now + TTL if self.policy == 'admission' else None
            op = Operation(ident, key, payload, self.now, deadline, early)
            self.by_key[key] = self.ops[ident] = op
            self.log('admit', op=ident, deadline=deadline)
            self.changed.notify_all()
            return None, op, True
    def response(self, op, code, lost=False):
        with self.lock:
            if self.policy == 'response' and op.expires is None:
                op.expires = self.now + TTL
            self.log('response-lost' if lost else 'response', op=op.ident, status=code)
    def cancel(self, ident, confirmed=False):
        with self.lock:
            op = self.ops[ident]
            if op.state != 'pending':
                return
            op.cancel_requested = True
            self.log('cancel-signal', op=ident)
            if self.policy == 'cancel-signal':
                # Negative control: treating a cancellation request as proof.
                op.expires = self.now + TTL
            if confirmed:
                self.finish(ident, cancelled=True)
    def finish(self, ident, cancelled=False):
        with self.lock:
            op = self.ops[ident]
            if op.state != 'pending':
                self.log('late-worker-denied', op=ident, state=op.state)
                return False
            # Simulated atomic effect/terminal transition under one lock.
            # An expired pending op still has execution authority in bad policies.
            if not cancelled:
                self.db.execute('insert into effects values (?, ?)', (ident, op.key))
                self.db.commit()
            op.state = 'cancelled' if cancelled else 'succeeded'
            op.terminal = self.now
            if self.policy in ('completion', 'cancel-signal'):
                op.expires = self.now + TTL
            elif self.policy == 'pending-only':
                op.expires = max(self.now, op.admitted + TTL)
            self.log('terminal', op=ident, state=op.state, deadline=op.expires)
            op.done.set()
            self.sweep()
            return True
    def wait_admitted(self, n):
        with self.changed:
            if not self.changed.wait_for(lambda: len(self.ops) >= n, timeout=5):
                raise TimeoutError(f'expected {n} admissions')
    def snapshot(self):
        with self.lock:
            self.sweep()
            rows = self.db.execute('select operation,key from effects order by operation').fetchall()
            return dict(effects=len(rows), effect_operations=[r[0] for r in rows],
                        admissions=len(self.ops), retained={k:v.ident for k,v in self.by_key.items()},
                        ops=[dict(id=o.ident,state=o.state,admitted=o.admitted,
                                  terminal=o.terminal,deadline=o.expires) for o in self.ops.values()])
    def lookup(self):
        # A state query sees only effects, not admitted/in-flight work.
        with self.lock:
            count = self.db.execute('select count(*) from effects').fetchone()[0]
            self.log('lookup', effects=count)
            return count

class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    def log_message(self, *args): pass
    def send_json(self, status, obj):
        body = json.dumps(obj).encode()
        self.send_response(status)
        self.send_header('Content-Type','application/json')
        self.send_header('Content-Length',str(len(body)))
        self.send_header('Connection','close')
        self.end_headers()
        self.wfile.write(body)
        self.close_connection = True
    def do_GET(self):
        self.send_json(200, {'effects':self.server.resource.lookup()})
    def do_POST(self):
        r = self.server.resource
        payload = self.rfile.read(int(self.headers.get('Content-Length','0')))
        early = self.headers.get('X-Test-Early') == '1'
        lost = self.headers.get('X-Test-Lose-Response') == '1'
        code, op, new = r.admit(self.headers['Idempotency-Key'], payload, early)
        if new:
            if early:
                code = 202
            else:
                if not op.done.wait(timeout=5):
                    self.send_json(500, {'error':'fixture wait timed out'})
                    return
                code = 201 if op.state == 'succeeded' else 410
            r.response(op, code, lost)
        if lost and new:
            # Intentionally drop connection with zero response bytes,
            # after the resource has recorded the actual outcome.
            self.close_connection = True
            return
        self.send_json(code, {'operation':op.ident, 'state':op.state})

class Server(ThreadingHTTPServer):
    request_queue_size = 32

class Lab:
    def __init__(self, policy):
        self.r = Resource(policy)
    def __enter__(self):
        self.server = Server(('127.0.0.1',0), Handler)
        self.server.resource = self.r
        self.server.timeout = 0.1
        self.t = threading.Thread(target=self.server.serve_forever, kwargs={'poll_interval':0.01}, daemon=True)
        self.t.start()
        return self
    def __exit__(self, *args):
        self.server.shutdown()
        self.server.server_close()
        self.t.join()
        self.r.db.close()
    def request(self, early=True, lost=False, payload=b'intent-A', method='POST'):
        conn = HTTPConnection('127.0.0.1', self.server.server_port, timeout=8)
        try:
            conn.request(method, '/operation', body=payload if method=='POST' else None,
                         headers={'Idempotency-Key':KEY,'X-Test-Early':str(int(early)),
                                  'X-Test-Lose-Response':str(int(lost))})
            resp = conn.getresponse()
            return resp.status, json.loads(resp.read())
        except RemoteDisconnected:
            if not lost:
                raise
            return 'lost', None
        finally:
            conn.close()
    def simultaneous(self, n=8):
        start = threading.Barrier(n)
        def send():
            start.wait(timeout=5)
            return self.request()
        with ThreadPoolExecutor(max_workers=n) as pool:
            return list(pool.map(lambda _:send(), range(n)))

def check(value, expected, name):
    if value != expected:
        raise AssertionError(f'{name}: expected {expected!r}, got {value!r}')

def status(pair): return pair[0]
def statuses(pairs): return sorted(status(x) for x in pairs)

def captured(name, policy, test):
    with Lab(policy) as lab:
        observed = test(lab)
        return dict(case=name, policy=policy, observed=observed,
                    final=lab.r.snapshot(), trace=lab.r.trace)

def running(lab):
    r=lab.r
    check(status(lab.request()),202,'admit')
    r.at(11)
    check(lab.request(method='GET')[1]['effects'],0,'empty outcome query')
    response=lab.request()
    expected=202 if r.policy in ('admission','response') else 409
    check(status(response),expected,'retry while original still pending')
    r.at(15)
    r.finish(1)
    if expected==202: r.finish(2)
    check(r.snapshot()['effects'],2 if expected==202 else 1,'effects')
    return dict(retry=status(response), lookup=0)

def pending_only(lab):
    r=lab.r
    lab.request()
    r.at(15); r.finish(1)
    r.at(16)
    reply=lab.request()
    expected=202 if r.policy=='pending-only' else 201
    check(status(reply),expected,'full retention after long operation')
    if expected==202: r.finish(2)
    check(r.snapshot()['effects'],2 if expected==202 else 1,'effects')
    return dict(retry=status(reply))

def cancellation_signal(lab):
    r=lab.r
    lab.request(); r.at(2); r.cancel(1)
    r.at(13); reply=lab.request()
    expected=202 if r.policy=='cancel-signal' else 409
    check(status(reply),expected,'unconfirmed cancellation still pending')
    r.at(15); r.finish(1)
    if expected==202: r.finish(2)
    check(r.snapshot()['effects'],2 if expected==202 else 1,'effects')
    return dict(retry=status(reply))

def confirmed_cancellation(lab):
    r=lab.r
    lab.request(); r.at(4); r.cancel(1,confirmed=True)
    r.at(13); before=lab.request()
    check(status(before),410,'replay cancelled outcome')
    check(r.finish(1),False,'old worker fenced')
    check(r.snapshot()['effects'],0,'no effect before expiry')
    r.at(14); boundary=lab.request()
    check(status(boundary),202,'new generation at expiry')
    check(r.finish(1),False,'old worker still fenced')
    r.finish(2)
    check(r.snapshot()['effect_operations'],[2],'only replacement effect')
    return dict(before_expiry=status(before),at_expiry=status(boundary))

def lost_response(lab):
    r=lab.r
    with ThreadPoolExecutor(max_workers=1) as ex:
        f=ex.submit(lab.request,False,True)
        r.wait_admitted(1); r.at(8); r.finish(1)
        check(status(f.result(timeout=8)),'lost','real disconnected response')
    r.at(9); conservative=lab.request()
    check(status(conservative),201,'before first-send+TTL')
    r.at(11); after=lab.request()
    expected=202 if r.policy=='admission' else 201
    check(status(after),expected,'after admission TTL')
    if expected==202: r.finish(2)
    else:
        r.at(17)
        check(status(lab.request()),201,'before completion TTL')
    return dict(first_response='lost',retry_t9=status(conservative),retry_t11=status(after))

def lost_accepted(lab):
    r=lab.r
    check(status(lab.request(lost=True)), 'lost', 'lost 202')
    r.at(11); reply=lab.request()
    bad=r.policy=='response'
    check(status(reply),202 if bad else 409,'retry after lost 202')
    r.at(15); r.finish(1)
    if bad: r.finish(2)
    check(r.snapshot()['effects'],2 if bad else 1,'effects')
    return dict(first_response='lost-202',retry=status(reply))

def unresolved(lab):
    r=lab.r
    lab.request(); r.at(2); r.cancel(1)
    r.at(1000); reply=lab.request()
    check(status(reply),409,'unknown outcome stays protected')
    check(r.snapshot()['ops'][0]['deadline'],None,'no expiry while uncertain')
    r.cancel(1,confirmed=True); r.at(1009)
    check(status(lab.request()),410,'full retention after proof of cancellation')
    check(r.snapshot()['effects'],0,'no external effect')
    return dict(retry=status(reply),terminal_replay=410)

def concurrent(lab):
    r=lab.r
    lab.request(); r.at(11)
    replies=lab.simultaneous()
    bad=r.policy in ('admission','response')
    check(statuses(replies),[202]+[409]*7 if bad else [409]*8,'concurrent retries')
    r.at(15); r.finish(1)
    if bad: r.finish(2)
    check(r.snapshot()['effects'],2 if bad else 1,'effects')
    if not bad:
        r.at(24); replay=lab.simultaneous()
        check(statuses(replay),[201]*8,'concurrent terminal replay')
        check({x[1]['operation'] for x in replay},{1},'same original identity')
        check(r.snapshot()['admissions'],1,'no extra claims')
    return dict(pending_statuses=statuses(replies), terminal_statuses=statuses(replay) if not bad else None)

def boundary(lab):
    r=lab.r
    lab.request(); r.at(15); r.finish(1)
    r.at(24); reply=lab.request()
    check(status(reply),201,'one tick before expiry')
    check(status(lab.request(payload=b'intent-B')),422,'payload mismatch during retention')
    r.at(25); replies=lab.simultaneous()
    check(statuses(replies),[202]+[409]*7,'post-expiry generation serialized')
    r.finish(2); check(r.snapshot()['effects'],2,'permitted post-expiry duplicate')
    return dict(before_expiry=status(reply),at_expiry=statuses(replies))

def delayed_arrival(lab):
    r=lab.r
    lab.request(); r.at(8); r.finish(1)
    # Logical client dispatch at t=9 (within send-based horizon).
    # Transport delay deliberately modeled, not measured.
    r.at(9); r.log('client-dispatch', arrives=19)
    r.at(19); reply=lab.request()
    check(status(reply),202,'arrival after server expiry')
    r.finish(2)
    check(r.snapshot()['effects'],2,'dispatch deadline alone insufficient')
    return dict(dispatch=9, arrival=19, expiry=18, retry=status(reply))

def run(rounds):
    records=[]
    for p in ('admission','response','completion'):
        records.append(captured('early-202-empty-lookup',p,running))
    for p in ('pending-only','completion'):
        records.append(captured('full-post-completion-window',p,pending_only))
    for p in ('cancel-signal','completion'):
        records.append(captured('unconfirmed-cancellation',p,cancellation_signal))
    records.append(captured('confirmed-cancellation','completion',confirmed_cancellation))
    for p in ('admission','response','completion'):
        records.append(captured('lost-response',p,lost_response))
    for p in ('response','completion'):
        records.append(captured('lost-202',p,lost_accepted))
    records.append(captured('unresolved-operation','completion',unresolved))
    for p in ('admission','response','completion'):
        for i in range(rounds):
            result=captured('concurrent-retries',p,concurrent); result['round']=i+1; records.append(result)
    records.append(captured('expiry-boundary','completion',boundary))
    records.append(captured('delayed-arrival','completion',delayed_arrival))
    return dict(python=platform.python_version(), sqlite=sqlite3.sqlite_version,
                ttl=TTL, concurrency_rounds=rounds, records=records)

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--rounds',type=int,default=20)
    parser.add_argument('--out',type=Path,default=Path('results/retention.json'))
    args=parser.parse_args()
    if args.rounds<1: parser.error('rounds must be positive')
    result=run(args.rounds)
    args.out.parent.mkdir(parents=True,exist_ok=True)
    args.out.write_text(json.dumps(result,indent=2)+'\n')
    print(f"PASS: {len(result['records'])} scenario-policy executions; {args.rounds} synchronized concurrency rounds per selected policy.")
    for case in sorted({x['case'] for x in result['records']}):
        for policy in sorted({x['policy'] for x in result['records'] if x['case']==case}):
            group=[x for x in result['records'] if x['case']==case and x['policy']==policy]
            print(case,policy,'n='+str(len(group)), 'effects='+str([x['final']['effects'] for x in group]), 'observed='+json.dumps(group[0]['observed']))
