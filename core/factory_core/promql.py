"""A small PromQL subset: parser plus a range-query evaluator over the TSDB.

Supported grammar (enough for golden signals and alert rules):

    expr      := term (('+' | '-') term)*
    term      := unary (('*' | '/') unary)*
    unary     := '-' unary | primary
    primary   := NUMBER
               | '(' expr ')'
               | AGG [by (l1, l2)] '(' expr ')' [by (l1, l2)]
               | FUNC '(' args ')'
               | selector
    selector  := metric_name ['{' matcher (',' matcher)* '}'] ['[' duration ']']
    matcher   := label ('=' | '!=' | '=~' | '!~') "string"

    AGG  : sum avg max min count
    FUNC : rate(v[d]) increase(v[d]) avg_over_time(v[d]) max_over_time(v[d])
           histogram_quantile(phi, v) clamp_min(v, s) clamp_max(v, s)

Semantics follow Prometheus where it matters and are simplified where noted:
  * Instant selectors take the latest sample within a lookback window.
  * rate()/increase() handle counter resets but do not extrapolate to the
    window edges (Prometheus does); over a full window the difference is small.
  * Vector-vector arithmetic matches on identical label sets (no on/ignoring).
  * Missing data is ``None`` (a gap), never 0, so gaps stay visible.
"""

from __future__ import annotations

import math
import re

AGGS = {"sum", "avg", "max", "min", "count"}
RANGE_FUNCS = {"rate", "increase", "avg_over_time", "max_over_time"}
FUNCS = RANGE_FUNCS | {"histogram_quantile", "clamp_min", "clamp_max"}

_TOKEN = re.compile(
    r"""
    (?P<ws>\s+)
  | (?P<num>\d+(?:\.\d+)?(?:[eE][-+]?\d+)?)
  | (?P<ident>[A-Za-z_:][A-Za-z0-9_:]*)
  | (?P<str>"(?:[^"\\]|\\.)*")
  | (?P<op>=~|!~|!=|[-+*/(){}\[\],=])
""",
    re.VERBOSE,
)

_DURATION = re.compile(r"^(\d+)([smhd])$")
_UNITS = {"s": 1, "m": 60, "h": 3600, "d": 86400}


class QueryError(ValueError):
    pass


def parse_duration(text: str) -> int:
    m = _DURATION.match(text.strip())
    if not m:
        raise QueryError(f"bad duration {text!r}")
    return int(m.group(1)) * _UNITS[m.group(2)]


def tokenize(src: str):
    pos, out = 0, []
    while pos < len(src):
        if src[pos] == "[":
            end = src.find("]", pos)
            if end < 0:
                raise QueryError("unterminated range")
            out.append(("range", parse_duration(src[pos + 1 : end])))
            pos = end + 1
            continue
        m = _TOKEN.match(src, pos)
        if not m:
            raise QueryError(f"unexpected character {src[pos]!r} at {pos}")
        pos = m.end()
        kind = m.lastgroup
        if kind == "ws":
            continue
        text = m.group(kind)
        if kind == "num":
            out.append(("num", float(text)))
        elif kind == "str":
            out.append(("str", bytes(text[1:-1], "utf-8").decode("unicode_escape")))
        else:
            out.append((kind, text))
    out.append(("eof", None))
    return out


class Parser:
    def __init__(self, src: str):
        self.toks = tokenize(src)
        self.i = 0

    def peek(self, k=0):
        return self.toks[self.i + k]

    def take(self, kind=None, value=None):
        tok = self.toks[self.i]
        if kind and tok[0] != kind or value is not None and tok[1] != value:
            raise QueryError(f"expected {value or kind}, got {tok[1]!r}")
        self.i += 1
        return tok

    def accept(self, kind, value=None):
        tok = self.toks[self.i]
        if tok[0] == kind and (value is None or tok[1] == value):
            self.i += 1
            return tok
        return None

    def parse(self):
        node = self.expr()
        self.take("eof")
        return node

    def expr(self):
        node = self.term()
        while self.peek()[0] == "op" and self.peek()[1] in "+-":
            op = self.take()[1]
            node = ("bin", op, node, self.term())
        return node

    def term(self):
        node = self.unary()
        while self.peek()[0] == "op" and self.peek()[1] in "*/":
            op = self.take()[1]
            node = ("bin", op, node, self.unary())
        return node

    def unary(self):
        if self.accept("op", "-"):
            return ("bin", "*", ("num", -1.0), self.unary())
        return self.primary()

    def _by_clause(self):
        if self.peek() == ("ident", "by"):
            self.take()
            self.take("op", "(")
            labels = []
            while not self.accept("op", ")"):
                labels.append(self.take("ident")[1])
                self.accept("op", ",")
            return tuple(labels)
        return None

    def primary(self):
        tok = self.peek()
        if tok[0] == "num":
            self.take()
            return ("num", tok[1])
        if tok == ("op", "("):
            self.take()
            node = self.expr()
            self.take("op", ")")
            return node
        if tok[0] != "ident":
            raise QueryError(f"unexpected {tok[1]!r}")
        name = tok[1]
        if name in AGGS and self.peek(1)[0] in ("op", "ident") and (
            self.peek(1) == ("op", "(") or self.peek(1) == ("ident", "by")
        ):
            self.take()
            by = self._by_clause()
            self.take("op", "(")
            inner = self.expr()
            self.take("op", ")")
            if by is None:
                by = self._by_clause()
            return ("agg", name, by, inner)
        if name in FUNCS and self.peek(1) == ("op", "("):
            self.take()
            self.take("op", "(")
            args = [self.expr()]
            while self.accept("op", ","):
                args.append(self.expr())
            self.take("op", ")")
            return ("func", name, args)
        return self.selector()

    def selector(self):
        name = self.take("ident")[1]
        matchers = []
        if self.accept("op", "{"):
            while not self.accept("op", "}"):
                label = self.take("ident")[1]
                op = self.take("op")[1]
                if op not in ("=", "!=", "=~", "!~"):
                    raise QueryError(f"bad matcher op {op}")
                value = self.take("str")[1]
                matchers.append((label, op, value))
                self.accept("op", ",")
        rng = None
        if self.peek()[0] == "range":
            rng = self.take()[1]
        return ("sel", name, tuple(matchers), rng)


def parse(src: str):
    return Parser(src).parse()


def _matcher_fn(label, op, value):
    if op == "=":
        return lambda d: d.get(label, "") == value
    if op == "!=":
        return lambda d: d.get(label, "") != value
    rx = re.compile(f"^(?:{value})$")
    if op == "=~":
        return lambda d: bool(rx.match(d.get(label, "")))
    return lambda d: not rx.match(d.get(label, ""))


def _max_range(node) -> int:
    if node[0] == "sel":
        return node[3] or 0
    children = []
    if node[0] == "bin":
        children = [node[2], node[3]]
    elif node[0] == "agg":
        children = [node[3]]
    elif node[0] == "func":
        children = node[2]
    return max((_max_range(c) for c in children), default=0)


class Evaluator:
    """Evaluates a parsed expression at every step of [start, end]."""

    def __init__(self, tsdb, start: int, end: int, step: int, lookback: int = 300):
        if step <= 0:
            raise QueryError("step must be positive")
        self.tsdb = tsdb
        self.start, self.end, self.step = start, end, step
        self.steps = list(range(start, end + 1, step))
        self.lookback = lookback
        self.tier = None

    # -- public -----------------------------------------------------------
    def run(self, node):
        window = _max_range(node)
        self.tier = self.tsdb.choose_tier(self.start - window, self.step)
        res = self.tsdb.tiers[self.tier].resolution
        self.lookback = max(self.lookback, 2 * res)
        return self.eval(node)

    # -- nodes --------------------------------------------------------------
    def eval(self, node):
        kind = node[0]
        if kind == "num":
            return node[1]
        if kind == "sel":
            if node[3] is not None:
                raise QueryError("range vector must be wrapped in a function")
            return self._instant(node)
        if kind == "func":
            return self._func(node)
        if kind == "agg":
            return self._agg(node)
        if kind == "bin":
            return self._binary(node)
        raise QueryError(f"unknown node {kind}")

    def _fetch(self, node, extra: int):
        _, name, matchers, _ = node
        fns = [_matcher_fn(*m) for m in matchers]
        lo = self.start - extra - self.lookback
        for s in self.tsdb.select(name, fns):
            ts, vs = s.tier_range(self.tier, lo, self.end)
            yield s.labels, ts, vs

    def _instant(self, node):
        out = {}
        steps, lookback = self.steps, self.lookback
        for labels, ts, vs in self._fetch(node, 0):
            vals = [None] * len(steps)
            j, m = 0, len(ts)
            for i, t in enumerate(steps):
                while j < m and ts[j] <= t:
                    j += 1
                if j and t - ts[j - 1] <= lookback:
                    vals[i] = vs[j - 1]
            out[labels] = vals
        return out

    def _windowed(self, node, fname):
        sel = node
        if sel[0] != "sel" or sel[3] is None:
            raise QueryError(f"{fname}() needs a range vector like metric[5m]")
        w = sel[3]
        out = {}
        steps = self.steps
        for labels, ts, vs in self._fetch(sel, w):
            m = len(ts)
            vals = [None] * len(steps)
            if fname in ("rate", "increase"):
                adj, corr, prev = [], 0.0, None
                for v in vs:
                    if prev is not None and v < prev:
                        corr += prev  # counter reset
                    adj.append(v + corr)
                    prev = v
            elif fname == "avg_over_time":
                prefix = [0.0]
                for v in vs:
                    prefix.append(prefix[-1] + v)
            a = b = 0
            for i, t in enumerate(steps):
                while b < m and ts[b] <= t:
                    b += 1
                while a < b and ts[a] <= t - w:
                    a += 1
                n = b - a  # points in (t - w, t]
                if fname in ("rate", "increase"):
                    if n >= 2:
                        dt = ts[b - 1] - ts[a]
                        r = (adj[b - 1] - adj[a]) / dt if dt > 0 else 0.0
                        vals[i] = r if fname == "rate" else r * w
                elif fname == "avg_over_time":
                    if n:
                        vals[i] = (prefix[b] - prefix[a]) / n
                elif n:
                    vals[i] = max(vs[a:b])
            out[labels] = vals
        return out

    def _func(self, node):
        _, fname, args = node
        if fname in RANGE_FUNCS:
            if len(args) != 1:
                raise QueryError(f"{fname}() takes one argument")
            return self._windowed(args[0], fname)
        if fname == "histogram_quantile":
            q = self.eval(args[0])
            if not isinstance(q, float):
                raise QueryError("histogram_quantile phi must be a number")
            return self._histogram_quantile(q, self.eval(args[1]))
        if fname in ("clamp_min", "clamp_max"):
            vec, bound = self.eval(args[0]), self.eval(args[1])
            pick = max if fname == "clamp_min" else min
            return self._map(vec, lambda v: pick(v, bound))
        raise QueryError(f"unknown function {fname}")

    def _histogram_quantile(self, q, vec):
        groups: dict = {}
        for labels, vals in vec.items():
            le = dict(labels).get("le")
            if le is None:
                continue
            bound = math.inf if le == "+Inf" else float(le)
            key = tuple(kv for kv in labels if kv[0] != "le")
            groups.setdefault(key, []).append((bound, vals))
        out = {}
        for key, buckets in groups.items():
            buckets.sort(key=lambda b: b[0])
            vals = [None] * len(self.steps)
            for i in range(len(self.steps)):
                counts, running = [], 0.0
                for bound, series in buckets:
                    v = series[i]
                    if v is None:
                        counts = None
                        break
                    running = max(running, v)  # keep cumulative counts monotonic
                    counts.append((bound, running))
                if not counts or counts[-1][1] <= 0:
                    continue
                total = counts[-1][1]
                rank = q * total
                prev_bound, prev_count = 0.0, 0.0
                for bound, count in counts:
                    if count >= rank:
                        if math.isinf(bound):
                            vals[i] = prev_bound
                        elif count == prev_count:
                            vals[i] = bound
                        else:
                            frac = (rank - prev_count) / (count - prev_count)
                            vals[i] = prev_bound + (bound - prev_bound) * frac
                        break
                    prev_bound, prev_count = bound, count
            out[key] = vals
        return out

    def _agg(self, node):
        _, op, by, inner = node
        vec = self.eval(inner)
        if not isinstance(vec, dict):
            raise QueryError(f"{op}() needs a vector")
        groups: dict = {}
        by = by or ()
        for labels, vals in vec.items():
            key = tuple(kv for kv in labels if kv[0] in by)
            groups.setdefault(key, []).append(vals)
        n = len(self.steps)
        out = {}
        for key, members in groups.items():
            res = [None] * n
            for i in range(n):
                col = [m[i] for m in members if m[i] is not None]
                if not col:
                    continue
                if op == "sum":
                    res[i] = sum(col)
                elif op == "avg":
                    res[i] = sum(col) / len(col)
                elif op == "max":
                    res[i] = max(col)
                elif op == "min":
                    res[i] = min(col)
                else:
                    res[i] = float(len(col))
            out[key] = res
        return out

    @staticmethod
    def _map(vec, fn):
        if isinstance(vec, float):
            return fn(vec)
        return {k: [None if v is None else fn(v) for v in vals] for k, vals in vec.items()}

    def _binary(self, node):
        _, op, ln, rn = node
        left, right = self.eval(ln), self.eval(rn)

        def apply(a, b):
            if a is None or b is None:
                return None
            if op == "+":
                return a + b
            if op == "-":
                return a - b
            if op == "*":
                return a * b
            return a / b if b != 0 else None

        if isinstance(left, float) and isinstance(right, float):
            return apply(left, right)
        if isinstance(left, float):
            return {k: [apply(left, v) for v in vals] for k, vals in right.items()}
        if isinstance(right, float):
            return {k: [apply(v, right) for v in vals] for k, vals in left.items()}
        out = {}
        for k, lv in left.items():
            rv = right.get(k)
            if rv is not None:
                out[k] = [apply(a, b) for a, b in zip(lv, rv)]
        return out


def query_range(tsdb, expr: str, start: int, end: int, step: int) -> dict:
    """Evaluate ``expr`` over [start, end] and return JSON-ready results."""
    ev = Evaluator(tsdb, start, end, step)
    result = ev.run(parse(expr))
    if isinstance(result, float):
        result = {(): [result] * len(ev.steps)}
    return {
        "timestamps": ev.steps,
        "tier": tsdb.tiers[ev.tier].name,
        "series": [
            {"labels": dict(labels), "values": vals}
            for labels, vals in sorted(result.items())
        ],
    }
