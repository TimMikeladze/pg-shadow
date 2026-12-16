# Draws the explainer diagrams in docs/img: python3 docs/img/diagrams.py
from html import escape
from pathlib import Path

OUT = Path(__file__).parent
STYLE = """ <style>
  text{font-family:Inter,'Helvetica Neue',Helvetica,Arial,sans-serif;fill:#0b0b0b;font-size:13px}
  .m{fill:#52514e;font-size:12px}
  .c{font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;font-size:12px}
  .b{font-weight:600}
  .t{font-weight:600;font-size:15px}
  .box{fill:#ffffff;stroke:#c9c7c1;stroke-width:1}
  .grp{fill:#f3f2ef;stroke:#e6e5e1;stroke-width:1}
  .hit{fill:#eaf2fc;stroke:#2a78d6;stroke-width:1}
  .warn{fill:#fdf0ea;stroke:#eb6834;stroke-width:1}
  .ln{stroke:#52514e;stroke-width:1.3;fill:none}
  .lb{stroke:#2a78d6;stroke-width:1.5;fill:none}
  .lo{stroke:#eb6834;stroke-width:1.5;fill:none}
  .life{stroke:#c9c7c1;stroke-width:1;stroke-dasharray:4 4}
 </style>
 <defs>
  <marker id="a" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0,0L10,5L0,10z" fill="#52514e"/></marker>
  <marker id="ab" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0,0L10,5L0,10z" fill="#2a78d6"/></marker>
  <marker id="ao" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0,0L10,5L0,10z" fill="#eb6834"/></marker>
 </defs>
"""


def svg(name, w, h, body, title):
    s = (f'<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" viewBox="0 0 {w} {h}" '
         f'role="img" aria-label="{escape(title)}">\n<title>{escape(title)}</title>\n{STYLE}'
         f'<rect width="{w}" height="{h}" fill="#fcfcfb"/>\n{body}</svg>\n')
    open(f"{OUT}/{name}", "w").write(s)


def t(x, y, s, cls="", anchor="start"):
    c = f' class="{cls}"' if cls else ""
    return f'<text x="{x}" y="{y}" text-anchor="{anchor}"{c}>{escape(s)}</text>\n'


def box(x, y, w, h, cls="box", r=6):
    return f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="{r}" class="{cls}"/>\n'


def labeled(x, y, w, h, title, lines, cls="box", code=False):
    out = box(x, y, w, h, cls)
    n = 1 + len(lines)
    top = y + h / 2 - (n - 1) * 8 + 4
    out += t(x + w / 2, top, title, "b", "middle")
    for i, ln in enumerate(lines):
        out += t(x + w / 2, top + 16 * (i + 1), ln, "c" if code else "m", "middle")
    return out


def line(pts, cls="ln", marker="a", start=False):
    d = " ".join(f"{x},{y}" for x, y in pts)
    m = f' marker-end="url(#{marker})"'
    if start:
        m += f' marker-start="url(#{marker})"'
    return f'<polyline points="{d}" class="{cls}"{m}/>\n'


# Architecture
b = ""
b += labeled(20, 80, 140, 64, "Your app", ["psycopg, SQLAlchemy,", "any Postgres client"])
b += box(200, 30, 340, 360, "grp", 10) + t(220, 56, "pgshadow", "t")
b += labeled(220, 76, 300, 70, "Client sessions", ["one per client connection", "parse and classify each statement (pg_query)"])
b += labeled(220, 196, 140, 76, "Result cache", ["memory, plus an", "optional disk tier"], "hit")
b += labeled(380, 196, 140, 76, "Validator", ["batches up to 256", "checks per round trip"])
b += labeled(220, 316, 300, 54, "Admin HTTP and logs", ["/readyz, /cache/disable, summary line"])
b += box(580, 30, 240, 360, "grp", 10) + t(600, 56, "Postgres", "t")
b += labeled(600, 76, 200, 70, "Opted-in tables", ["orders, customers, ...", "each with a statement trigger"])
b += labeled(600, 196, 200, 76, "pgshadow.changelog", ["(table, xid), once per", "writing transaction"], "warn")
b += labeled(600, 316, 200, 54, "pgshadow.validate()", ["snapshot and fingerprint checks"])
b += line([(160, 112), (220, 112)], start=True) + t(190, 102, ":6432", "m", "middle")
b += line([(520, 112), (600, 112)], start=True) + t(560, 96, "own Postgres", "m", "middle") + t(560, 130, "connection", "m", "middle")
b += line([(290, 146), (290, 196)], "lb", "ab", True) + t(298, 176, "lookup, store", "m")
b += line([(450, 146), (450, 196)]) + t(458, 176, "hit: check", "m")
b += line([(520, 250), (560, 250), (560, 343), (600, 343)]) + t(552, 298, "check connections", "m", "end")
b += line([(700, 146), (700, 196)], "lo", "ao") + t(708, 176, "trigger on write", "m")
b += line([(700, 316), (700, 272)]) + t(708, 298, "reads", "m")
svg("architecture.svg", 840, 410, b, "pgshadow architecture: the app connects to pgshadow, which forwards to Postgres and checks cached results with pgshadow.validate()")

# Request flow
b = ""
cx = 420


def diamond(cy, label):
    hw, hh = 95, 34
    p = f"{cx},{cy-hh} {cx+hw},{cy} {cx},{cy+hh} {cx-hw},{cy}"
    return f'<polygon points="{p}" class="box"/>\n' + t(cx, cy + 5, label, "b", "middle")


b += box(cx - 110, 18, 220, 40, "box", 20) + t(cx, 43, "Query from the app", "b", "middle")
rows = [
    (128, "Cacheable?", ["plain SELECT, opted-in tables,", "built-in deterministic functions,", "no writes in this transaction,", "takes 3 ms or more on Postgres"],
     "Pass through", ["forwarded byte for byte"], "box"),
    (238, "In the cache?", ["key: request bytes, role,", "search_path and session settings"],
     "Miss", ["snapshot and query in one write,", "result stored with the snapshot"], "box"),
    (348, "Still valid?", ["validate(), batched with other hits,", "one round trip, 250 ms timeout"],
     "Changed or timed out", ["entry dropped,", "query runs on Postgres"], "warn"),
]
b += line([(cx, 58), (cx, 94)])
for cy, q, notes, rt, rl, rc in rows:
    b += diamond(cy, q)
    top = cy - (len(notes) - 1) * 8 + 4
    for i, n in enumerate(notes):
        b += t(300, top + 16 * i, n, "m", "end")
    b += labeled(600, cy - 30, 220, 60, rt, rl, rc)
    b += line([(cx + 95, cy), (600, cy)]) + t(547, cy - 8, "no", "m", "middle")
    b += line([(cx, cy + 34), (cx, cy + 76)]) + t(cx + 8, cy + 60, "yes", "m")
b += labeled(cx - 110, 424, 220, 54, "Hit", ["cached bytes returned"], "hit")
svg("request-flow.svg", 840, 496, b, "How pgshadow handles a query: pass through, miss, invalidated, or hit")

# Sequence: miss and hit
b = ""
X = {"App": 110, "pgshadow": 420, "Postgres": 730}


def panel(y0, title, msgs, h):
    out = t(20, y0 + 24, title, "t")
    for name, x in X.items():
        out += box(x - 60, y0 + 40, 120, 30) + t(x, y0 + 60, name, "b", "middle")
        out += f'<line x1="{x}" y1="{y0+70}" x2="{x}" y2="{y0+h}" class="life"/>\n'
    for kind, y, a, z, label, cls in msgs:
        y += y0
        if kind == "note":
            out += box(X[a] + 12, y - 15, 290, 24, "hit" if cls == "hit" else "box", 4) + t(X[a] + 22, y + 2, label, "m")
            continue
        x1, x2 = X[a], X[z]
        d = 6 if x2 > x1 else -6
        marker = {"ln": "a", "lb": "ab", "lo": "ao"}[cls]
        out += line([(x1, y), (x2 - d, y)], cls, marker)
        out += t((x1 + x2) / 2, y - 8, label, "c", "middle")
    return out


b += panel(0, "Miss", [
    ("msg", 108, "App", "pgshadow", "SELECT ... WHERE region = $1", "ln"),
    ("msg", 148, "pgshadow", "Postgres", "pg_current_snapshot(); SELECT ...", "ln"),
    ("msg", 188, "Postgres", "pgshadow", "1042:1047:1042,1045, then rows", "ln"),
    ("note", 216, "pgshadow", None, "stores rows, snapshot and fingerprints", "hit"),
    ("msg", 256, "pgshadow", "App", "rows", "ln"),
], 270)
b += panel(300, "Hit", [
    ("msg", 108, "App", "pgshadow", "same SELECT, same parameters", "ln"),
    ("note", 136, "pgshadow", None, "found in the cache, queued with other hits", "box"),
    ("msg", 176, "pgshadow", "Postgres", "pgshadow.validate(batch)", "ln"),
    ("msg", 216, "Postgres", "pgshadow", "valid (the query itself never runs)", "ln"),
    ("msg", 256, "pgshadow", "App", "cached rows", "lb"),
], 270)
svg("sequence.svg", 840, 590, b, "Round trips for a cache miss and a cache hit")

# Snapshot check
b = ""
SNAP, CHECK = 330, 530
b += t(20, 30, "Which writes invalidate a result cached at snapshot 1042:1047:1042,1045", "t")
b += f'<line x1="{SNAP}" y1="64" x2="{SNAP}" y2="300" stroke="#2a78d6" stroke-width="1.5"/>\n'
b += f'<line x1="{CHECK}" y1="64" x2="{CHECK}" y2="300" stroke="#2a78d6" stroke-width="1.5" stroke-dasharray="5 4"/>\n'
b += t(SNAP, 58, "result cached", "m", "middle") + t(CHECK, 58, "hit: validate()", "m", "middle")
rows = [
    ("1040", "UPDATE orders", 230, 300, True, "committed before the snapshot: ignored", "#c9c7c1"),
    ("1042", "UPDATE orders", 270, 450, True, "running at the snapshot, then committed: invalid", "#eb6834"),
    ("1045", "UPDATE orders", 290, 590, False, "still running at the check: not counted yet", "#c9c7c1"),
    ("1047", "UPDATE orders", 370, 490, True, "started after the snapshot, committed: invalid", "#eb6834"),
    ("1049", "UPDATE customers", 390, 470, True, "wrote a table the query didn't read: ignored", "#c9c7c1"),
]
for i, (xid, what, x1, x2, done, verdict, col) in enumerate(rows):
    y = 92 + i * 44
    b += t(20, y + 4, f"xid {xid}", "c") + t(84, y + 4, what, "m")
    end = x2 if done else x2
    b += f'<rect x="{x1}" y="{y-8}" width="{end-x1}" height="16" rx="3" fill="{col}" opacity="0.85"/>\n'
    if done:
        b += f'<circle cx="{x2}" cy="{y}" r="5" fill="#0b0b0b"/>\n'
    b += t(620, y + 4, verdict, "m")
b += f'<circle cx="236" cy="320" r="5" fill="#0b0b0b"/>' + t(248, 324, "commit", "m")
b += t(20, 348, "The cached query reads orders. validate() looks for a committed changelog row for orders", "m")
b += t(20, 366, "with xid ≥ 1047 or xid in (1042, 1045). One index probe per table.", "m")
svg("snapshot-check.svg", 940, 384, b, "Timeline of five transactions and which ones invalidate a cached result")

# Lookup: how a query finds its cached entry, and what an entry holds
b = ""
steps = [
    ("Parse and classify", ["pg_query, remembered per query text", "not cacheable: pass through"], "box"),
    ("Build the key", ["xxh3-128 of the request bytes", "plus the session's settings hash"], "box"),
    ("Look up the entry", ["same request bytes, younger than cache.ttl", "no entry: miss, run on Postgres"], "box"),
    ("Check it with Postgres", ["changed or timed out:", "drop the entry, run on Postgres"], "box"),
    ("Send the saved bytes", ["the reply exactly as Postgres sent it"], "hit"),
]
for i, (title, lines_, cls) in enumerate(steps):
    y = 30 + i * 90
    b += labeled(20, y, 360, 64, title, lines_, cls)
    if i:
        b += line([(200, y - 26), (200, y)])
b += box(440, 20, 380, 270, "grp", 10) + t(460, 46, "Result cache, inside pgshadow", "t")
b += labeled(460, 62, 160, 58, "Memory", ["512 MB by default"], "hit")
b += labeled(640, 62, 160, 58, "Disk, optional", ["8 GB, survives restarts"])
b += labeled(460, 140, 340, 130, "One entry", [
    "request, response",
    "snapshot, epoch, settings",
    "tables: name -> oid, fingerprint",
    "role, search_path, funcs",
], code=True)
b += box(440, 310, 380, 130, "grp", 10) + t(460, 336, "Postgres", "t")
b += labeled(460, 350, 340, 74, "pgshadow.validate()", ["changelog since the snapshot,", "fingerprints, names, role, settings"], "warn")
b += line([(380, 242), (420, 242), (420, 205), (460, 205)], "lb", "ab", True)
b += line([(380, 332), (420, 332), (420, 387), (460, 387)], start=True)
svg("lookup.svg", 840, 470, b, "How a query finds its cached entry, what the entry holds, and the check with Postgres")
