"""Record Rill runtime API responses for the rillruntime adapter fixtures.

How the files in v0.92.2/ were made (re-run on a Rill upgrade, into a new
directory named for the tag):

  1. Copy demo/rill to an empty project dir, add a rill.yaml with
     `olap_connector: duckdb` and `ignore_paths: [/notes]`, and replace
     models/daily_zone.sql with a local DuckDB query that has the same
     columns (the demo's model reads the warehouse).
  2. docker run -d -p 127.0.0.1:19009:9009 -v <project>:/project \
       -u $(id -u):$(id -g) -e HOME=/tmp rilldata/rill:<tag> \
       start /project --no-open
  3. python3 record.py <out dir> <project dir> <demo/rill dir> <scenario>
     for: initializing (right after start), baseline, missing, good_save,
     bad_column, restore, parse_error, restore, canvas_good,
     canvas_broken_mv, restore, ignored, skill.
"""
import json, os, sys, time, urllib.request, urllib.parse

B = "http://127.0.0.1:19009/v1/instances/default"
OUT, P, DEMO = sys.argv[1], sys.argv[2], sys.argv[3]
os.makedirs(OUT, exist_ok=True)

def get(q):
    with urllib.request.urlopen(B + q) as r:
        return json.loads(r.read())

def get_raw(q):
    try:
        with urllib.request.urlopen(B + q) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")

def settle(timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        rs = get("/resources")
        if not rs.get("initializing") and all(r["meta"]["reconcileStatus"] == "RECONCILE_STATUS_IDLE" for r in rs["resources"] if r["meta"]["name"]["kind"] != "rill.runtime.v1.ProjectParser"):
            time.sleep(1.5)
            rs2 = get("/resources")
            v1 = {(r["meta"]["name"]["kind"], r["meta"]["name"]["name"]): r["meta"]["version"] for r in rs["resources"]}
            v2 = {(r["meta"]["name"]["kind"], r["meta"]["name"]["name"]): r["meta"]["version"] for r in rs2["resources"]}
            if v1 == v2:
                return
        time.sleep(0.5)
    raise SystemExit("did not settle")

def write(rel, content):
    full = os.path.join(P, rel)
    os.makedirs(os.path.dirname(full), exist_ok=True)
    with open(full, "w") as f:
        f.write(content)

def snap(name, paths):
    d = {"all": get("/resources"),
         "parser": get("/resources?kind=" + urllib.parse.quote("rill.runtime.v1.ProjectParser"))}
    for p in paths:
        d["path:" + p] = get("/resources?path=" + urllib.parse.quote(p))
        st, body = get_raw("/files/entry?path=" + urllib.parse.quote(p))
        d["file:" + p] = {"status": st, "body": body}
    with open(os.path.join(OUT, name + ".json"), "w") as f:
        json.dump(d, f, indent=1, sort_keys=True)
    print("recorded", name)

scen = sys.argv[4]
MV = "metrics/taxi_pulse.yaml"
mv_good = open(os.path.join(DEMO, MV)).read()
if scen == "baseline":
    settle(); snap("baseline", ["/" + MV, "/dashboards/taxi_pulse.yaml"])
elif scen == "good_save":
    write(MV, mv_good.replace("title: NYC Taxi Pulse", "title: NYC Taxi Pulse (edited)"))
    settle(); snap("good_save", ["/" + MV])
elif scen == "bad_column":
    write(MV, mv_good.replace("column: pickup_zone", "column: pickup_zonee"))
    settle(); snap("bad_column", ["/" + MV, "/dashboards/taxi_pulse.yaml"])
elif scen == "parse_error":
    write(MV, mv_good + "measures: [unclosed\n")
    settle(); snap("parse_error", ["/" + MV, "/dashboards/taxi_pulse.yaml"])
elif scen == "restore":
    write(MV, mv_good); settle(); print("restored")
elif scen == "canvas_good":
    write("dashboards/pulse_canvas.yaml", CANVAS := """type: canvas
display_name: Pulse canvas
rows:
  - items:
      - kpi_grid:
          metrics_view: taxi_pulse
          measures:
            - trips
            - revenue
        width: 12
""")
    settle(); snap("canvas_good", ["/dashboards/pulse_canvas.yaml"])
elif scen == "canvas_broken_mv":
    write(MV, mv_good.replace("expression: sum(trips)", "expression: sum(tripz)"))
    settle(); snap("canvas_broken_mv", ["/" + MV, "/dashboards/pulse_canvas.yaml", "/dashboards/taxi_pulse.yaml"])
elif scen == "ignored":
    write("notes/scratch.yaml", "type: metrics_view\nthis: is ignored\n")
    time.sleep(3); settle(); snap("ignored_path", ["/notes/scratch.yaml"])
elif scen == "skill":
    write("skills/taxi/SKILL.md", "---\nname: taxi\ndescription: Answers taxi questions.\n---\n\nUse the taxi_pulse metrics view.\n")
    time.sleep(3); settle(); snap("skill", ["/skills/taxi/SKILL.md"])
elif scen == "initializing":
    d = {"all": get("/resources"), "parser": get("/resources?kind=" + urllib.parse.quote("rill.runtime.v1.ProjectParser"))}
    json.dump(d, open(os.path.join(OUT, "initializing.json"), "w"), indent=1, sort_keys=True); print("recorded initializing")
elif scen == "missing":
    st, body = get_raw("/files/entry?path=" + urllib.parse.quote("/metrics/not_there.yaml"))
    json.dump({"file:/metrics/not_there.yaml": {"status": st, "body": body}}, open(os.path.join(OUT, "missing_file.json"), "w"), indent=1, sort_keys=True); print("recorded missing", st)
