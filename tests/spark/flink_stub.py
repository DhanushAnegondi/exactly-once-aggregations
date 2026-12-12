import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def routes(recorded, window_marks):
    jid = recorded["job"]["jid"]
    window = next(v["id"] for v in recorded["job"]["vertices"] if v["name"].startswith("TumblingEventTimeWindows"))
    table = {
        "/jobs/overview": {"jobs": [{**recorded["overview"]["jobs"][0], "state": "RUNNING"}]},
        "/jobs/" + jid: recorded["job"],
    }
    for vertex, marks in recorded["watermarks"].items():
        table[f"/jobs/{jid}/vertices/{vertex}/watermarks"] = window_marks if vertex == window else marks
    return table


def server(table, port):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            body = json.dumps(table[self.path]).encode()
            self.send_response(200)
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    return ThreadingHTTPServer(("0.0.0.0", port), Handler)


if __name__ == "__main__":
    with open(sys.argv[1]) as handle:
        recorded = json.load(handle)
    server(routes(recorded, json.loads(sys.argv[2])), 8081).serve_forever()
