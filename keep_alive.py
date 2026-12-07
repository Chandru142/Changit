
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread


class HealthCheckHandler(BaseHTTPRequestHandler):

    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-type", "text/plain")
        self.end_headers()
        self.wfile.write(b"FYERS TradeEngine is running")

    def log_message(self, format, *args):
        return


def keep_alive():
    server = HTTPServer(("0.0.0.0", 8080), HealthCheckHandler)

    Thread(
        target=server.serve_forever,
        daemon=True
    ).start()

    print("Health check server started on port 8080")
