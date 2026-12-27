"""Local-only integration fixture. Run via smoke-tui.sh in a private tmux server."""
import asyncio
import base64
import json
import os
from pathlib import Path
import shutil
import ssl
import subprocess
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PROJECT = Path(__file__).resolve().parent
CACHED = Path.home() / ".cache/codex-chat-swap"
sys.path.insert(0, str(PROJECT))
from codex_chat_swap import ManualBridge, serve_until_hangup
from xswap.manager import Manager
from xswap.providers.codex.codex_cli import new_run_dir


class Pool:
    names = ['main', 'second']

    def first_available(self):
        return self.names[0]

    def prepare(self, name, require_quota=False):
        return self.credentials(name), {"rateLimits": {"limitId": "codex", "primary": {
            "usedPercent": 1, "windowDurationMins": 300,
        }}}

    def credentials(self, name):
        def encode(value):
            return base64.urlsafe_b64encode(json.dumps(value).encode()).decode().rstrip('=')

        claims = {'email': name + '@example.invalid', 'https://api.openai.com/auth': {
            'chatgpt_user_id': 'user-' + name, 'chatgpt_account_id': name, 'chatgpt_plan_type': 'pro',
        }}
        token = encode({'alg': 'none', 'typ': 'JWT'}) + '.' + encode(claims) + '.test'
        return {'accessToken': token, 'chatgptAccountId': name, 'chatgptPlanType': 'pro'}


class Backend(BaseHTTPRequestHandler):
    requests = []
    models = (CACHED / 'codex-0.180.0/codex-rs/models-manager/models.json').read_text()

    def log_message(self, *args):
        pass

    def reply(self, value, content_type='application/json'):
        body = value.encode() if isinstance(value, str) else json.dumps(value).encode()
        self.send_response(200)
        self.send_header('Content-Type', content_type)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        # The TUI cancels background metadata reads during /exit and resume.
        # Never suppress errors on the actual model response (POST).
        try:
            self.serve_metadata()
        except (BrokenPipeError, ConnectionResetError, ssl.SSLEOFError):
            return

    def serve_metadata(self):
        path = self.path.split('?')[0]
        if path.endswith('/accounts/check'):
            self.reply({'accounts': [{
                'id': self.headers['chatgpt-account-id'],
                'workspace_backend_origin': f'https://127.0.0.1:{self.server.server_port}',
                'account_routing_override': 'NO_CONSTRAINT',
            }]})
        elif path.endswith('/models'):
            self.reply(self.models)
        else:
            self.reply({})

    def do_POST(self):
        body = self.rfile.read(int(self.headers.get('Content-Length', 0)))
        if not self.path.split('?')[0].endswith('/responses'):
            self.reply({})
            return
        if self.headers.get('Content-Encoding') == 'zstd':
            body = subprocess.check_output(['zstd', '-dqc'], input=body)
        request = json.loads(body)
        output_format = (request.get('text') or {}).get('format') or {}
        schema = output_format.get('schema') or {}
        is_title = 'title' in (schema.get('properties') or {}) or 'Generate a concise, single-line task title' in (request.get('instructions') or '')
        if not is_title:
            self.requests.append((self.headers['chatgpt-account-id'], request))
        response_id = 'resp_mock_title' if is_title else f'resp_mock_{len(self.requests)}'
        content = json.dumps({'title': 'Mock chat'}) if is_title else f'MOCK_REPLY_{len(self.requests)}'
        events = [
            {'type': 'response.created', 'response': {'id': response_id}},
            {'type': 'response.output_item.done', 'item': {
                'type': 'message', 'role': 'assistant', 'id': response_id + '_message',
                'content': [{'type': 'output_text', 'text': content}],
            }},
            {'type': 'response.completed', 'response': {'id': response_id, 'usage': {
                'input_tokens': 1, 'output_tokens': 1, 'total_tokens': 2,
            }}},
        ]
        self.reply(''.join(f"event: {event['type']}\ndata: {json.dumps(event)}\n\n" for event in events),
                   'text/event-stream')


def start_backend(home):
    cert, key = home / 'mock.pem', home / 'mock.key'
    ca, ca_key = home / 'ca.pem', home / 'ca.key'
    csr, extensions = home / 'mock.csr', home / 'extensions'
    extensions.write_text('subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth\nbasicConstraints=critical,CA:FALSE\n')

    def openssl(*args):
        subprocess.run(['openssl', *map(str, args)], check=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    openssl('req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-subj', '/CN=Mock CA',
            '-addext', 'basicConstraints=critical,CA:TRUE', '-keyout', ca_key, '-out', ca, '-days', '1')
    openssl('req', '-new', '-newkey', 'rsa:2048', '-nodes', '-subj', '/CN=127.0.0.1', '-keyout', key, '-out', csr)
    openssl('x509', '-req', '-in', csr, '-CA', ca, '-CAkey', ca_key,
            '-CAcreateserial', '-out', cert, '-days', '1', '-extfile', extensions)
    server = ThreadingHTTPServer(('127.0.0.1', 0), Backend)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(cert, key)
    server.socket = context.wrap_socket(server.socket, server_side=True)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, ca


class TrackingBridge(ManualBridge):
    sessions = []
    def __init__(self, *args, **kwargs):
        super().__init__(*args, yolo=True, **kwargs)
        self.sessions.append(self)

    async def on_server(self, message):
        result = message.get("result")
        if isinstance(result, dict) and result.get("model") == "gpt-6.3-astra" and "thread" in result:
            assert result["reasoningEffort"] == "ultra"
            assert result["sandbox"]["type"] == "dangerFullAccess"
            assert result["approvalPolicy"] == "never"
        await super().on_server(message)


def main():
    ver = subprocess.check_output([shutil.which("codex"),"--version"],text=True).strip()
    print('mock app-server version',ver,file=sys.stderr,flush=True)
    assert ver=='codex-cli 0.180.0', ver
    with tempfile.TemporaryDirectory(prefix='chat-swap-test-') as temporary:
        home = Path(temporary)
        mock, ca = start_backend(home)
        (home / 'config.toml').write_text(
            f'model = "gpt-6.3-astra"\nmodel_reasoning_effort = "ultra"\ncheck_for_update_on_startup = false\n'
            f'chatgpt_base_url = "https://127.0.0.1:{mock.server_port}/backend-api"\n'
            f'[projects."{home}"]\ntrust_level = "trusted"\n[analytics]\nenabled = false\n'
        )
        env = {key: value for key, value in os.environ.items()
               if 'TOKEN' not in key and 'PROXY' not in key.upper() and key not in ('OPENAI_API_KEY', 'CODEX_API_KEY')}
        env.update(GIT_ALLOW_PROTOCOL="file", CODEX_HOME=temporary, CODEX_CA_CERTIFICATE=str(ca), CODEX_CHAT_SWAP='1')
        env.pop('CODEX_THREAD_ID', None)
        env.pop('CODEX_SESSION_ID', None)
        pool = Pool()
        pool.manager = Manager(root=home / 'test-state', source=home)
        try:
            def run(args):
                state = new_run_dir(pool.manager) / "status.json"
                code = asyncio.run(serve_until_hangup(
                    pool, os.environ.get("SWAP_SMOKE_CLIENT", str(PROJECT / "bin/codex")),
                    ["--no-alt-screen", "-C", temporary, *args], env, state,
                    home / "rpc.sock", bridge_class=TrackingBridge, stdout_relay=False,
                    resume_launcher="codex-swap-yolo", server_executable=shutil.which("codex"),
                ))
                assert code == 0, code
                bridge = TrackingBridge.sessions.pop()
                assert bridge.process.returncode is not None
                assert not bridge.starts
                return bridge.resume_thread

            thread = run([])
            assert thread
            assert len(Backend.requests) == 2
            print("REOPENING_SAVED_THREAD", flush=True)
            assert run(["resume", thread]) == thread
            assert [owner for owner, _ in Backend.requests] == ["main", "second", "main"]
            for i, (_, request) in enumerate(Backend.requests):
                assert request["model"] == "gpt-6.3-astra"
                assert request["reasoning"]["effort"] == "xhigh"
                history = json.dumps(request["input"])
                for text in ["OLD_CHAT_CONTEXT", "NEW_MESSAGE", "AFTER_RESUME"][:i+1]:
                    assert text in history, text
            print("PASS_SWAP_RESUME", flush=True)
        finally:
            mock.shutdown()
            mock.server_close()


if __name__ == '__main__':
    sys.exit(main())
