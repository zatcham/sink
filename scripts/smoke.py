"""Exercise the compiled samples and a large attachment against real Kestrel."""
import base64
import json
import hashlib
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
with socket.socket() as listener:
    listener.bind(('127.0.0.1', 0))
    PORT = listener.getsockname()[1]
URL = f'http://127.0.0.1:{PORT}'


def main():
    with tempfile.TemporaryDirectory(prefix='sink-smoke-') as directory:
        work = Path(directory)
        private, public = work / 'private.pem', work / 'public.pem'
        subprocess.run(['openssl', 'genpkey', '-algorithm', 'RSA', '-pkeyopt',
                        'rsa_keygen_bits:2048', '-out', str(private)], check=True, capture_output=True)
        private.chmod(0o600)
        subprocess.run(['openssl', 'pkey', '-in', str(private), '-pubout', '-out', str(public)],
                       check=True, capture_output=True)
        env = os.environ.copy()
        env.update(SINK_SCOPE='smoke-' + secrets.token_hex(8), SINK_TOKEN=secrets.token_urlsafe(32),
                   SINK_POSTGRES=os.environ.get('SINK_TEST_POSTGRES',
                       'Host=localhost;Port=55439;Username=postgres;Password=sink-test-only;Database=postgres'),
                   SINK_PRIVATE_KEY=str(private), SINK_PUBLIC_KEY=str(public),
                   SINK_BLOBS=str(work / 'blobs'), SINK_SERVER=URL + '/')
        server_dll = ROOT / 'samples/ZachMatcham.Sink.Sample.Server/bin/Release/net10.0/ZachMatcham.Sink.Sample.Server.dll'
        client_dll = ROOT / 'samples/ZachMatcham.Sink.Sample.Inventory/bin/Release/net10.0/ZachMatcham.Sink.Sample.Inventory.dll'
        with (work / 'server.log').open('w') as log:
            server = subprocess.Popen(['dotnet', str(server_dll), '--urls', URL],
                                      env=env, stdout=log, stderr=log, cwd=ROOT)
            try:
                for _ in range(100):
                    if server.poll() is not None:
                        raise RuntimeError('Sample server exited: ' + (work / 'server.log').read_text())
                    try:
                        with urllib.request.urlopen(URL + '/', timeout=.5):
                            break
                    except urllib.error.HTTPError:
                        break
                    except OSError:
                        time.sleep(.1)
                else:
                    raise TimeoutError('Sample server did not start')
                payload = b'x' * (32 * 1024 * 1024)
                digest = hashlib.sha256(payload).hexdigest()
                blob_url = URL + f'/sink/v1/scopes/{env["SINK_SCOPE"]}/blobs/{digest}?length={len(payload)}'
                headers = {'Authorization': 'Bearer ' + env['SINK_TOKEN']}
                request = urllib.request.Request(blob_url, data=payload, headers=headers, method='PUT')
                with urllib.request.urlopen(request, timeout=30) as response:
                    assert response.status == 204
                with urllib.request.urlopen(urllib.request.Request(blob_url, headers=headers), timeout=30) as response:
                    assert hashlib.sha256(response.read()).hexdigest() == digest

                bundle_request = urllib.request.Request(URL + f'/sink/v1/scopes/{env["SINK_SCOPE"]}/blob-archives',
                    data=json.dumps({'Blobs': [{'Hash': digest, 'Length': len(payload)}]}).encode(),
                    headers={**headers, 'Content-Type': 'application/json'}, method='POST')
                with urllib.request.urlopen(bundle_request, timeout=30) as response:
                    signed = json.load(response)
                manifest = json.loads(base64.b64decode(signed['Content']))
                part = manifest['Parts'][0]['Blob']
                part_url = URL + f'/sink/v1/scopes/{env["SINK_SCOPE"]}/blobs/{part["Hash"]}?length={part["Length"]}'
                partial = urllib.request.Request(part_url, headers={**headers, 'Range': 'bytes=1-32768',
                    'If-Range': '"' + part['Hash'] + '"'})
                with urllib.request.urlopen(partial, timeout=30) as response:
                    assert response.status == 206
                    assert response.headers['Content-Range'] == f'bytes 1-32768/{part["Length"]}'
                    assert response.headers['ETag'] == '"' + part['Hash'] + '"'
                    assert len(response.read()) == 32768

                def client(name, *args):
                    result = subprocess.run(['dotnet', str(client_dll), str(work / name), *args],
                                            env=env, cwd=ROOT, capture_output=True, text=True, timeout=30)
                    if result.returncode:
                        raise RuntimeError(result.stderr)
                    return result.stdout

                client('a', '--add', '--offline')
                client('a')
                client('b', '--quote')
                output = client('a')
                assert 'Inventory:' in output and 'Quote:' in output, output
                print('Sample smoke passed: two replicas converged; a 32 MiB blob round trip and archive HTTP 206 range passed.')
            finally:
                server.terminate()
                try:
                    server.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    server.kill()
                    server.wait()


if __name__ == '__main__':
    main()
