#!/usr/bin/env python3
"""Build, test, pack and consume the preview; requires the test PostgreSQL service."""
import hashlib
from pathlib import Path
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET
import zipfile
from xml.sax.saxutils import escape

ROOT = Path(__file__).resolve().parents[1]
VERSION = ET.parse(ROOT / 'src/Directory.Build.props').findtext('PropertyGroup/Version')
OUTPUT = ROOT / 'artifacts' / VERSION


def run(*args, cwd=ROOT):
    subprocess.run(args, cwd=cwd, check=True)


def main():
    run('dotnet', 'build', 'ZachMatcham.Sink.sln', '-c', 'Release', '--disable-build-servers', '-m:1')
    run('dotnet', 'test', 'ZachMatcham.Sink.sln', '-c', 'Release', '--no-build', '-m:1')
    run(sys.executable, str(ROOT / 'scripts/smoke.py'))
    OUTPUT.mkdir(parents=True, exist_ok=True)
    projects = sorted((ROOT / 'src').glob('*/*.csproj'))
    for project in projects:
        run('dotnet', 'pack', str(project), '-c', 'Release', '--no-build', '-o', str(OUTPUT))
    packages = [OUTPUT / f'{p.stem}.{VERSION}.nupkg' for p in projects]
    for package in packages:
        with zipfile.ZipFile(package) as archive:
            assert 'README.md' in archive.namelist(), package
            assert any(n.endswith('.dll') for n in archive.namelist()), package
            if package.name == f'ZachMatcham.Sink.{VERSION}.nupkg':
                metadata = ET.fromstring(archive.read('ZachMatcham.Sink.nuspec'))
                assert not metadata.findall('.//{*}dependency'), 'Core must remain dependency-free'
    with tempfile.TemporaryDirectory(prefix='sink-consumer-') as directory:
        consumer = Path(directory)
        refs = ''.join(f'<PackageReference Include="{p.stem}" Version="{VERSION}" />' for p in projects)
        (consumer / 'Consumer.csproj').write_text(
            '<Project Sdk="Microsoft.NET.Sdk"><PropertyGroup><OutputType>Exe</OutputType>'
            '<TargetFramework>net10.0</TargetFramework><ImplicitUsings>enable</ImplicitUsings>'
            '</PropertyGroup><ItemGroup>' + refs + '</ItemGroup></Project>')
        (consumer / 'Program.cs').write_text('''
using ZachMatcham.Sink.Sqlite;
using ZachMatcham.Sink.Contracts;
using ZachMatcham.Sink.Protocol;
using ZachMatcham.Sink.Algorithms;
using Microsoft.Data.Sqlite;
var replica = new SqliteReplica("Data Source=consumer.db", "consumer");
await replica.InitialiseAsync();
var bytes = System.Text.Encoding.UTF8.GetBytes("{\\"name\\":\\"consumer\\"}");
var operation = new SinkOperation(Guid.NewGuid(), new AggregateKey("Item", Guid.CreateVersion7()),
    SinkOperationKind.Create, null, 1, bytes, PayloadHasher.Hash(bytes), [], []);
await using (var transaction = await replica.BeginUnitOfWorkAsync()) {
    await transaction.EnqueueAsync(operation);
    await transaction.CommitAsync();
}
var reopened = new SqliteReplica("Data Source=consumer.db", "consumer");
await reopened.InitialiseAsync();
var pending = await reopened.GetPendingAsync(10);
if (pending.Count != 1 || pending[0].OperationId != operation.OperationId)
    throw new Exception("Packaged SQLite persistence failed");
ProtocolValidation.Validate(pending[0]);
SqliteConnection.ClearAllPools();
Console.WriteLine("All packages restored; packaged SQLite persistence verified.");
''')
        (consumer / 'NuGet.Config').write_text(
            '<configuration><packageSources><clear />'
            '<add key="preview" value="' + escape(str(OUTPUT)) + '" />'
            '<add key="nuget" value="https://api.nuget.org/v3/index.json" /></packageSources>'
            '<packageSourceMapping><packageSource key="preview"><package pattern="ZachMatcham.Sink*" />'
            '</packageSource><packageSource key="nuget"><package pattern="*" />'
            '</packageSource></packageSourceMapping></configuration>')
        # A fresh cache ensures a previous build of this version cannot mask a packaging error.
        run('dotnet', 'restore', 'Consumer.csproj', '--packages', str(consumer / 'packages'),
            '--configfile', str(consumer / 'NuGet.Config'), cwd=consumer)
        run('dotnet', 'run', '--project', 'Consumer.csproj', '-c', 'Release', '--no-restore', cwd=consumer)
    files = packages + [p.with_suffix('.snupkg') for p in packages]
    lines = [f'{hashlib.sha256(p.read_bytes()).hexdigest()}  {p.name}\n' for p in sorted(files)]
    (OUTPUT / 'SHA256SUMS').write_text(''.join(lines))
    print(f'Verified {len(packages)} packages: {OUTPUT}')


if __name__ == '__main__':
    main()
