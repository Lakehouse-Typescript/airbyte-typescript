#!/usr/bin/env python3
"""Run tests against disposable, loopback-only database servers."""

import argparse
import http.client
import os
import pwd
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path
from urllib.parse import quote
from xml.sax.saxutils import escape


def executable(name):
    path = shutil.which(name)
    if not path:
        raise RuntimeError(f"Required executable not found: {name}")
    return path


def configured_executable(variable, name):
    path = os.environ.get(variable) or executable(name)
    if not os.access(path, os.X_OK):
        raise RuntimeError(f"Executable not found: {path}")
    return path


def free_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def postgres_bin():
    configured = os.environ.get("AIRBYTE_LOCAL_PG_BIN")
    if configured:
        directory = Path(configured)
    elif shutil.which("initdb"):
        directory = Path(executable("initdb")).parent
    else:
        directory = Path(subprocess.check_output([executable("pg_config"), "--bindir"], text=True).strip())
    for name in ("initdb", "postgres", "pg_ctl", "pg_isready"):
        if not os.access(directory / name, os.X_OK):
            raise RuntimeError(f"PostgreSQL executable not found: {directory / name}")
    return directory


def run_quiet(args, **kwargs):
    return subprocess.run(args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, **kwargs)


def wait_ready(process, check, log, seconds=30):
    for _ in range(seconds * 10):
        if process.poll() is not None:
            break
        if check():
            return
        time.sleep(0.1)
    detail = ""
    if log.exists():
        with log.open("rb") as stream:
            stream.seek(max(0, log.stat().st_size - 3000))
            detail = stream.read(3000).decode(errors="replace")
    raise RuntimeError(f"Database did not start. Log: {log}\n{detail}")


def port_ready(port):
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.2):
            return True
    except OSError:
        return False


class Database:
    def __init__(self, root):
        self.root = root
        self.process = None

    def stop(self):
        raise NotImplementedError

    def stop_process(self):
        if self.process is None or self.process.poll() is not None:
            return
        self.process.terminate()
        try:
            self.process.wait(timeout=45)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=15)


class Postgres(Database):
    def start(self, env):
        self.bin = postgres_bin()
        self.data = self.root / "postgres-data"
        self.log = self.root / "postgres.log"
        port = free_port()
        user = pwd.getpwuid(os.getuid()).pw_name
        subprocess.run([str(self.bin / "initdb"), "-D", str(self.data), "--auth=trust", "--no-locale", "-E", "UTF8"],
                       check=True, stdout=subprocess.DEVNULL)
        key, cert = self.root / "server.key", self.root / "server.crt"
        run_quiet([executable("openssl"), "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                   "-keyout", str(key), "-out", str(cert), "-days", "1", "-subj", "/CN=localhost"], check=True)
        key.chmod(0o600)
        with self.log.open("wb") as log:
            self.process = subprocess.Popen([
                str(self.bin / "postgres"), "-D", str(self.data), "-h", "127.0.0.1", "-p", str(port),
                "-k", str(self.root), "-c", "wal_level=logical", "-c", "max_replication_slots=30",
                "-c", "max_wal_senders=30", "-c", "max_connections=160", "-c", "ssl=on",
                "-c", f"ssl_cert_file={cert}", "-c", f"ssl_key_file={key}",
            ], stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        ready = self.bin / "pg_isready"
        wait_ready(self.process, lambda: run_quiet([str(ready), "-h", "127.0.0.1", "-p", str(port)]).returncode == 0, self.log)
        url = f"postgresql://{quote(user, safe='')}@127.0.0.1:{port}/postgres"
        for key in ("AIRBYTE_TEST_POSTGRES_URL", "AIRBYTE_TEST_POSTGRES_CDC_URL", "AIRBYTE_TEST_POSTGRES_TLS_URL"):
            env[key] = url

    def stop(self):
        if self.process is None or self.process.poll() is not None:
            return
        run_quiet([str(self.bin / "pg_ctl"), "-D", str(self.data), "-m", "fast", "-w", "stop"], timeout=60, check=True)
        self.process.wait(timeout=15)


class Mysql(Database):
    def start(self, env):
        server, self.admin, client = executable("mysqld"), executable("mysqladmin"), executable("mysql")
        version = subprocess.check_output([server, "--version"], text=True)
        native_option = ["--mysql-native-password=ON"] if "Ver 8.4." in version else []
        self.socket = self.root / "mysql.sock"
        data, self.log = self.root / "mysql-data", self.root / "mysql.log"
        user = pwd.getpwuid(os.getuid()).pw_name
        base = [server, "--no-defaults", f"--datadir={data}", f"--user={user}", f"--log-error={self.log}"]
        subprocess.run(base + ["--initialize-insecure"], check=True)
        port = free_port()
        with self.log.open("ab") as log:
            self.process = subprocess.Popen(base + native_option + [
                f"--socket={self.socket}", f"--pid-file={self.root / 'mysql.pid'}", f"--port={port}",
                "--bind-address=127.0.0.1", "--skip-name-resolve", "--mysqlx=0", "--server-id=1234",
                f"--log-bin={self.root / 'binlog'}", "--binlog-format=ROW", "--binlog-row-image=FULL",
                "--binlog-row-metadata=FULL",
            ], stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        self.connection = ["--no-defaults", "--protocol=socket", f"--socket={self.socket}", "-uroot"]
        wait_ready(self.process, lambda: run_quiet([self.admin, *self.connection, "ping"]).returncode == 0, self.log)
        password = secrets.token_hex(24)
        sql = (f"CREATE USER 'airbyte'@'127.0.0.1' IDENTIFIED WITH mysql_native_password BY '{password}'; "
               "GRANT ALL PRIVILEGES ON *.* TO 'airbyte'@'127.0.0.1' WITH GRANT OPTION;")
        run_quiet([client, *self.connection], input=sql, text=True, check=True)
        url = f"mysql://airbyte:{password}@127.0.0.1:{port}"
        env["AIRBYTE_TEST_MYSQL_URL"] = url
        env["AIRBYTE_TEST_MYSQL_CDC_URL"] = url

    def stop(self):
        if self.process is None or self.process.poll() is not None:
            return
        run_quiet([self.admin, *self.connection, "shutdown"], timeout=45, check=True)
        self.process.wait(timeout=60)


class ClickHouse(Database):
    def query(self, sql):
        request = urllib.request.Request(self.url, data=sql.encode())
        with self.http.open(request, timeout=5) as response:
            return response.read()

    def start(self, env):
        configured = os.environ.get("AIRBYTE_LOCAL_CLICKHOUSE_BIN")
        binary = configured or executable("clickhouse")
        if not os.access(binary, os.X_OK):
            raise RuntimeError(f"ClickHouse executable not found: {binary}")
        port = free_port()
        self.url = f"http://127.0.0.1:{port}"
        self.http = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        self.log = self.root / "clickhouse.log"
        config = self.root / "clickhouse.xml"
        root = escape(str(self.root))
        config.write_text(f"""<clickhouse>
<logger><level>warning</level><console>1</console></logger>
<path>{root}/clickhouse-data/</path><tmp_path>{root}/clickhouse-tmp/</tmp_path>
<user_files_path>{root}/user-files/</user_files_path><format_schema_path>{root}/format-schemas/</format_schema_path>
<listen_host>127.0.0.1</listen_host><http_port>{port}</http_port>
<max_thread_pool_size>256</max_thread_pool_size><background_pool_size>16</background_pool_size>
<background_schedule_pool_size>16</background_schedule_pool_size>
<background_buffer_flush_schedule_pool_size>4</background_buffer_flush_schedule_pool_size>
<background_message_broker_schedule_pool_size>4</background_message_broker_schedule_pool_size>
<background_distributed_schedule_pool_size>4</background_distributed_schedule_pool_size>
<profiles><default><max_threads>4</max_threads></default></profiles>
<users><default><password></password><networks><ip>127.0.0.1</ip></networks>
<profile>default</profile><quota>default</quota><access_management>1</access_management></default></users>
<quotas><default><interval><duration>3600</duration><queries>0</queries><errors>0</errors>
<result_rows>0</result_rows><read_rows>0</read_rows><execution_time>0</execution_time></interval></default></quotas>
</clickhouse>""")
        with self.log.open("wb") as log:
            self.process = subprocess.Popen([binary, "server", "--config-file", str(config)],
                                            stdout=log, stderr=subprocess.STDOUT, start_new_session=True)

        def ready():
            try:
                return self.query("SELECT 1").strip() == b"1"
            except (OSError, http.client.HTTPException):
                return False

        wait_ready(self.process, ready, self.log)
        env["AIRBYTE_TEST_CLICKHOUSE_URL"] = self.url

    def stop(self):
        if self.process is None or self.process.poll() is not None:
            return
        try:
            self.query("SYSTEM SHUTDOWN")
        except (OSError, http.client.HTTPException):
            pass
        self.process.wait(timeout=45)


class MongoDb(Database):
    def start(self, env):
        binary = os.environ.get("AIRBYTE_LOCAL_MONGOD_BIN") or executable("mongod")
        if not os.access(binary, os.X_OK):
            raise RuntimeError(f"MongoDB executable not found: {binary}")
        port = free_port()
        data = self.root / "mongodb-data"
        data.mkdir()
        self.log = self.root / "mongodb.log"
        with self.log.open("wb") as log:
            self.process = subprocess.Popen([
                binary, "--dbpath", str(data), "--bind_ip", "127.0.0.1", "--port", str(port),
                "--replSet", "airbyte", "--wiredTigerCacheSizeGB", "0.25",
                "--setParameter", "diagnosticDataCollectionEnabled=false",
            ], stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        wait_ready(self.process, lambda: port_ready(port), self.log, seconds=60)
        initialize = """
const { MongoClient } = require('mongodb');
const port = process.argv[1];
const client = new MongoClient(`mongodb://127.0.0.1:${port}/?directConnection=true`);
(async () => {
  try {
    await client.connect();
    const admin = client.db('admin');
    await admin.command({ replSetInitiate: { _id: 'airbyte', members: [{ _id: 0, host: `127.0.0.1:${port}` }] } });
    for (let i = 0; i < 300; i++) {
      if ((await admin.command({ hello: 1 })).isWritablePrimary) return;
      await new Promise(resolve => setTimeout(resolve, 200));
    }
    throw new Error('MongoDB replica set did not elect a primary');
  } finally { await client.close(); }
})().catch(error => { console.error(error); process.exitCode = 1; });
"""
        subprocess.run([executable("node"), "-e", initialize, str(port)], check=True, timeout=90,
                       cwd=Path(__file__).resolve().parent.parent)
        env["AIRBYTE_TEST_MONGODB_URL"] = f"mongodb://127.0.0.1:{port}/?replicaSet=airbyte&directConnection=true"

    def stop(self):
        self.stop_process()


class DynamoDb(Database):
    def start(self, env):
        configured = os.environ.get("AIRBYTE_LOCAL_DYNAMODB_DIR")
        if not configured:
            raise RuntimeError("Set AIRBYTE_LOCAL_DYNAMODB_DIR to the DynamoDB Local directory")
        directory = Path(configured).resolve()
        jar, libraries = directory / "DynamoDBLocal.jar", directory / "DynamoDBLocal_lib"
        if not jar.is_file() or not libraries.is_dir():
            raise RuntimeError(f"DynamoDB Local files not found in {directory}")
        port = free_port()
        self.log = self.root / "dynamodb.log"
        launcher = Path(__file__).resolve().parent / "LoopbackDynamoDb.java"
        with self.log.open("wb") as log:
            self.process = subprocess.Popen([
                executable("java"), "-XX:ActiveProcessorCount=4", "-Xmx512m",
                f"-Djava.library.path={libraries}", f"-Djava.io.tmpdir={self.root}",
                "--class-path", f"{jar}{os.pathsep}{libraries}/*",
                str(launcher), str(port),
            ], cwd=directory, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        wait_ready(self.process, lambda: port_ready(port), self.log, seconds=90)
        env["AIRBYTE_TEST_DYNAMODB_ENDPOINT"] = f"http://127.0.0.1:{port}"
        check = """
const { DynamoDBClient, ListTablesCommand } = require('@aws-sdk/client-dynamodb');
const client = new DynamoDBClient({ endpoint: process.argv[1], region: 'us-east-1',
  credentials: { accessKeyId: 'local', secretAccessKey: 'local' }, maxAttempts: 1 });
client.send(new ListTablesCommand({})).catch(error => { console.error(error); process.exitCode = 1; })
  .finally(() => client.destroy());
"""
        subprocess.run([executable("node"), "-e", check, env["AIRBYTE_TEST_DYNAMODB_ENDPOINT"]], check=True,
                       timeout=60, cwd=Path(__file__).resolve().parent.parent)

    def stop(self):
        self.stop_process()


class Kafka(Database):
    def start(self, env):
        configured = os.environ.get("AIRBYTE_LOCAL_KAFKA_DIR")
        if not configured:
            raise RuntimeError("Set AIRBYTE_LOCAL_KAFKA_DIR to the Kafka distribution directory")
        directory = Path(configured).resolve()
        storage = directory / "bin" / "kafka-storage.sh"
        server = directory / "bin" / "kafka-server-start.sh"
        for binary in (storage, server):
            if not os.access(binary, os.X_OK):
                raise RuntimeError(f"Kafka executable not found: {binary}")
        ports = set()
        while len(ports) < 3:
            ports.add(free_port())
        plain, sasl, controller = sorted(ports)
        config = self.root / "kafka.properties"
        config.write_text(f"""process.roles=broker,controller
node.id=1
controller.quorum.bootstrap.servers=127.0.0.1:{controller}
listeners=PLAINTEXT://127.0.0.1:{plain},SASL_PLAINTEXT://127.0.0.1:{sasl},CONTROLLER://127.0.0.1:{controller}
advertised.listeners=PLAINTEXT://127.0.0.1:{plain},SASL_PLAINTEXT://127.0.0.1:{sasl}
inter.broker.listener.name=PLAINTEXT
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,SASL_PLAINTEXT:SASL_PLAINTEXT
sasl.enabled.mechanisms=PLAIN
listener.name.sasl_plaintext.plain.sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="testuser" password="testpass" user_testuser="testpass";
log.dirs={self.root / 'kafka-data'}
offsets.topic.replication.factor=1
offsets.topic.num.partitions=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
transaction.state.log.num.partitions=1
group.initial.rebalance.delay.ms=0
num.network.threads=2
num.io.threads=4
background.threads=4
auto.create.topics.enable=false
""")
        kafka_env = {key: value for key, value in os.environ.items() if not key.startswith("KAFKA_")}
        kafka_env["KAFKA_HEAP_OPTS"] = "-Xms256m -Xmx512m"
        kafka_env["LOG_DIR"] = str(self.root / "kafka-logs")
        cluster_id = subprocess.check_output([str(storage), "random-uuid"], env=kafka_env, text=True).strip()
        subprocess.run([str(storage), "format", "--standalone", "-t", cluster_id, "-c", str(config)],
                       env=kafka_env, check=True, stdout=subprocess.DEVNULL)
        self.log = self.root / "kafka.log"
        with self.log.open("wb") as log:
            self.process = subprocess.Popen([str(server), str(config)], env=kafka_env, stdout=log,
                                            stderr=subprocess.STDOUT, start_new_session=True)
        wait_ready(self.process, lambda: port_ready(plain) and port_ready(sasl), self.log, seconds=90)
        env["AIRBYTE_TEST_KAFKA_BROKERS"] = f"127.0.0.1:{plain}"
        env["AIRBYTE_TEST_KAFKA_SASL_BROKERS"] = f"127.0.0.1:{sasl}"
        check = """
const { KafkaJS } = require('@confluentinc/kafka-javascript');
async function check(address, sasl) {
  const options = { 'bootstrap.servers': address, 'socket.timeout.ms': 2000, 'log_level': 0 };
  if (sasl) Object.assign(options, { 'security.protocol': 'sasl_plaintext', 'sasl.mechanisms': 'PLAIN',
    'sasl.username': 'testuser', 'sasl.password': 'testpass' });
  const admin = new KafkaJS.Kafka(options).admin();
  try { await admin.connect(); await admin.listTopics(); }
  finally { await admin.disconnect().catch(() => {}); }
}
(async () => {
  for (let attempt = 0; attempt < 30; attempt++) {
    try { await check(process.argv[1], false); await check(process.argv[2], true); return; }
    catch (error) { if (attempt === 29) throw error; await new Promise(r => setTimeout(r, 500)); }
  }
})().catch(error => { console.error(error); process.exitCode = 1; });
"""
        subprocess.run([executable("node"), "-e", check, env["AIRBYTE_TEST_KAFKA_BROKERS"],
                        env["AIRBYTE_TEST_KAFKA_SASL_BROKERS"]], check=True, timeout=120,
                       cwd=Path(__file__).resolve().parent.parent)

    def stop(self):
        self.stop_process()


class LocalListener(Database):
    def listen(self, name, command, port):
        self.log = self.root / f"{name}.log"
        with self.log.open("wb") as log:
            self.process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        wait_ready(self.process, lambda: port_ready(port), self.log, seconds=60)

    def stop(self):
        self.stop_process()


class AzureBlob(LocalListener):
    def start(self, env):
        binary = configured_executable("AIRBYTE_LOCAL_AZURITE_BIN", "azurite-blob")
        port = free_port()
        data = self.root / "azure-data"
        data.mkdir()
        self.listen("azure", [binary, "--blobHost", "127.0.0.1", "--blobPort", str(port),
                              "--location", str(data), "--skipApiVersionCheck",
                              "--disableTelemetry", "--silent"], port)
        env["AIRBYTE_TEST_AZURE_BLOB_ENDPOINT"] = f"http://127.0.0.1:{port}/devstoreaccount1"


class S3(LocalListener):
    def start(self, env):
        binary = configured_executable("AIRBYTE_LOCAL_S3RVER_BIN", "s3rver")
        port = free_port()
        data = self.root / "s3-data"
        data.mkdir()
        self.listen("s3", [binary, "--address", "127.0.0.1", "--port", str(port), "--directory", str(data),
                           "--no-vhost-buckets", "--silent"], port)
        env["AIRBYTE_TEST_S3_ENDPOINT"] = f"http://127.0.0.1:{port}"


class Gcs(LocalListener):
    def start(self, env):
        binary = configured_executable("AIRBYTE_LOCAL_GCS_BIN", "fake-gcs-server")
        port = free_port()
        endpoint = f"http://127.0.0.1:{port}"
        self.listen("gcs", [binary, "-host", "127.0.0.1", "-port", str(port), "-scheme", "http", "-backend", "memory",
                            "-external-url", endpoint, "-log-level", "warn"], port)
        env["AIRBYTE_TEST_GCS_ENDPOINT"] = endpoint


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    services = ("postgres", "mysql", "clickhouse", "mongodb", "dynamodb", "kafka", "azure", "s3", "gcs")
    parser.add_argument("--only", choices=(*services, "both"), default="both")
    parser.add_argument("--with-clickhouse", action="store_true", help="Also start ClickHouse")
    parser.add_argument("--with-mongodb", action="store_true", help="Also start a MongoDB replica set")
    parser.add_argument("--with-dynamodb", action="store_true", help="Also start DynamoDB Local")
    parser.add_argument("--with-kafka", action="store_true", help="Also start Kafka with plaintext and SASL listeners")
    parser.add_argument("--with-azure", action="store_true", help="Also start Azurite Blob Storage")
    parser.add_argument("--with-s3", action="store_true", help="Also start S3RVER")
    parser.add_argument("--with-gcs", action="store_true", help="Also start fake-gcs-server")
    parser.add_argument("command", nargs=argparse.REMAINDER, help="Optional command after -- (default: npm test)")
    args = parser.parse_args()
    command = args.command
    if command[:1] == ["--"]:
        command = command[1:]
    if not command:
        command = ["npm", "test"]
    root = Path(tempfile.mkdtemp(prefix="airbyte-local-"))
    env = {key: value for key, value in os.environ.items() if not key.startswith("AIRBYTE_TEST_")}
    databases = []
    result = 1
    clean = True
    try:
        for name, cls in (("postgres", Postgres), ("mysql", Mysql), ("clickhouse", ClickHouse),
                          ("mongodb", MongoDb), ("dynamodb", DynamoDb), ("kafka", Kafka),
                          ("azure", AzureBlob), ("s3", S3), ("gcs", Gcs)):
            selected = (name == args.only or args.only == "both" and name in ("postgres", "mysql")
                        or getattr(args, f"with_{name}", False))
            if not selected:
                continue
            database = cls(root)
            databases.append(database)
            database.start(env)
        result = subprocess.run(command, env=env).returncode
    finally:
        for database in reversed(databases):
            try:
                database.stop()
            except (OSError, AttributeError, subprocess.SubprocessError) as error:
                clean = False
                print(f"Database shutdown failed: {error}", file=sys.stderr)
        if clean:
            shutil.rmtree(root)
        else:
            print(f"Kept database files at {root}; stop the servers before removing them.", file=sys.stderr)
    return result if clean else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        print(f"Local database tests: {error}", file=sys.stderr)
        sys.exit(1)
