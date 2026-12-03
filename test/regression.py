"""Regressões dos pontos 1–8: python3 test/regression.py -v."""
import collections
import os
from pathlib import Path
import random
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from broker.broker import Broker
from broker.sessions import SessionStore
from common import reliable
from common.reliable import ReliableSender
from common.seq import SeqTracker
from protocol import eventcast as ec
from protocol import subcontrol as sc
from subscriber.subscriber import receive_delivery

HOST = "127.0.0.1"
TOPIC = "north/station7/temperature"
OTHER = "north/station7/humidity"


class MemorySocket:
    def __init__(self):
        self.sent = []

    def sendto(self, data, addr):
        self.sent.append(data)


def make_sender(start=0):
    sock = MemorySocket()
    sender = ReliableSender(sock, (HOST, 12345), window=4)
    sender.base = sender.next_seq = start
    for _ in range(10):
        sender.send(lambda seq: seq.to_bytes(2, "big"))
    return sender, sock


class ProtocolRegressions(unittest.TestCase):
    def test_g2_identity_not_sequence(self):
        tracker, delivered, log = SeqTracker(), set(), Mock()
        for seq, topic, mid in [(0, TOPIC, 9), (0, TOPIC, 9), (1, TOPIC, 9),
                                (2, OTHER, 9), (3, TOPIC, 10)]:
            ack, _ = receive_delivery(ec.Deliver(1, seq, mid, topic, 2, b"x"),
                                      tracker, delivered, log)
            self.assertEqual(ack.seq, seq)
        self.assertEqual([c.args for c in log.write.call_args_list],
                         [(TOPIC, 9), (OTHER, 9), (TOPIC, 10)])
        self.assertEqual(tracker.next, 4)

    def test_g1_duplicates_are_logged(self):
        tracker, delivered, log = SeqTracker(), set(), Mock()
        for seq in (0, 0, 1):
            ack, recorded = receive_delivery(ec.Deliver(1, seq, 9, TOPIC, 1, b"x"),
                                             tracker, delivered, log)
            self.assertEqual((ack.seq, recorded), (seq, 1))
        self.assertEqual(log.write.call_count, 3)
        self.assertEqual(delivered, set())

    def test_no_ack_if_log_fails(self):
        log = Mock()
        log.write.side_effect = OSError("disk error")
        delivered = set()
        with self.assertRaises(OSError):
            receive_delivery(ec.Deliver(1, 0, 1, TOPIC, 2, b"x"), SeqTracker(), delivered, log)
        self.assertFalse(delivered)

    def test_register_preserves_distinct_qos_and_owner(self):
        store = SessionStore()
        pub = store.create(sc.Hello(1, 40001, "p"), HOST, object())
        other = store.create(sc.Hello(1, 40002, "q"), HOST, object())
        a = store.register(pub, sc.Register(1, TOPIC))
        b = store.register(pub, sc.Register(2, TOPIC))
        self.assertNotEqual(a.topic_id, b.topic_id)
        self.assertEqual(store.register(pub, sc.Register(1, TOPIC)), a)
        self.assertEqual(store.register(pub, sc.Register(2, TOPIC)), b)
        self.assertEqual(store.register(other, sc.Register(1, TOPIC)).status, sc.ST_TOPIC_TAKEN)
        self.assertEqual(pub.topics, {a.topic_id: (TOPIC, 1), b.topic_id: (TOPIC, 2)})
        msg = ec.Publish(pub.sid, 0, 1, a.topic_id, 1, b"x")
        self.assertIs(store.publisher(msg, (HOST, 40001)), pub)
        self.assertIsNone(store.publisher(msg, (HOST, 40002)))
        self.assertIsNone(store.publisher(msg, ("127.0.0.2", 40001)))
        self.assertIsNone(store.publisher(ec.Publish(pub.sid, 0, 1, a.topic_id, 2, b"x"), pub.udp_addr))
        store.remove(pub)
        self.assertEqual(store.register(other, sc.Register(1, TOPIC)).status, sc.ST_OK)

    def test_ack_cannot_confirm_unsent_or_future_next(self):
        sender, sock = make_sender()
        before = (dict(sender.pending), list(sender.queue), sender.base, sender.progress)
        for seq, nxt in [(0, 5), (4, 4), (5, 2), (0, 32768), (0, 0)]:
            sender.on_ack(seq, nxt)
            self.assertEqual((sender.pending, list(sender.queue), sender.base, sender.progress), before)
        self.assertEqual(len(sock.sent), 4)
        sender.on_ack(1, 0)
        self.assertEqual(set(sender.pending), {0, 2, 3})
        sender.on_ack(0, 2)
        self.assertEqual(sender.base, 2)
        self.assertEqual(set(sender.pending), {2, 3, 4, 5})
        sender.on_ack(4, 1)
        self.assertEqual(set(sender.pending), {2, 3, 5})
        sender.on_ack(5, 6)
        self.assertEqual(sender.base, 6)

    def test_ack_bounds_at_wrap(self):
        sender, _ = make_sender(65534)
        sender.on_ack(65534, 3)
        self.assertEqual(set(sender.pending), {65534, 65535, 0, 1})
        sender.on_ack(2, 1)
        self.assertEqual(sender.base, 65534)
        sender.on_ack(0, 65534)
        sender.on_ack(65535, 0)
        self.assertEqual(sender.base, 1)
        self.assertEqual(set(sender.pending), {1, 2, 3, 4})
        sender.on_ack(4, 5)
        self.assertEqual(sender.base, 5)

    def test_retired_ack_cannot_change_pending(self):
        sender, _ = make_sender()
        sender.on_ack(1, 2)
        before = set(sender.pending)
        sender.on_ack(0, 6)
        self.assertEqual(set(sender.pending), before)

    def test_broker_enqueues_before_ack_and_validates_endpoint(self):
        broker = Broker(Mock(), "b", threading.Event())
        broker.udp = MemorySocket()
        pub = broker.state.create(sc.Hello(1, 40001, "p"), HOST, object())
        sub = broker.state.create(sc.Hello(2, 40002, "s"), HOST, object())
        sub.sender = ReliableSender(broker.udp, sub.udp_addr)
        tid = broker.state.register(pub, sc.Register(2, TOPIC)).topic_id
        broker.state.subscribe(sub, sc.Subscribe(2, "north/*"))
        msg = ec.Publish(pub.sid, 0, 1, tid, 2, b"x")
        broker._on_publish(msg, (HOST, 40003))
        self.assertEqual(broker.udp.sent, [])
        broker._on_publish(msg, pub.udp_addr)
        self.assertIsInstance(ec.decode(broker.udp.sent[0]), ec.Deliver)
        self.assertIsInstance(ec.decode(broker.udp.sent[1]), ec.Ack)
        broker._on_publish(msg, pub.udp_addr)
        self.assertEqual(len(broker.udp.sent), 3)
        broker._on_ack(ec.Ack(sub.sid, 0, 1), (HOST, 40003))
        self.assertFalse(sub.sender.idle())
        broker._on_ack(ec.Ack(sub.sid, 0, 1), sub.udp_addr)
        self.assertTrue(sub.sender.idle())

    def test_broker_full_window_and_mixed_qos(self):
        broker = Broker(Mock(), "b", threading.Event())
        broker.udp = MemorySocket()
        pub = broker.state.create(sc.Hello(1, 40001, "p"), HOST, object())
        sub = broker.state.create(sc.Hello(2, 40002, "s"), HOST, object())
        sub.sender = ReliableSender(broker.udp, sub.udp_addr, window=1)
        broker.state.subscribe(sub, sc.Subscribe(2, "north/*"))
        tid1 = broker.state.register(pub, sc.Register(1, TOPIC)).topic_id
        tid2 = broker.state.register(pub, sc.Register(2, TOPIC)).topic_id
        observed = []
        original_sendto = broker.udp.sendto

        def observe(data, addr):
            msg = ec.decode(data)
            if isinstance(msg, ec.Ack):
                observed.append((msg.seq, len(sub.sender.pending), len(sub.sender.queue)))
            original_sendto(data, addr)

        broker.udp.sendto = observe
        broker._on_publish(ec.Publish(pub.sid, 0, 1, tid1, 1, b"x"), pub.udp_addr)
        broker._on_publish(ec.Publish(pub.sid, 1, 2, tid2, 2, b"x"), pub.udp_addr)
        self.assertEqual(observed, [(0, 1, 0), (1, 1, 1)])
        first = ec.decode(broker.udp.sent[0])
        self.assertEqual((first.topic, first.msg_id, first.qos), (TOPIC, 1, 1))
        broker._on_ack(ec.Ack(sub.sid, 0, 1), sub.udp_addr)
        second = ec.decode(broker.udp.sent[-1])
        self.assertEqual((second.topic, second.msg_id, second.qos), (TOPIC, 2, 2))

    def test_random_loss_reordering_and_wrap(self):
        for seed in range(12):
            with self.subTest(seed=seed):
                rng = random.Random(seed)
                sock = MemorySocket()
                sender = ReliableSender(sock, (HOST, 1))
                tracker = SeqTracker()
                start, count = 65490, 600
                sender.base = sender.next_seq = tracker.next = start
                for _ in range(count):
                    sender.send(lambda seq: seq.to_bytes(2, "big"))
                got, acks = set(), []
                for step in range(2000):
                    batch, sock.sent = sock.sent, []
                    rng.shuffle(batch)
                    for raw in batch:
                        if rng.random() < .30:
                            continue
                        seq = int.from_bytes(raw, "big")
                        if tracker.receive(seq):
                            got.add(seq)
                        if tracker.has(seq) and rng.random() >= .30:
                            acks.append((seq, tracker.next))
                    rng.shuffle(acks)
                    half = len(acks)//2 + 1
                    ready, acks = acks[:half], acks[half:]
                    for seq, nxt in ready:
                        sender.on_ack(seq, nxt)
                    if sender.idle():
                        break
                    sender.tick(now=reliable.time.monotonic() + (step + 1) * 2)
                self.assertTrue(sender.idle())
                self.assertEqual(got, {(start+i) % 65536 for i in range(count)})


class ProcessRegressions(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="tp2_regression_")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.processes = []
        self.addCleanup(self.cleanup_processes)

    def cleanup_processes(self):
        for p in self.processes:
            if p.poll() is None:
                p.kill()
            p.communicate(timeout=3)

    def launch(self, role, name, config, loss=0, seed=0):
        path = self.root / f"{name}.conf"
        path.write_text(config, encoding="utf-8")
        env = os.environ.copy()
        command = [str(ROOT / "run.sh")]
        if loss:
            env.update(TP2_TEST_LOSS=str(loss), TP2_TEST_SEED=str(seed))
            command = [sys.executable, str(ROOT / "test" / "loss" / "launch.py")]
        p = subprocess.Popen(command + [role, "--id", name, "--config", str(path)],
                             cwd="/", env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        self.processes.append(p)
        return p

    def wait_ok(self, p, timeout=15):
        out, _ = p.communicate(timeout=timeout)
        self.assertEqual(p.returncode, 0, out)
        self.assertNotIn("Traceback", out)
        return out

    def rows(self, name):
        return [line.split() for line in (self.root / f"{name}.log").read_text().splitlines()]

    def wait_rows(self, name, n, timeout=4):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                if len(self.rows(name)) >= n:
                    return
            except FileNotFoundError:
                pass
            time.sleep(.02)
        self.fail(f"{name}: não recebeu {n} linhas")

    def fake_broker(self):
        tcp = socket.socket()
        self.addCleanup(tcp.close)
        tcp.bind((HOST, 0))
        tcp.listen()
        tcp.settimeout(4)
        udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.addCleanup(udp.close)
        udp.bind((HOST, 0))
        udp.settimeout(2)
        return tcp, udp

    def client_session(self, tcp, udp, role):
        conn, _ = tcp.accept()
        self.addCleanup(conn.close)
        conn.settimeout(3)
        hello = sc.recv_msg(conn)
        self.assertEqual(hello.role, role)
        sc.send_msg(conn, sc.HelloAck(0, udp.getsockname()[1], 17))
        request = sc.recv_msg(conn)
        if role == sc.ROLE_SUBSCRIBER:
            self.assertIsInstance(request, sc.Subscribe)
            sc.send_msg(conn, sc.SubAck(0))
        else:
            self.assertIsInstance(request, sc.Register)
            sc.send_msg(conn, sc.RegisterAck(0, 1))
        return conn, (HOST, hello.udp_port)

    def test_subscriber_udp_identity_log_before_ack_and_bye(self):
        tcp, udp = self.fake_broker()
        p = self.launch("subscriber", "sub", f"broker_control={HOST}:{tcp.getsockname()[1]}\n"
                        f"log={self.root}/sub.log\nduration=12\nsubscribe=north/* qos=2\n")
        conn, addr = self.client_session(tcp, udp, sc.ROLE_SUBSCRIBER)
        wrong = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.addCleanup(wrong.close)
        wrong.bind((HOST, 0))
        wrong.sendto(ec.encode(ec.Deliver(17, 0, 500, TOPIC, 2, b"x")), addr)
        udp.settimeout(.25)
        with self.assertRaises(socket.timeout):
            udp.recvfrom(1024)
        udp.settimeout(2)
        for seq, mid, qos, expected in [(0, 1, 2, 1), (0, 1, 2, 1), (1, 1, 2, 1),
                                        (2, 2, 1, 2), (2, 2, 1, 3)]:
            udp.sendto(ec.encode(ec.Deliver(17, seq, mid, TOPIC, qos, b"x")), addr)
            raw, source = udp.recvfrom(1024)
            self.assertEqual(source, addr)
            self.assertEqual(ec.decode(raw).seq, seq)
            self.assertEqual(len(self.rows("sub")), expected)
        self.assertNotIn("500", [r[3] for r in self.rows("sub")])
        bye = sc.encode(sc.Bye(sc.BYE_EVICTED))
        conn.sendall(bye[:2])
        time.sleep(.10)
        udp.sendto(ec.encode(ec.Deliver(17, 3, 3, TOPIC, 2, b"x")), addr)
        conn.sendall(bye[2:])
        self.assertIn("expulso pelo broker", self.wait_ok(p, 2))
        self.assertEqual(len(self.rows("sub")), 3)

    def test_subscriber_detects_tcp_eof(self):
        tcp, udp = self.fake_broker()
        p = self.launch("subscriber", "sub", f"broker_control={HOST}:{tcp.getsockname()[1]}\n"
                        f"log={self.root}/sub.log\nduration=12\nsubscribe=north/* qos=2\n")
        conn, _ = self.client_session(tcp, udp, sc.ROLE_SUBSCRIBER)
        conn.close()
        self.assertIn("ligação TCP fechada", self.wait_ok(p, 2))

    def test_publisher_rejects_wrong_port_ack(self):
        tcp, udp = self.fake_broker()
        p = self.launch("publisher", "pub", f"broker_control={HOST}:{tcp.getsockname()[1]}\n"
                        f"log={self.root}/pub.log\nstart_after=0\ndrain=3\n"
                        f"publish={TOPIC} qos=2 count=1 rate=1\n")
        _, addr = self.client_session(tcp, udp, sc.ROLE_PUBLISHER)
        raw, _ = udp.recvfrom(1024)
        msg = ec.decode(raw)
        wrong = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.addCleanup(wrong.close)
        wrong.bind((HOST, 0))
        wrong.sendto(ec.encode(ec.Ack(17, msg.seq, 1)), addr)
        retransmitted, _ = udp.recvfrom(1024)
        self.assertEqual(retransmitted, raw)
        udp.sendto(ec.encode(ec.Ack(17, msg.seq, 1)), addr)
        self.assertIn("tudo confirmado", self.wait_ok(p, 2))
        self.assertEqual(len(self.rows("pub")), 1)

    def start_network(self, loss=0, seed=0, duration=12, evict=5):
        tcp, udp = self.fake_broker()
        control, data = tcp.getsockname()[1], udp.getsockname()[1]
        tcp.close()
        udp.close()
        b = self.launch("broker", "b", f"bind={HOST}\ncontrol_port={control}\ndata_port={data}\n"
                        f"duration={duration}\nevict_after={evict}\n", loss, seed)
        return b, f"broker_control={HOST}:{control}\n"

    def test_mixed_flows_fanout_under_loss(self):
        for seed in (17, 29, 61):
            with self.subTest(seed=seed):
                broker, common = self.start_network(.25, seed, duration=20, evict=8)
                clients = []
                for i, (name, filters) in enumerate([
                    ("g1", "subscribe=north/* qos=1\n"),
                    ("g2", "subscribe=north/* qos=1\nsubscribe=north/station7/* qos=2\n"),
                    ("none", "subscribe=south/* qos=2\n")]):
                    clients.append(self.launch("subscriber", name, common + f"log={self.root}/{name}.log\n"
                                               + "duration=18\n" + filters, .25, seed+i+1))
                pub = self.launch("publisher", "pub", common + f"log={self.root}/pub.log\n"
                                  + "start_after=1\ndrain=10\n"
                                  + f"publish={TOPIC} qos=1 count=30 rate=30\n"
                                  + f"publish={TOPIC} qos=2 count=30 rate=30\n"
                                  + f"publish={OTHER} qos=2 count=30 rate=30\n", .25, seed+4)
                pub_output = self.wait_ok(pub, 14)
                self.assertIn("tudo confirmado", pub_output)
                self.assertRegex(pub_output, r"descartados=[1-9]\d*")
                original = self.rows("pub")
                expected = {(r[2], r[3]) for r in original}
                self.assertEqual(len(original), 90)
                self.assertEqual(len(expected), 90)
                self.assertEqual({int(r[3]) for r in original}, set(range(1, 91)))
                g2_keys = {(r[2], r[3]) for i, r in enumerate(original) if i % 3 != 0}
                deadline = time.monotonic() + 8
                while time.monotonic() < deadline:
                    if all({(r[2], r[3]) for r in self.rows(n)} == expected for n in ("g1", "g2")):
                        break
                    time.sleep(.05)
                time.sleep(.6)
                for p in clients:
                    p.send_signal(signal.SIGTERM)
                    self.wait_ok(p, 3)
                broker.send_signal(signal.SIGTERM)
                broker_output = self.wait_ok(broker, 3)
                self.assertRegex(broker_output, r"descartados=[1-9]\d*")
                for name in ("g1", "g2"):
                    counts = collections.Counter((r[2], r[3]) for r in self.rows(name))
                    self.assertEqual(set(counts), expected)
                    if name == "g2":
                        self.assertTrue(all(counts[k] == 1 for k in g2_keys))
                    else:
                        self.assertTrue(any(v > 1 for v in counts.values()))
                self.assertEqual(self.rows("none"), [])
                print(f"\nseed={seed}: 90 publicações únicas; G1={len(self.rows('g1'))} linhas; "
                      f"misto={len(self.rows('g2'))} linhas; fluxos G2 sem duplicados; nenhum estranho")

    def test_evicted_subscriber_stops_after_resume(self):
        broker, common = self.start_network(duration=12, evict=.8)
        sub = self.launch("subscriber", "sub", common + f"log={self.root}/sub.log\n"
                          "duration=10\nsubscribe=north/* qos=2\n")
        pub = self.launch("publisher", "pub", common + f"log={self.root}/pub.log\n"
                          "start_after=.7\ndrain=2\n" + f"publish={TOPIC} qos=2 count=30 rate=10\n")
        self.wait_rows("sub", 2)
        sub.send_signal(signal.SIGSTOP)
        time.sleep(1.5)
        sub.send_signal(signal.SIGCONT)
        self.assertIn("expulso pelo broker", self.wait_ok(sub, 2))
        self.assertLess(len(self.rows("sub")), 30)
        self.wait_ok(pub, 5)
        broker.send_signal(signal.SIGTERM)
        self.assertIn("expulso", self.wait_ok(broker, 3))


if __name__ == "__main__":
    unittest.main()
