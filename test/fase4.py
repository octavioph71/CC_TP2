"""Integração da fase 4: três brokers reais (TCP/UDP em loopback), clientes reais.
Executar: python3 test/fase4.py -v.
"""
import collections
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))
from broker.broker import Broker
from common.config import BrokerConfig, Endpoint
from protocol import eventcast as ec
from protocol import subcontrol as sc

TOPIC = 'north/station7/temperature'
OTHER = 'south/station3/pm25'


def free_port(ip, kind):
    with socket.socket(socket.AF_INET, kind) as s:
        s.bind((ip, 0))
        return s.getsockname()[1]


class DropFirst:
    """Descarta deterministicamente a primeira tentativa de vários SEQ num troço."""
    def __init__(self, sock):
        self.sock, self.dropped = sock, set()
        self.messages = {}
        self.attempts = collections.Counter()

    def sendto(self, raw, addr):
        msg = ec.decode(raw)
        if isinstance(msg, ec.Deliver):
            self.messages[msg.seq] = (msg.topic, msg.msg_id, msg.qos, msg.payload)
            self.attempts[msg.seq] += 1
        if isinstance(msg, ec.Deliver) and msg.seq % 11 == 0 and msg.seq not in self.dropped:
            self.dropped.add(msg.seq)
            return len(raw)
        return self.sock.sendto(raw, addr)


class DropLastPeerAck:
    """Perde o ACK do último SEQ: obriga a receber uma cópia repetida no broker."""
    def __init__(self, sock, peer_addr, sender_socket):
        self.sock, self.peer_addr, self.dropped = sock, peer_addr, False
        self.sender_socket = sender_socket

    def __getattr__(self, name):
        return getattr(self.sock, name)

    def sendto(self, raw, addr):
        msg = ec.decode(raw)
        if (addr == self.peer_addr and isinstance(msg, ec.Ack) and (msg.seq == 79 or msg.next == 80)
                and self.sender_socket.attempts[79] < 2):
            self.dropped = True
            return len(raw)
        return self.sock.sendto(raw, addr)


class Phase4(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='tp2_phase4_')
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name)
        self.processes = []
        self.brokers = []
        self.addCleanup(self.clean)
        self.endpoints = [Endpoint(f'127.0.0.{i}', free_port(f'127.0.0.{i}', socket.SOCK_STREAM))
                          for i in (1, 2, 3)]
        for i, endpoint in enumerate(self.endpoints):
            peers = [self.endpoints[j] for j in (i - 1, i + 1) if 0 <= j < 3]
            cfg = BrokerConfig(endpoint.host, endpoint.port,
                               free_port(endpoint.host, socket.SOCK_DGRAM), 30, 5, peers)
            self.brokers.append(Broker(cfg, f'b{i+1}', threading.Event()))

    def clean(self):
        for p in self.processes:
            if p.poll() is None:
                p.kill()
            p.communicate(timeout=3)
        for b in self.brokers:
            b.stop.set()
        for b in self.brokers:
            if hasattr(b, 'udp'):
                b.shutdown()

    def until(self, predicate, timeout=5):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if predicate():
                return
            time.sleep(.01)
        self.fail('condição não satisfeita dentro do prazo')

    def start_brokers(self):
        for b in self.brokers:
            b.start()
            time.sleep(.08)
        self.until(lambda: [len(b.peers.links) for b in self.brokers] == [1, 2, 1])
        self.until(lambda: all(self.route(i, j)[0] for i, j in
                               ((0, 1), (1, 0), (1, 2), (2, 1))))

    def route(self, i, j):
        manager = self.brokers[i].peers
        with manager.lock:
            link = manager.links.get(self.endpoints[j].as_tuple())
            if link is None:
                return False, set()
            return link.remote_complete, set(link.remote_filters)

    def raw_client(self, i, role, name):
        udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.addCleanup(udp.close)
        udp.bind(('127.0.0.1', 0))
        udp.settimeout(2)
        conn = socket.create_connection(self.endpoints[i].as_tuple(), timeout=4.5)
        self.addCleanup(conn.close)
        sc.send_msg(conn, sc.Hello(role, udp.getsockname()[1], name))
        ack = sc.recv_msg(conn)
        self.assertIsInstance(ack, sc.HelloAck)
        self.assertEqual(ack.status, sc.ST_OK)
        return conn, udp, ack

    def request(self, conn, msg):
        sc.send_msg(conn, msg)
        ack = sc.recv_msg(conn)
        expected = sc.SubAck if isinstance(msg, sc.Subscribe) else sc.UnsubAck
        self.assertEqual(ack, expected(sc.ST_OK))

    def link(self, i, j):
        return self.brokers[i].peers.links[self.endpoints[j].as_tuple()]

    def launch(self, role, name, i, body):
        config = self.path / (name + '.conf')
        config.write_text(f'broker_control={self.endpoints[i]}\nlog={self.path}/{name}.log\n' + body)
        p = subprocess.Popen([str(ROOT/'run.sh'), role, '--id', name, '--config', str(config)],
                             cwd='/', stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        self.processes.append(p)
        return p

    def rows(self, name):
        p = self.path / (name + '.log')
        return [tuple(line.split()[2:4]) for line in p.read_text().splitlines()] if p.exists() else []

    def wait_ok(self, p, timeout=10):
        out, _ = p.communicate(timeout=timeout)
        self.assertEqual(p.returncode, 0, out)
        self.assertNotIn('Traceback', out)
        return out

    def interested(self, i, topic, qos=2):
        b = self.brokers[i]
        with b.state.lock:
            return tuple(sorted(q for _, q in b.state.interested(topic, qos)))

    def test_broker_hello_and_only_configured_neighbors(self):
        hello = sc.Hello(sc.ROLE_BROKER, 7311, 'broker1', 7310)
        raw = sc.encode(hello)
        self.assertEqual(sc.decode(raw[0], raw[3:]), hello)
        self.assertEqual(len(raw), 3 + 6 + len('broker1'))
        self.start_brokers()
        self.assertEqual(self.link(0, 1).sid, self.link(1, 0).sid)
        self.assertEqual(self.link(1, 2).sid, self.link(2, 1).sid)
        self.assertEqual(self.link(0, 1).udp_addr[1], self.brokers[1].cfg.data_port)

        with socket.create_connection(self.endpoints[2].as_tuple(), timeout=2,
                                      source_address=(self.endpoints[0].host, 0)) as conn:
            sc.send_msg(conn, sc.Hello(sc.ROLE_BROKER, self.brokers[0].cfg.data_port,
                                      'b1', self.endpoints[0].port))
            self.assertEqual(sc.recv_msg(conn), sc.Bye(sc.BYE_ERROR))
        self.assertEqual([len(b.peers.links) for b in self.brokers], [1, 2, 1])

    def test_two_hops_bidirectional_with_loss_and_split_horizon(self):
        self.start_brokers()
        for i, j in ((0, 1), (1, 2), (2, 1), (1, 0)):
            sender = self.link(i, j).sender
            with sender.lock:
                sender.sock = DropFirst(sender.sock)

        last_ack = DropLastPeerAck(self.brokers[2].udp, self.link(2, 1).udp_addr,
                                   self.link(1, 2).sender.sock)
        self.brokers[2].udp = last_ack
        subs = [self.launch('subscriber', 's1', 0, 'duration=15\nsubscribe=south/* qos=2\n'),
                self.launch('subscriber', 's2', 2, 'duration=15\nsubscribe=north/* qos=2\n')]
        self.until(lambda: self.interested(0, OTHER) == (2,) and self.interested(2, TOPIC) == (2,))
        self.until(lambda: 'north/*' in self.route(0, 1)[1] and 'south/*' in self.route(2, 1)[1])
        p1 = self.launch('publisher', 'p1', 0, f'start_after=0.1\ndrain=10\npublish={TOPIC} qos=2 count=80 rate=100\n')
        p2 = self.launch('publisher', 'p2', 2, f'start_after=0.1\ndrain=10\npublish={OTHER} qos=1 count=80 rate=100\n')
        for p in (p1, p2):
            self.assertIn('tudo confirmado', self.wait_ok(p))
        self.until(lambda: len(set(self.rows('s1'))) == 80 and len(set(self.rows('s2'))) == 80, 10)
        self.until(lambda: all(self.link(i,j).sender.idle() for i,j in ((0,1),(1,2),(2,1),(1,0))), 5)
        self.assertEqual(set(self.rows('p1')), set(self.rows('s2')))
        self.assertEqual(set(self.rows('p2')), set(self.rows('s1')))
        self.assertEqual(len(self.rows('s2')), 80)

        for i,j in ((0,1),(1,2),(2,1),(1,0)):
            s = self.link(i,j).sender
            self.assertEqual(s.next_seq, 80)
            self.assertGreaterEqual(s.retransmissions, 8)
            self.assertEqual(s.transmissions, 80 + s.retransmissions)
        self.assertTrue(last_ack.dropped)
        self.assertGreaterEqual(self.link(1,2).sender.retransmissions, 9)
        for path, qos in ((((0,1),(1,2)), 2), (((2,1),(1,0)), 1)):
            first = self.link(*path[0]).sender.sock.messages
            second = self.link(*path[1]).sender.sock.messages
            # A ordem pode mudar sob perda; a identidade, o tópico, QoS e payload não.
            self.assertEqual(set(first.values()), set(second.values()))
            self.assertEqual({row[2] for row in first.values()}, {qos})
        for s in subs:
            s.send_signal(signal.SIGTERM)
            self.wait_ok(s, 3)

    def test_remote_dynamic_subscription_and_cancel(self):
        self.start_brokers()
        sub = self.launch('subscriber', 's', 2, f'duration=15\nat=1 subscribe={TOPIC} qos=2\n'
                          f'at=3 unsubscribe={TOPIC}\nat=5 subscribe={TOPIC} qos=1\n')

        udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.addCleanup(udp.close)
        udp.bind(('127.0.0.1', 0)); udp.settimeout(2)
        conn = socket.create_connection(self.endpoints[0].as_tuple(), timeout=2)
        self.addCleanup(conn.close)
        sc.send_msg(conn, sc.Hello(sc.ROLE_PUBLISHER, udp.getsockname()[1], 'p'))
        hello = sc.recv_msg(conn)
        self.assertEqual(hello.status, sc.ST_OK)
        sc.send_msg(conn, sc.Register(2, TOPIC)); reg = sc.recv_msg(conn)
        self.assertEqual(reg.status, sc.ST_OK)
        forwarded = 0
        for seq, expected in enumerate(((), (2,), (), (1,))):
            self.until(lambda: self.interested(2, TOPIC) == expected, 5)
            self.until(lambda: (TOPIC in self.route(0, 1)[1]) == bool(expected))
            if expected:
                forwarded += 1
            msg = ec.Publish(hello.session, seq, seq+1, reg.topic_id, 2, b'x')
            udp.sendto(ec.encode(msg), (self.endpoints[0].host, hello.data_port))
            self.assertEqual(ec.decode(udp.recvfrom(1024)[0]), ec.Ack(hello.session, seq, seq+1))
            self.until(lambda: self.link(1,2).sender.next_seq == forwarded and self.link(1,2).sender.idle())
            self.assertEqual(self.link(0,1).sender.next_seq, forwarded)
            if expected:
                self.until(lambda: (TOPIC, str(seq+1)) in self.rows('s'))
        self.assertEqual(self.rows('s'), [(TOPIC, '2'), (TOPIC, '4')])

        self.assertEqual(self.link(0,1).sender.next_seq, 2)
        self.assertEqual(self.link(1,2).sender.next_seq, 2)
        self.assertEqual(self.link(1,0).sender.next_seq, 0)
        self.assertEqual(self.link(2,1).sender.next_seq, 0)
        sub.send_signal(signal.SIGTERM); self.wait_ok(sub, 3)


    def test_interest_messages_binary_and_fragmented(self):
        messages = [sc.InterestUpdate(True, 'north/*'),
                    sc.InterestUpdate(False, 'north/*'),
                    sc.InterestState(False), sc.InterestState(True),
                    sc.RouteBarrier(0x12345678), sc.RouteAck(0x12345678)]
        encoded = [sc.encode(msg) for msg in messages]
        self.assertEqual(encoded[0], b'\x10\x00\x09\x01\x07north/*')
        self.assertEqual(encoded[-2], b'\x12\x00\x04\x12\x34\x56\x78')
        buffer, decoded = bytearray(), []
        for byte in b''.join(encoded):
            buffer.append(byte)
            decoded.extend(sc.extract_messages(buffer))
        self.assertEqual(decoded, messages)
        self.assertFalse(buffer)
        for kind, body in ((sc.T_INTEREST_UPDATE, b'\x02\x00'),
                           (sc.T_INTEREST_UPDATE, b'\x01\x03x'),
                           (sc.T_INTEREST_STATE, b'\x02'),
                           (sc.T_ROUTE_ACK, b'\x00' * 4),
                           (sc.T_ROUTE_BARRIER, b'\x01')):
            with self.assertRaises(sc.ProtocolError):
                sc.decode(kind, body)

    def test_shared_interests_and_immediate_route_confirmation(self):
        self.start_brokers()
        a, _, _ = self.raw_client(2, sc.ROLE_SUBSCRIBER, 'a')
        b, _, _ = self.raw_client(2, sc.ROLE_SUBSCRIBER, 'b')
        c, _, _ = self.raw_client(1, sc.ROLE_SUBSCRIBER, 'c')
        self.request(a, sc.Subscribe(1, 'north/*'))
        # Não esperamos pela convergência: o SUB_ACK já a confirma.
        self.assertEqual(self.route(0, 1), (True, {'north/*'}))
        self.assertEqual(self.route(2, 1), (True, set()))
        self.request(b, sc.Subscribe(2, 'north/*'))
        self.request(b, sc.Subscribe(2, TOPIC))
        self.request(c, sc.Subscribe(2, 'north/*'))
        self.assertEqual(self.route(0, 1)[1], {'north/*', TOPIC})
        self.assertEqual(self.route(2, 1)[1], {'north/*'})
        self.request(a, sc.Unsubscribe('north/*'))
        self.assertEqual(self.route(0, 1)[1], {'north/*', TOPIC})
        self.request(b, sc.Unsubscribe('north/*'))
        self.assertEqual(self.route(0, 1)[1], {'north/*', TOPIC})
        self.request(c, sc.Unsubscribe('north/*'))
        self.assertEqual(self.route(0, 1)[1], {TOPIC})
        self.assertEqual(self.route(2, 1)[1], set())
        b.close()  # EOF tem de retirar o último interesse sem UNSUBSCRIBE.
        self.until(lambda: self.route(0, 1) == (True, set()))

    def test_selective_t5_cost(self):
        """Mesmos fluxos e filtros de core/cfg/t5_brokers, a cadência acelerada."""
        self.start_brokers()
        subs = [self.launch('subscriber', 's1', 0, 'duration=15\nsubscribe=north/* qos=2\nsubscribe=west/* qos=2\n'),
                self.launch('subscriber', 's2', 1, 'duration=15\nsubscribe=south/* qos=2\n'),
                self.launch('subscriber', 's3', 2, 'duration=15\nsubscribe=north/* qos=2\n'),
                self.launch('subscriber', 's4', 2, 'duration=15\nsubscribe=unused/* qos=2\n')]
        self.until(lambda: self.route(0, 1)[1] == {'north/*', 'south/*', 'unused/*'}
                   and self.route(2, 1)[1] == {'north/*', 'west/*', 'south/*'}
                   and self.route(1, 2)[1] == {'north/*', 'unused/*'})
        self.until(lambda: self.interested(0, TOPIC) == (2,)
                   and self.interested(1, OTHER) == (2,))
        p1 = self.launch('publisher', 'p1', 0, 'start_after=.1\ndrain=5\n'
                         f'publish={TOPIC} qos=2 count=60 rate=100\n'
                         f'publish={OTHER} qos=1 count=30 rate=100\n'
                         'publish=east/station1/humidity qos=2 count=30 rate=100\n')
        p2 = self.launch('publisher', 'p2', 2, 'start_after=.1\ndrain=5\n'
                         'publish=west/station2/temperature qos=2 count=40 rate=100\n')
        for p in (p1, p2):
            self.assertIn('tudo confirmado', self.wait_ok(p))
        self.until(lambda: [len(set(self.rows(f's{i}'))) for i in range(1,5)] == [100, 30, 60, 0])
        directions = ((0,1), (1,2), (2,1), (1,0))
        self.until(lambda: all(self.link(i,j).sender.idle() for i,j in directions))
        self.assertEqual(set(self.rows('s1')), {r for r in self.rows('p1') if r[0] == TOPIC}
                         | set(self.rows('p2')))
        self.assertEqual(set(self.rows('s2')), {r for r in self.rows('p1') if r[0] == OTHER})
        self.assertEqual(set(self.rows('s3')), {r for r in self.rows('p1') if r[0] == TOPIC})
        self.assertEqual(len(self.rows('s1')), 100)
        self.assertEqual(len(self.rows('s3')), 60)
        counts = [self.link(i,j).sender.next_seq for i,j in directions]
        self.assertEqual(counts, [90, 60, 40, 40])
        print(f'T5: DELIVER distintos por troço {counts}; total={sum(counts)}; '
              f'tentativas={sum(self.link(i,j).sender.transmissions for i,j in directions)}', flush=True)
        for sub in subs:
            sub.send_signal(signal.SIGTERM)
            self.wait_ok(sub, 3)

    def test_concurrent_route_barriers(self):
        self.start_brokers()
        a, _, _ = self.raw_client(0, sc.ROLE_SUBSCRIBER, 'a')
        b, _, _ = self.raw_client(2, sc.ROLE_SUBSCRIBER, 'b')
        # Pedidos simultâneos em sentidos opostos: nenhum leitor TCP pode bloquear.
        sc.send_msg(a, sc.Subscribe(2, 'north/*'))
        sc.send_msg(b, sc.Subscribe(2, 'south/*'))
        self.assertEqual(sc.recv_msg(a), sc.SubAck(sc.ST_OK))
        self.assertEqual(sc.recv_msg(b), sc.SubAck(sc.ST_OK))
        self.assertEqual(self.route(0, 1)[1], {'south/*'})
        self.assertEqual(self.route(2, 1)[1], {'north/*'})
        sc.send_msg(a, sc.Unsubscribe('north/*'))
        sc.send_msg(b, sc.Unsubscribe('south/*'))
        self.assertEqual(sc.recv_msg(a), sc.UnsubAck(sc.ST_OK))
        self.assertEqual(sc.recv_msg(b), sc.UnsubAck(sc.ST_OK))
        self.assertEqual(self.route(0, 1)[1], set())
        self.assertEqual(self.route(2, 1)[1], set())

    def test_eviction_withdraws_remote_interest(self):
        self.brokers[2].cfg.evict_after = .4
        self.start_brokers()
        conn, _, _ = self.raw_client(2, sc.ROLE_SUBSCRIBER, 'silent')
        self.request(conn, sc.Subscribe(2, 'north/*'))
        self.assertEqual(self.route(0, 1)[1], {'north/*'})
        p = self.launch('publisher', 'p', 0, f'start_after=.1\ndrain=5\npublish={TOPIC} qos=2 count=1 rate=1\n')
        self.wait_ok(p)
        # O cliente UDP não envia ACK; o broker retira também o anúncio.
        self.assertEqual(sc.recv_msg(conn), sc.Bye(sc.BYE_EVICTED))
        self.until(lambda: self.route(0, 1) == (True, set()))
        self.assertEqual(self.link(0,1).sender.next_seq, 1)

    def test_reconnect_relearns_interests(self):
        self.start_brokers()
        conn, _, _ = self.raw_client(2, sc.ROLE_SUBSCRIBER, 'old')
        self.request(conn, sc.Subscribe(2, 'north/*'))
        old = self.brokers[2]
        old.stop.set()
        old.shutdown()
        self.until(lambda: self.route(0, 1) == (True, set()))
        # O anúncio da sessão anterior desaparece e não pode regressar sozinho.
        # Num teste in-process, o accept/recv das threads antigas pode ainda
        # conservar uma referência aos sockets até ao timeout/EOF.
        conn.close()

        def ports_released():
            try:
                with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as tcp:
                    tcp.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                    tcp.bind((old.cfg.bind, old.cfg.control_port))
                with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as udp:
                    udp.bind((old.cfg.bind, old.cfg.data_port))
                return True
            except OSError:
                return False

        self.until(ports_released, 3)
        self.brokers[2] = Broker(old.cfg, 'b3-new', threading.Event())
        self.brokers[2].start()
        self.until(lambda: self.route(1, 2) == (True, set()))
        self.until(lambda: self.route(0, 1) == (True, set()))
        conn, _, _ = self.raw_client(2, sc.ROLE_SUBSCRIBER, 'new')
        self.request(conn, sc.Subscribe(2, 'south/*'))
        self.assertEqual(self.route(0, 1), (True, {'south/*'}))

    def test_late_middle_broker_preserves_startup_publications(self):
        self.brokers[0].start()
        self.brokers[2].start()
        sub = self.launch('subscriber', 's', 2, 'duration=15\nsubscribe=north/* qos=2\n')
        self.until(lambda: self.interested(2, TOPIC) == (2,))
        pub = self.launch('publisher', 'p', 0, f'start_after=.1\ndrain=5\npublish={TOPIC} qos=2 count=20 rate=100\n')
        self.assertIn('tudo confirmado', self.wait_ok(pub))
        self.assertEqual(self.rows('s'), [])
        self.brokers[1].start()
        self.until(lambda: len(self.rows('s')) == 20)
        self.assertEqual(set(self.rows('s')), set(self.rows('p')))
        self.until(lambda: self.route(0, 1) == (True, {'north/*'}))
        sub.send_signal(signal.SIGTERM)
        self.wait_ok(sub, 3)

    def test_route_barrier_timeout_is_not_success(self):
        # Peer que completa HELLO mas nunca responde às barreiras TCP.
        self.brokers[1].start()
        with socket.create_connection(self.endpoints[1].as_tuple(), timeout=2,
                                      source_address=(self.endpoints[0].host, 0)) as peer:
            sc.send_msg(peer, sc.Hello(sc.ROLE_BROKER, self.brokers[0].cfg.data_port,
                                      'silent-peer', self.endpoints[0].port))
            self.assertEqual(sc.recv_msg(peer).status, sc.ST_OK)
            conn, _, _ = self.raw_client(1, sc.ROLE_SUBSCRIBER, 's')
            sc.send_msg(conn, sc.Subscribe(2, 'north/*'))
            self.assertEqual(sc.recv_msg(conn), sc.Bye(sc.BYE_ERROR))
            self.until(lambda: not self.interested(1, TOPIC))


if __name__ == '__main__':
    unittest.main()
