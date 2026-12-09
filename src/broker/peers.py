"""Sessões entre brokers (fase 4).

Um TCP bidirecional por vizinhança configurada; o menor (IPv4, porta TCP)
abre a sessão. O EventCast reutiliza DELIVER e ACK; cada sentido tem a sua
janela de envio e receção. A rede lógica do enunciado é uma linha (uma árvore):
flooding com split horizon é suficiente, sem mapa global nem terceiro protocolo.
"""

import ipaddress
import socket
import threading
import time
from collections import deque

from common.reliable import ReliableSender
from common.seq import SeqTracker
from common.topics import is_valid_topic
from protocol import eventcast as ec
from protocol import subcontrol as sc

CONNECT_TIMEOUT = 2.0
HELLO_TIMEOUT = 5.0
RETRY = 0.2
STARTUP_GRACE = 10.0  


def endpoint_order(endpoint):
    return int(ipaddress.IPv4Address(endpoint[0])), endpoint[1]


class PeerLink:
    def __init__(self, endpoint, sid, udp_addr, conn, udp):
        self.endpoint, self.sid, self.udp_addr = endpoint, sid, udp_addr
        self.conn = conn
        self.sender = ReliableSender(udp, udp_addr)
        self.tracker = SeqTracker()

    def enqueue(self, publication):
        topic, qos, mid, payload = publication
        self.sender.send(lambda seq: ec.encode(ec.Deliver(self.sid, seq, mid, topic, qos, payload)))


class PeerManager:
    def __init__(self, cfg, node_id, stop, tcp, udp, log):
        self.cfg, self.node_id, self.stop, self.udp, self.log = cfg, node_id, stop, udp, log
        self.local = (cfg.bind, tcp.getsockname()[1])
        self.data_port = udp.getsockname()[1]
        self.neighbors = {p.as_tuple() for p in cfg.peers} - {self.local}
        self.lock = threading.Lock()
        self.links = {}               # endpoint de controlo -> PeerLink
        self.by_wire = {}             # (endereço UDP remoto, SESSION) -> PeerLink
        self.next_sid = 1             # atribuído pelo aceitante
        self.startup = {p: deque() for p in self.neighbors}
        self.startup_until = time.monotonic() + STARTUP_GRACE
        self.closed = False

    def start(self):
        for endpoint in sorted(self.neighbors, key=endpoint_order):
            if endpoint_order(self.local) < endpoint_order(endpoint):
                threading.Thread(target=self._connect_loop, args=(endpoint,), daemon=True).start()

    def _active(self):
        return not self.closed and not self.stop.is_set()

    def _install_locked(self, endpoint, sid, addr, conn):
        """A sessão só fica disponível para UDP depois de HELLO_ACK."""
        if not self._active() or endpoint in self.links or (addr, sid) in self.by_wire:
            raise sc.ProtocolError("sessão de broker duplicada ou terminada")
        link = PeerLink(endpoint, sid, addr, conn, self.udp)
        self.links[endpoint] = link
        self.by_wire[(addr, sid)] = link
        queued = self.startup.pop(endpoint, ())
        for publication in queued:
            link.enqueue(publication)
        self.log(f"peer {endpoint[0]}:{endpoint[1]} ligado (SESSION {sid}, UDP {addr[1]})")
        return link

    def accept(self, conn, ip, hello):
        """Chamado pela thread TCP do broker após ler o HELLO de ROLE=3."""
        endpoint = (ip, hello.control_port)
        if (endpoint not in self.neighbors or not hello.node_id or not hello.udp_port
                or endpoint_order(endpoint) >= endpoint_order(self.local)):
            raise sc.ProtocolError("HELLO de broker não configurado ou iniciador incorreto")
        with self.lock:
            if not self._active():
                return
            if endpoint in self.links:
                sc.send_msg(conn, sc.HelloAck(sc.ST_ID_IN_USE, 0, 0))
                return
            sid = self.next_sid
            self.next_sid = sid % 65535 + 1
            sc.send_msg(conn, sc.HelloAck(sc.ST_OK, self.data_port, sid))
            conn.settimeout(None)
            link = self._install_locked(endpoint, sid, (ip, hello.udp_port), conn)
        self._watch(link)

    def _connect_loop(self, endpoint):
        """Só um lado inicia; o vizinho pode arrancar mais tarde. Reabre após EOF."""
        while self._active():
            conn = None
            link = None
            try:
                conn = socket.create_connection(endpoint, timeout=CONNECT_TIMEOUT,
                                                source_address=(self.local[0], 0))
                conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                conn.settimeout(HELLO_TIMEOUT)
                sc.send_msg(conn, sc.Hello(sc.ROLE_BROKER, self.data_port, self.node_id, self.local[1]))
                ack = sc.recv_msg(conn)
                if (not isinstance(ack, sc.HelloAck) or ack.status != sc.ST_OK
                        or not ack.data_port or not ack.session):
                    raise sc.ProtocolError("HELLO_ACK de broker recusado ou inválido")
                conn.settimeout(None)
                with self.lock:
                    link = self._install_locked(endpoint, ack.session, (endpoint[0], ack.data_port), conn)
                self._watch(link)
            except (OSError, sc.ConnectionClosed, sc.ProtocolError):
                pass
            finally:
                if link is not None:
                    self._detach(link)
                if conn is not None:
                    conn.close()
            self.stop.wait(RETRY)

    def _watch(self, link):
        """O TCP conserva a sessão; com flooding não há anúncios de filtros."""
        try:
            while self._active():
                msg = sc.recv_msg(link.conn)
                if isinstance(msg, sc.Bye):
                    break
                raise sc.ProtocolError("pedido de controlo inesperado entre brokers")
        except (OSError, sc.ConnectionClosed):
            pass
        except sc.ProtocolError as exc:
            self.log(f"peer {link.endpoint}: {exc}")
            self._send_bye(link, sc.BYE_ERROR)
        finally:
            self._detach(link)

    def _remove_locked(self, link):
        if self.links.get(link.endpoint) is not link:
            return False
        del self.links[link.endpoint]
        self.by_wire.pop((link.udp_addr, link.sid), None)
        link.sender.close()
        return True

    @staticmethod
    def _send_bye(link, reason):
        try:
            sc.send_msg(link.conn, sc.Bye(reason))
        except OSError:
            pass

    @staticmethod
    def _close_socket(link):
        try:
            link.conn.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        link.conn.close()

    def _detach(self, link):
        with self.lock:
            removed = self._remove_locked(link)
        if removed:
            self.log(f"peer {link.endpoint[0]}:{link.endpoint[1]} desligado")
            self._close_socket(link)

    def forward(self, topic, qos, msg, exclude=None):
        """Uma cópia por vizinho, exceto o que enviou a publicação (split horizon)."""
        publication = (topic, qos, msg.msg_id, msg.payload)
        with self.lock:
            if not self._active():
                return
            for endpoint in self.neighbors:
                if endpoint == exclude:
                    continue
                link = self.links.get(endpoint)
                if link is not None:
                    link.enqueue(publication)
                elif endpoint in self.startup and time.monotonic() < self.startup_until:
                    self.startup[endpoint].append(publication)
                # Uma ligação que falhou não bloqueia as restantes, sem armazenamento persistente,
                # não prometemos entregar a um broker indisponível; volta a receber ao religar.

    def receive(self, msg, addr):
        """Valida origem/sessão/tópico; SEQ repetido é confirmado, mas não reencaminhado."""
        if not is_valid_topic(msg.topic):
            return None
        with self.lock:
            link = self.by_wire.get((addr, msg.session))
            if link is None:
                return None
            is_new = link.tracker.receive(msg.seq)
            if not link.tracker.has(msg.seq):
                return None
            return link.endpoint, is_new, ec.Ack(link.sid, msg.seq, link.tracker.next)

    def ack(self, msg, addr):
        with self.lock:
            link = self.by_wire.get((addr, msg.session))
            if link is None:
                return False
            link.sender.on_ack(msg.seq, msg.next)
            return True

    def tick(self):
        expired = []
        with self.lock:
            if time.monotonic() >= self.startup_until and self.startup:
                for endpoint, queue in self.startup.items():
                    if queue:
                        self.log(f"peer {endpoint}: arranque sem ligação; descartadas {len(queue)} publicações")
                self.startup.clear()
            for link in list(self.links.values()):
                if link.sender.close_if_stalled(self.cfg.evict_after):
                    self._remove_locked(link)
                    expired.append(link)
                else:
                    link.sender.tick()
        for link in expired:
            self.log(f"peer {link.endpoint}: {self.cfg.evict_after:g} s sem confirmar nada: ligação fechada")
            self._send_bye(link, sc.BYE_EVICTED)
            self._close_socket(link)

    def close(self):
        with self.lock:
            self.closed = True
            links = list(self.links.values())
            for link in links:
                self._remove_locked(link)
            self.startup.clear()
        for link in links:
            self._send_bye(link, sc.BYE_NORMAL)
            self._close_socket(link)