"""Sessões entre brokers (fase 4).

Um TCP bidirecional por vizinhança configurada; o menor (IPv4, porta TCP)
abre a sessão. O EventCast reutiliza DELIVER e ACK; cada sentido tem a sua
janela de envio e receção. A rede lógica do enunciado é uma linha (uma árvore):
interesses por próximo salto, anunciados por SubControl com split horizon. Não
há mapa global nem terceiro protocolo. Só durante a sincronização inicial de
um ramo desconhecido se encaminha conservadoramente.
"""

import ipaddress
import queue
import socket
import threading
import time
from collections import deque

from common.reliable import ReliableSender
from common.seq import SeqTracker
from common.topics import candidate_filters, is_valid_filter, is_valid_topic
from protocol import eventcast as ec
from protocol import subcontrol as sc

CONNECT_TIMEOUT = 2.0
HELLO_TIMEOUT = 5.0
RETRY = 0.2
STARTUP_GRACE = 10.0
CONTROL_IO_TIMEOUT = 1.0
ROUTE_SYNC_TIMEOUT = 3.0


def endpoint_order(endpoint):
    return int(ipaddress.IPv4Address(endpoint[0])), endpoint[1]


class PeerLink:
    def __init__(self, endpoint, sid, udp_addr, conn, udp):
        self.endpoint, self.sid, self.udp_addr = endpoint, sid, udp_addr
        self.conn = conn
        self.sender = ReliableSender(udp, udp_addr)
        self.tracker = SeqTracker()
        self.remote_filters = set()        # interesses alcançáveis via este vizinho
        self.remote_complete = False       # ramo ainda desconhecido até ao anúncio de estado
        self.advertised_filters = set()    # último conjunto anunciado neste sentido
        self.advertised_complete = None
        # Fila FIFO de controlo: atualizações precedem as barreiras que as confirmam.
        self.outbox = queue.Queue()
        self.send_lock = threading.Lock()
        self.closed = threading.Event()
        self.next_token = 1

    def enqueue(self, publication):
        topic, qos, mid, payload = publication
        self.sender.send(lambda seq: ec.encode(ec.Deliver(self.sid, seq, mid, topic, qos, payload)))


class RouteSync:
    """Barreira de controlo numa árvore; nunca bloqueia a thread de receção TCP."""

    def __init__(self, origin):
        self.origin = origin  # (PeerLink, token) ou None, se iniciada localmente
        self.pending = set()
        self.deadline = time.monotonic() + ROUTE_SYNC_TIMEOUT
        self.done = threading.Event()
        self.success = False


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
        # Só durante o arranque guardamos publicações para vizinhos ainda não ligados.
        self.startup = {p: deque() for p in self.neighbors}
        self.startup_until = time.monotonic() + STARTUP_GRACE
        self.closed = False
        self.local_filters = set()
        self.syncs = set()
        self.pending_syncs = {}           # (PeerLink, token) -> RouteSync

    def start(self):
        # Ambos conhecem o vizinho; só o menor endpoint inicia TCP para evitar duplicação.
        for endpoint in sorted(self.neighbors, key=endpoint_order):
            if endpoint_order(self.local) < endpoint_order(endpoint):
                threading.Thread(target=self._connect_loop, args=(endpoint,), daemon=True).start()

    def _active(self):
        return not self.closed and not self.stop.is_set()

    def _install_locked(self, endpoint, sid, addr, conn):
        """A sessão só fica disponível para UDP depois de HELLO_ACK."""
        if not self._active() or endpoint in self.links or (addr, sid) in self.by_wire:
            raise sc.ProtocolError("sessão de broker duplicada ou terminada")
        conn.settimeout(CONTROL_IO_TIMEOUT)
        link = PeerLink(endpoint, sid, addr, conn, self.udp)
        self.links[endpoint] = link
        self.by_wire[(addr, sid)] = link
        queued = self.startup.pop(endpoint, ())
        self._refresh_routes_locked()
        threading.Thread(target=self._write_control, args=(link,), daemon=True).start()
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

    def _write_control(self, link):
        """Um único escritor por ligação; nenhum lock global durante I/O TCP."""
        try:
            while not link.closed.is_set():
                msg = link.outbox.get()
                if msg is None or link.closed.is_set():
                    break
                with link.send_lock:
                    if link.closed.is_set():
                        break
                    sc.send_msg(link.conn, msg)
        except OSError:
            self._detach(link)

    def _watch(self, link):
        """Recebe anúncios e barreiras pela stream TCP, incluindo fragmentos."""
        buffer = bytearray()
        try:
            while self._active() and not link.closed.is_set():
                try:
                    chunk = link.conn.recv(4096)
                except socket.timeout:
                    continue
                if not chunk:
                    break
                buffer.extend(chunk)
                for msg in sc.extract_messages(buffer):
                    if isinstance(msg, sc.Bye):
                        return
                    self._handle_control(link, msg)
        except OSError:
            pass
        except sc.ProtocolError as exc:
            self.log(f"peer {link.endpoint}: {exc}")
            self._send_bye(link, sc.BYE_ERROR)
        finally:
            self._detach(link)

    def update_local(self, filters):
        """Callback do SessionStore sob o lock do estado local; não faz I/O."""
        with self.lock:
            if filters != self.local_filters:
                self.local_filters = set(filters)
                if self._active():
                    self._refresh_routes_locked()

    def _refresh_routes_locked(self):
        """Anuncia deltas da união dos interesses locais e dos outros ramos.

        Split horizon: não anuncia ao vizinho um interesse aprendido só por ele.
        A disponibilidade inicial de cada ramo é propagada da mesma forma.
        """
        # Para cada vizinho calculamos uma visão diferente: excluímos o ramo desse vizinho.
        # A união preserva interesses partilhados mesmo quando um subscritor sai.
        for endpoint, link in self.links.items():
            filters = set(self.local_filters)
            complete = True
            for other in self.neighbors - {endpoint}:
                branch = self.links.get(other)
                if branch is not None:
                    filters.update(branch.remote_filters)
                    complete = complete and branch.remote_complete
                elif other in self.startup:
                    complete = False
            # Ao perder a certeza, avisa antes de retirar filtros. Ao ganhá-la,
            # anuncia todos os filtros antes de declarar o ramo completo.
            if not complete and link.advertised_complete is not False:
                link.outbox.put(sc.InterestState(False))
            # Diferenças de conjuntos: retirar apenas o que deixou de existir e anunciar o novo.
            for flt in sorted(link.advertised_filters - filters):
                link.outbox.put(sc.InterestUpdate(False, flt))
            for flt in sorted(filters - link.advertised_filters):
                link.outbox.put(sc.InterestUpdate(True, flt))
            if complete and link.advertised_complete is not True:
                link.outbox.put(sc.InterestState(True))
            link.advertised_filters = filters
            link.advertised_complete = complete

    def _handle_control(self, link, msg):
        with self.lock:
            if self.links.get(link.endpoint) is not link:
                return
            if isinstance(msg, sc.InterestUpdate):
                if not is_valid_filter(msg.filter):
                    raise sc.ProtocolError("filtro de interesse inválido")
                if msg.active:
                    link.remote_filters.add(msg.filter)
                else:
                    link.remote_filters.discard(msg.filter)
                self._refresh_routes_locked()
            elif isinstance(msg, sc.InterestState):
                link.remote_complete = msg.complete
                self._refresh_routes_locked()
            elif isinstance(msg, sc.RouteBarrier):
                self._start_sync_locked((link, msg.token))
            elif isinstance(msg, sc.RouteAck):
                self._ack_sync_locked((link, msg.token))
            else:
                raise sc.ProtocolError("pedido de controlo inesperado entre brokers")

    def synchronize(self):
        """Espera pela propagação nos ramos ligados antes do SUB/UNSUB_ACK.

        Só a thread do cliente espera; a receção TCP dos peers não bloqueia.
        As mensagens de barreira seguem os deltas no mesmo TCP, por ordem.
        """
        with self.lock:
            if not self._active():
                return False
            sync = self._start_sync_locked(None)
        if not sync.done.wait(ROUTE_SYNC_TIMEOUT):
            with self.lock:
                self._finish_sync_locked(sync, False)
        return sync.success

    def _start_sync_locked(self, origin):
        # Uma barreira agrega confirmações de todos os ramos, exceto o de origem.
        # Cada ramo usa um token próprio; o leitor TCP nunca espera pelo resultado.
        sync = RouteSync(origin)
        self.syncs.add(sync)
        for link in self.links.values():
            if origin is not None and link is origin[0]:
                continue
            token = link.next_token
            while (link, token) in self.pending_syncs:
                token = token % 0xffffffff + 1
            link.next_token = token % 0xffffffff + 1
            # A identidade da barreira é local à ligação e ao token, não ao tópico.
            key = (link, token)
            sync.pending.add(key)
            self.pending_syncs[key] = sync
            link.outbox.put(sc.RouteBarrier(token))
        # Numa folha não existem outros vizinhos a confirmar: termina imediatamente.
        if not sync.pending:
            self._finish_sync_locked(sync, True)
        return sync

    def _ack_sync_locked(self, key):
        sync = self.pending_syncs.pop(key, None)
        if sync is not None:
            sync.pending.discard(key)
            if not sync.pending:
                self._finish_sync_locked(sync, True)

    def _finish_sync_locked(self, sync, success):
        if sync not in self.syncs:
            return
        self.syncs.remove(sync)
        for key in sync.pending:
            self.pending_syncs.pop(key, None)
        sync.pending.clear()
        # Devolvemos o token original depois de todos os ramos ligados confirmarem.
        # Numa barreira local, done acorda a thread que enviará SUB_ACK/UNSUB_ACK.
        if success and sync.origin is not None:
            link, token = sync.origin
            if self.links.get(link.endpoint) is link:
                link.outbox.put(sc.RouteAck(token))
        sync.success = success
        sync.done.set()

    def _remove_locked(self, link):
        if self.links.get(link.endpoint) is not link:
            return False
        del self.links[link.endpoint]
        self.by_wire.pop((link.udp_addr, link.sid), None)
        link.closed.set()
        link.outbox.put(None)
        link.sender.close()
        if self._active():
            self._refresh_routes_locked()
        # Só se confirma a propagação em ramos ainda ligados. Uma nova sessão
        # recebe de novo o estado integral; não herda anúncios da anterior.
        for sync in list(self.syncs):
            if sync.origin is not None and sync.origin[0] is link:
                self._finish_sync_locked(sync, False)
        for key in list(self.pending_syncs):
            if key[0] is link:
                self._ack_sync_locked(key)
        return True

    @staticmethod
    def _send_bye(link, reason):
        # Não intercalar bytes de BYE com uma mensagem do escritor TCP.
        # Em caso de bloqueio, o encerramento do socket termina a sessão.
        if not link.send_lock.acquire(timeout=0.1):
            return
        try:
            sc.send_msg(link.conn, sc.Bye(reason))
        except OSError:
            pass
        finally:
            link.send_lock.release()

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
        """Uma cópia por próximo salto interessado, nunca de volta à origem."""
        publication = (topic, qos, msg.msg_id, msg.payload)
        candidates = set(candidate_filters(topic))
        with self.lock:
            if not self._active():
                return
            # Forwarding: consulta por próximo salto, não por subscritor remoto.
            # Split Horizon impede devolver os dados ao vizinho de origem.
            for endpoint in self.neighbors:
                if endpoint == exclude:
                    continue
                link = self.links.get(endpoint)
                if link is not None:
                    # Ramo incompleto: enviamos conservadoramente para evitar perdas.
                    # Ramo completo: basta a interseção dos três filtros possíveis.
                    if not link.remote_complete or candidates & link.remote_filters:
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
            # SESSION por si só não identifica um vizinho: pode coincidir noutra ligação.
            link = self.by_wire.get((addr, msg.session))
            if link is None:
                return None
            # Repetir um ACK é necessário; repetir o fan-out por uma retransmissão não é.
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
                self._refresh_routes_locked()
            for sync in list(self.syncs):
                if time.monotonic() >= sync.deadline:
                    self._finish_sync_locked(sync, False)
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
            for sync in list(self.syncs):
                self._finish_sync_locked(sync, False)
            links = list(self.links.values())
            for link in links:
                self._remove_locked(link)
            self.startup.clear()
        for link in links:
            self._send_bye(link, sc.BYE_NORMAL)
            self._close_socket(link)
