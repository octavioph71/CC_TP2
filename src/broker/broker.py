"""Broker: TCP para controlo; UDP para receber e encaminhar publicações.

Threads: aceitar (TCP), uma por cliente (TCP), dados (UDP) e relógio (retransmissões e expulsão).
O estado (sessões, tópicos, filtros) está em sessions.py; as entregas aos subscritores passam por
um ReliableSender por subscritor (common/reliable.py), por isso um subscritor lento ou parado
só atrasa a sua própria fila.
"""

import socket
import sys
import threading

from broker.sessions import SessionStore
from broker.peers import PeerManager
from common.reliable import ReliableSender
from protocol import eventcast as ec
from protocol import subcontrol as sc

HELLO_TIMEOUT = 5.0
TICK = 0.05             #de quanto em quanto tempo o relógio vê retransmissões e expulsões


class Violation(Exception):
    """Mensagem não permitida para a sessão."""


class Broker:
    def __init__(self, cfg, node_id, stop):
        self.cfg, self.node_id, self.stop = cfg, node_id, stop
        self.state = SessionStore()
        self.peers = None

    def log(self, text):
        print(f"[{self.node_id}] {text}", flush=True)

    def start(self):
        self.tcp = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.tcp.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.tcp.bind((self.cfg.bind, self.cfg.control_port))
        self.tcp.listen(64)
        self.tcp.settimeout(0.2)
        self.udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp.bind((self.cfg.bind, self.cfg.data_port))
        self.udp.settimeout(0.1)
        self.peers = PeerManager(self.cfg, self.node_id, self.stop, self.tcp, self.udp, self.log)
        # O plano de controlo local notifica o encaminhamento remoto ao mudar os filtros.
        self.state.on_filters_changed = self.peers.update_local
        for loop in (self._accept_loop, self._data_loop, self._timer_loop):
            threading.Thread(target=loop, daemon=True).start()
        self.log(f"à escuta em {self.cfg.bind} (TCP {self.cfg.control_port}, UDP {self.cfg.data_port})")
        self.peers.start()

    def shutdown(self):
        if self.peers is not None:
            self.peers.close()
        with self.state.lock:
            sessions = list(self.state.sessions.values())
        for session in sessions:
            self._send_session_bye(session, sc.BYE_NORMAL)
            try:
                session.sock.close()
            except OSError:
                pass
        self.tcp.close()
        self.udp.close()

    def _accept_loop(self):
        while not self.stop.is_set():
            try:
                conn, addr = self.tcp.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            threading.Thread(target=self._serve, args=(conn, addr[0]), daemon=True).start()

    def _serve(self, conn, ip):
        """Uma thread por ligação TCP."""
        session = None
        try:
            conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            conn.settimeout(HELLO_TIMEOUT)
            hello = sc.recv_msg(conn)
            if isinstance(hello, sc.Hello) and hello.role == sc.ROLE_BROKER:
                self.peers.accept(conn, ip, hello)
                return
            session = self._handshake(conn, ip, hello)
            while session and not self.stop.is_set():
                msg = sc.recv_msg(conn)
                if isinstance(msg, sc.Bye):
                    break
                self._handle(session, msg)
        except (sc.ConnectionClosed, OSError):
            pass
        except (sc.ProtocolError, Violation) as exc:
            self.log(f"violação do protocolo ({exc}): a fechar a sessão")
            if session is None:
                self._send_bye(conn, sc.BYE_ERROR)
            else:
                self._send_session_bye(session, sc.BYE_ERROR)
        finally:
            self.state.remove(session)
            if session and session.sender:
                session.sender.close()
            conn.close()

    def _handshake(self, conn, ip, hello):
        """HELLO -> HELLO_ACK (traz a porta de dados). Devolve a sessão, ou None se o id já está em uso."""
        if not isinstance(hello, sc.Hello):
            raise Violation("pedido antes do HELLO")
        if hello.role not in (sc.ROLE_PUBLISHER, sc.ROLE_SUBSCRIBER) or not hello.node_id or hello.udp_port == 0:
            raise Violation("HELLO inválido")
        session = self.state.create(hello, ip, conn)
        if session is None:
            sc.send_msg(conn, sc.HelloAck(sc.ST_ID_IN_USE, 0, 0))
            return None
        if session.role == sc.ROLE_SUBSCRIBER:
            session.sender = ReliableSender(self.udp, session.udp_addr)
        try:
            sc.send_msg(conn, sc.HelloAck(sc.ST_OK, self.cfg.data_port, session.sid))
        except OSError:
            self.state.remove(session)
            if session.sender:
                session.sender.close()
            raise
        conn.settimeout(None)
        self.log(f"sessão {session.sid}: {hello.node_id} ({ip}:{hello.udp_port})")
        return session

    def _handle(self, session, msg):
        # Só esta ligação TCP fica serializada; não se mantém o lock global
        # durante a escrita de respostas de controlo.
        with session.control_lock:
            with self.state.lock:
                if self.state.sessions.get(session.sid) is not session:
                    return
            if isinstance(msg, sc.Register) and session.role == sc.ROLE_PUBLISHER:
                reply = self.state.register(session, msg)
            elif isinstance(msg, sc.Subscribe) and session.role == sc.ROLE_SUBSCRIBER:
                reply = self.state.subscribe(session, msg)
            elif isinstance(msg, sc.Unsubscribe) and session.role == sc.ROLE_SUBSCRIBER:
                reply = self.state.unsubscribe(session, msg)
            else:
                raise Violation(f"{type(msg).__name__} não é permitido a este papel")
            # Um ACK de subscrição bem-sucedido não precede os anúncios aos
            # brokers ligados. A thread UDP e as restantes sessões não esperam.
            if (isinstance(reply, (sc.SubAck, sc.UnsubAck)) and reply.status == sc.ST_OK
                    and self.peers is not None and not self.peers.synchronize()):
                raise Violation("prazo de propagação de interesses excedido")
            sc.send_msg(session.sock, reply)

    def _send_session_bye(self, session, reason):
        with session.control_lock:
            self._send_bye(session.sock, reason)

    @staticmethod
    def _send_bye(sock, reason):
        try:
            sc.send_msg(sock, sc.Bye(reason))
        except OSError:
            pass

    def _data_loop(self):
        while not self.stop.is_set():
            try:
                data, addr = self.udp.recvfrom(ec.RECV_BUFSIZE)
                msg = ec.decode(data)
            except socket.timeout:
                continue
            except OSError:
                break
            except ec.DecodeError:
                continue
            # O mesmo socket UDP serve clientes e peers; o tipo e a sessão demultiplexam.
            if isinstance(msg, ec.Publish):
                self._on_publish(msg, addr)
            elif isinstance(msg, ec.Deliver):
                self._on_peer_deliver(msg, addr)
            elif isinstance(msg, ec.Ack):
                self._on_ack(msg, addr)

    def _on_publish(self, msg, addr):
        with self.state.lock:
            pub = self.state.publisher(msg, addr)
            if pub is None:
                return                                 
            topic, flow_qos = pub.topics[msg.topic_id]
            # Valida antes de avançar o SEQ ou confirmar: o tópico por extenso
            # torna o cabeçalho DELIVER maior que o PUBLISH.
            if not ec.fits_delivery(topic, msg.payload):
                return
            # O SEQ é do troço pub -> broker; MSG_ID permanece até ao subscritor.
            expected, holes = pub.tracker.next, pub.tracker.holes
            is_new = pub.tracker.receive(msg.seq)
            hole_opened = pub.tracker.holes > holes
            ack = None
            if pub.tracker.has(msg.seq):               
                ack = ec.encode(ec.Ack(pub.sid, msg.seq, pub.tracker.next))
            # A seleção sob o lock define o instante de aceitação da publicação.
            # Uma alteração posterior não cancela entregas já selecionadas.
            targets = self.state.interested(topic, flow_qos) if is_new else []

        if is_new:
            if hole_opened:
                self.log(f"{pub.node_id}: buraco: esperava SEQ {expected}, chegou {msg.seq}")
            for sub, qos in targets:
                self._deliver(sub, qos, msg, topic)
            if self.peers is not None:
                self.peers.forward(topic, flow_qos, msg)

        # A thread UDP só confirma depois de aceitar as entregas nas filas.
        # Não espera pelos ACK dos subscritores: a fiabilidade é por troço.
        if ack is not None:
            try:
                self.udp.sendto(ack, pub.udp_addr)
            except OSError:
                pass

    @staticmethod
    def _deliver(sub, qos, msg, topic):
        # Cada destinatário tem o seu espaço SEQ, mantendo MSG_ID e tópico.
        sub.sender.send(lambda seq: ec.encode(ec.Deliver(sub.sid, seq, msg.msg_id, topic, qos, msg.payload)))

    def _on_peer_deliver(self, msg, addr):
        """Publicação de um broker vizinho; mantém MSG_ID, tópico e QoS do fluxo."""
        if self.peers is None:
            return
        accepted = self.peers.receive(msg, addr)
        if accepted is None:
            return
        source, is_new, ack = accepted
        if is_new:
            with self.state.lock:
                targets = self.state.interested(msg.topic, msg.qos)
            for sub, qos in targets:
                self._deliver(sub, qos, msg, msg.topic)
            self.peers.forward(msg.topic, msg.qos, msg, exclude=source)
        # Confirma a aceitação, não a entrega final; repetidos não voltam a entrar nas filas.
        try:
            self.udp.sendto(ec.encode(ack), addr)
        except OSError:
            pass

    def _on_ack(self, msg, addr):
        # Primeiro procurar o ACK numa sessão de peer; caso contrário numa sessão local.
        if self.peers is not None and self.peers.ack(msg, addr):
            return
        with self.state.lock:
            sub = self.state.subscriber(msg, addr)
        if sub is not None and sub.sender is not None:
            sub.sender.on_ack(msg.seq, msg.next)

    def _timer_loop(self):
        """Retransmite o que expirou e expulsa quem passou evict_after sem confirmar nada."""
        while not self.stop.wait(TICK):
            if self.peers is not None:
                self.peers.tick()
            with self.state.lock:
                subs = [s for s in self.state.sessions.values() if s.sender is not None]
            for sub in subs:
                if not self._evict_if_stalled(sub):
                    sub.sender.tick()

    def _evict_if_stalled(self, sub):
        # Ordem dos locks: estado -> emissor. O teste de progresso e o fecho
        # usam o mesmo lock dos ACKs; um emissor fechado já não aceita ACKs.
        with self.state.lock:
            if self.state.sessions.get(sub.sid) is not sub:
                return False
            if not sub.sender.close_if_stalled(self.cfg.evict_after):
                return False
            self.state.remove_locked(sub)
        self.log(f"{sub.node_id}: {self.cfg.evict_after:g} s sem confirmar nada: expulso")
        self._send_session_bye(sub, sc.BYE_EVICTED)
        try:
            sub.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        return True


def run(node_id, cfg, stop):
    broker = Broker(cfg, node_id, stop)
    try:
        broker.start()
    except OSError as exc:
        print(f"[{node_id}] não consegui abrir as portas: {exc}", file=sys.stderr)
        return 1
    by_signal = stop.wait(cfg.duration)
    stop.set()
    broker.shutdown()
    broker.log(f"fim ({'sinal' if by_signal else 'duration'})")
    return 0