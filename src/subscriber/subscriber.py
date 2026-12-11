"""Subscritor: sessão SubControl, receção EventCast e registo de entregas."""

import select
import socket
import sys
import time
from collections import deque

from common.client import SessionError, open_session
from common.log import EventLog
from common.seq import SeqTracker
from protocol import eventcast as ec
from protocol import subcontrol as sc

POLL_INTERVAL = 0.2
CONTROL_TIMEOUT = 5.0


class SubscriptionRequests:
    """Agenda pedidos e associa cada resposta ao único pedido em curso.

    Os ACKs SubControl não têm identificador de pedido. Não fazemos pipelining
    de pedidos de controlo; o socket UDP continua a ser tratado pelo select.
    """

    def __init__(self, cfg, started_at):
        initial = [(started_at, sc.Subscribe(sub.qos, sub.filter)) for sub in cfg.subscribe]
        timed = [(started_at + action.at,
                  sc.Subscribe(action.qos, action.filter) if action.action == "subscribe"
                  else sc.Unsubscribe(action.filter))
                 for action in cfg.at]
        # Ordem estável: subscrições iniciais primeiro; empates na ordem do ficheiro.
        self.requests = deque(initial + sorted(timed, key=lambda item: item[0]))
        self.pending = None
        self.deadline = None

    def send_due(self, sock, now):
        if self.pending is not None or not self.requests or self.requests[0][0] > now:
            return
        _, request = self.requests.popleft()
        sc.send_msg(sock, request)
        # Sem ID de pedido no SUB_ACK/UNSUB_ACK, só um pedido pode estar em curso.
        self.pending = request
        self.deadline = time.monotonic() + CONTROL_TIMEOUT

    def acknowledge(self, msg):
        request = self.pending
        if request is None:
            raise sc.ProtocolError("resposta sem pedido de subscrição")
        expected = sc.SubAck if isinstance(request, sc.Subscribe) else sc.UnsubAck
        if not isinstance(msg, expected):
            raise sc.ProtocolError("resposta não corresponde ao pedido de subscrição")
        if msg.status != sc.ST_OK:
            raise SessionError(f"{type(request).__name__} de {request.filter} recusado: {msg.status}")
        self.pending = None
        self.deadline = None

    def next_wakeup(self, now):
        if self.pending is not None:
            return max(0.0, self.deadline - now)
        if self.requests:
            return max(0.0, self.requests[0][0] - now)
        return POLL_INTERVAL


def read_control(sock, buffer):
    """Lê apenas bytes disponíveis e interpreta as mensagens completas."""
    chunk = sock.recv(4096)
    if not chunk:
        raise sc.ConnectionClosed("ligação TCP fechada")
    buffer.extend(chunk)
    return sc.extract_messages(buffer)


def bye_reason(msg):
    reasons = {sc.BYE_NORMAL: "sessão terminada pelo broker",
               sc.BYE_EVICTED: "expulso pelo broker",
               sc.BYE_ERROR: "erro de protocolo"}
    return reasons.get(msg.reason, f"BYE ({msg.reason})")


def receive_delivery(msg, tracker, delivered, log):
    """Regista antes de confirmar; SEQ e identidade da publicação são distintos.

    Devolve (ACK ou None, número de linhas registadas). O conjunto delivered
    contém apenas publicações G2 e dura toda a execução do subscritor.
    """
    # A janela trata fiabilidade do troço, independentemente da garantia G1/G2.
    tracker.receive(msg.seq)
    if not tracker.has(msg.seq):
        return None, 0
    key = (msg.topic, msg.msg_id)
    recorded = 0
    # G1 regista cada receção reconhecida; G2 só regista uma vez por identidade.
    if msg.qos == 1 or key not in delivered:
        log.write(msg.topic, msg.msg_id)
        if msg.qos == 2:
            delivered.add(key)
        recorded = 1
    # Mesmo um duplicado G2 tem ACK: assim o emissor deixa de retransmitir.
    return ec.Ack(msg.session, msg.seq, tracker.next), recorded


def run(node_id, cfg, stop, started_at=None):
    if started_at is None:
        started_at = time.monotonic()
    end = started_at + cfg.duration
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as usock:
        usock.bind(("0.0.0.0", 0))
        try:
            sock, ack = open_session(cfg.broker_control, sc.ROLE_SUBSCRIBER, node_id,
                                     usock.getsockname()[1], stop)
        except SessionError as exc:
            print(f"[{node_id}] {exc}", file=sys.stderr)
            return 1

        with sock:
            sock.settimeout(CONTROL_TIMEOUT)
            requests = SubscriptionRequests(cfg, started_at)
            return receive_loop(node_id, cfg, stop, end, sock, usock, ack, requests)


def receive_loop(node_id, cfg, stop, end, sock, usock, ack, requests):
    data_addr = (cfg.broker_control.host, ack.data_port)
    print(f"[{node_id}] sessão {ack.session}; dados em {data_addr[0]}:{data_addr[1]}", flush=True)
    tracker = SeqTracker()
    delivered = set()
    control_buffer = bytearray()
    received = 0
    remote_closed = False
    exit_code = 0

    with EventLog(cfg.log, node_id) as log:
        try:
            while not stop.is_set():
                now = time.monotonic()
                if now >= end:
                    break
                if requests.deadline is not None and now >= requests.deadline:
                    raise SessionError("sem resposta ao pedido de subscrição")
                # Um BYE parcial tem prioridade sobre datagramas UDP antigos.
                closing = bool(control_buffer and control_buffer[0] == sc.T_BYE)
                if not closing:
                    requests.send_due(sock, now)
                now = time.monotonic()
                wait = min(POLL_INTERVAL, max(0.0, end - now))
                if not closing:
                    wait = min(wait, requests.next_wakeup(now))
                readers = [sock] if closing else [sock, usock]
                # Multiplexagem de I/O: aguardar TCP/UDP ou o próximo prazo, sem polling ocupado.
                ready, _, _ = select.select(readers, [], [], wait)
                # O controlo tem prioridade para evitar entregas após detetar o fecho.
                if sock in ready:
                    for msg in read_control(sock, control_buffer):
                        if isinstance(msg, sc.Bye):
                            remote_closed = True
                            print(f"[{node_id}] {bye_reason(msg)}", flush=True)
                            break
                        requests.acknowledge(msg)
                    if remote_closed:
                        break
                if control_buffer and control_buffer[0] == sc.T_BYE:
                    continue
                if usock not in ready or stop.is_set() or time.monotonic() >= end:
                    continue
                try:
                    data, addr = usock.recvfrom(ec.RECV_BUFSIZE)
                    if addr != data_addr:
                        continue
                    msg = ec.decode(data)
                except ec.DecodeError:
                    continue
                except OSError:
                    break
                if not isinstance(msg, ec.Deliver) or msg.session != ack.session:
                    continue

                expected, holes = tracker.next, tracker.holes
                reply, recorded = receive_delivery(msg, tracker, delivered, log)
                received += recorded
                if tracker.holes > holes:
                    print(f"[{node_id}] buraco: esperava SEQ {expected}, chegou {msg.seq}", flush=True)
                if reply is not None:
                    try:
                        usock.sendto(ec.encode(reply), data_addr)
                    except OSError:
                        pass  # o emissor voltará a tentar
        except sc.ConnectionClosed as exc:
            remote_closed = True
            print(f"[{node_id}] {exc}", flush=True)
        except (SessionError, sc.ProtocolError, OSError) as exc:
            print(f"[{node_id}] {exc}", file=sys.stderr)
            exit_code = 1
        finally:
            if not remote_closed:
                try:
                    sc.send_msg(sock, sc.Bye(sc.BYE_NORMAL))
                except OSError:
                    pass
    print(f"[{node_id}] fim ({received} entregas)", flush=True)
    return exit_code
