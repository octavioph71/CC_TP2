"""Subscritor: sessão SubControl, receção EventCast e registo de entregas."""

import select
import socket
import sys
import time

from common.client import SessionError, open_session
from common.log import EventLog
from common.seq import SeqTracker
from protocol import eventcast as ec
from protocol import subcontrol as sc

POLL_INTERVAL = 0.2


def subscribe(sock, subs):
    """Um SUBSCRIBE por filtro, espera pela resposta de cada um."""
    sock.settimeout(5.0)
    try:
        for sub in subs:
            sc.send_msg(sock, sc.Subscribe(sub.qos, sub.filter))
            ack = sc.recv_msg(sock)
            if not isinstance(ack, sc.SubAck) or ack.status != sc.ST_OK:
                raise SessionError(f"SUBSCRIBE de {sub.filter} recusado: {ack}")
    except (OSError, sc.ConnectionClosed, sc.ProtocolError) as e:
        raise SessionError(f"sem resposta ao SUBSCRIBE: {e}") from None
    sock.settimeout(None)


def read_control(sock, buffer):
    """Lê o TCP sem esperar pelo resto de uma mensagem parcial.

    Depois das subscrições iniciais, a única mensagem prevista é BYE.
    Devolve None enquanto a sessão estiver aberta ou um motivo de fecho.
    """
    chunk = sock.recv(4096)
    if not chunk:
        return "ligação TCP fechada"
    buffer.extend(chunk)
    if len(buffer) < sc.HEADER_SIZE:
        return None
    msg_type = buffer[0]
    length = int.from_bytes(buffer[1:sc.HEADER_SIZE], "big")
    if msg_type != sc.T_BYE or length != 1:
        raise sc.ProtocolError("mensagem inesperada após SUB_ACK")
    if len(buffer) < sc.HEADER_SIZE + length:
        return None
    msg = sc.decode(msg_type, bytes(buffer[sc.HEADER_SIZE:sc.HEADER_SIZE + length]))
    reasons = {sc.BYE_NORMAL: "sessão terminada pelo broker",
               sc.BYE_EVICTED: "expulso pelo broker",
               sc.BYE_ERROR: "erro de protocolo"}
    return reasons.get(msg.reason, f"BYE ({msg.reason})")


def receive_delivery(msg, tracker, delivered, log):
    """Regista antes de confirmar; SEQ e identidade da publicação são distintos.

    Devolve (ACK ou None, número de linhas registadas). O conjunto delivered
    contém apenas publicações G2 e dura toda a execução do subscritor.
    """
    tracker.receive(msg.seq)
    if not tracker.has(msg.seq):
        return None, 0
    key = (msg.topic, msg.msg_id)
    recorded = 0
    if msg.qos == 1 or key not in delivered:
        log.write(msg.topic, msg.msg_id)
        if msg.qos == 2:
            delivered.add(key)
        recorded = 1
    return ec.Ack(msg.session, msg.seq, tracker.next), recorded


def run(node_id, cfg, stop):
    end = time.monotonic() + cfg.duration
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as usock:
        usock.bind(("0.0.0.0", 0))
        try:
            sock, ack = open_session(cfg.broker_control, sc.ROLE_SUBSCRIBER, node_id,
                                     usock.getsockname()[1], stop)
        except SessionError as exc:
            print(f"[{node_id}] {exc}", file=sys.stderr)
            return 1

        with sock:
            try:
                subscribe(sock, cfg.subscribe)
            except SessionError as exc:
                print(f"[{node_id}] {exc}", file=sys.stderr)
                return 1
            return receive_loop(node_id, cfg, stop, end, sock, usock, ack)


def receive_loop(node_id, cfg, stop, end, sock, usock, ack):
    data_addr = (cfg.broker_control.host, ack.data_port)
    print(f"[{node_id}] sessão {ack.session}; dados em {data_addr[0]}:{data_addr[1]}", flush=True)
    tracker = SeqTracker()
    delivered = set()
    control_buffer = bytearray()
    received = 0
    remote_closed = False

    with EventLog(cfg.log, node_id) as log:
        try:
            while not stop.is_set():
                remaining = end - time.monotonic()
                if remaining <= 0:
                    break
                readers = [sock] if control_buffer else [sock, usock]
                ready, _, _ = select.select(readers, [], [], min(POLL_INTERVAL, remaining))
                # O controlo tem prioridade: após SIGCONT podem estar prontos
                # tanto o BYE/EOF como datagramas UDP antigos em fila no SO.
                if sock in ready:
                    try:
                        reason = read_control(sock, control_buffer)
                    except (OSError, sc.ProtocolError) as exc:
                        reason = str(exc)
                    if reason is not None:
                        remote_closed = True
                        print(f"[{node_id}] {reason}", flush=True)
                        break
                if usock not in ready or control_buffer:
                    continue
                if stop.is_set() or time.monotonic() >= end:
                    break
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
        finally:
            if not remote_closed:
                try:
                    sc.send_msg(sock, sc.Bye(sc.BYE_NORMAL))
                except OSError:
                    pass
    print(f"[{node_id}] fim ({received} entregas)", flush=True)
    return 0
