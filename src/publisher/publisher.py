"""
Publicador: abre a sessão TCP, regista os fluxos, espera start_after e publica por UDP à cadência
pedida, escrevendo uma linha no registo por publicação. As publicações vão por um ReliableSender
(ACK e retransmissão); no fim, continua a retransmitir até tudo ser confirmado ou acabar o `drain`.
"""

import random
import socket
import sys
import threading
import time

from common.client import SessionError, open_session
from common.log import EventLog
from common.reliable import ReliableSender
from protocol import eventcast as ec
from protocol import subcontrol as sc

TICK = 0.05
REGISTER_TIMEOUT = 5.0


def register(sock, flows):
    """Um REGISTER por fluxo. Devolve [TOPIC_ID], na ordem dos fluxos."""
    ids = []
    for f in flows:
        try:
            deadline = time.monotonic() + REGISTER_TIMEOUT
            sock.settimeout(REGISTER_TIMEOUT)
            sc.send_msg(sock, sc.Register(f.qos, f.topic))
            ack = sc.recv_msg(sock, deadline=deadline)
        except (OSError, sc.ConnectionClosed, sc.ProtocolError) as e:
            raise SessionError(f"sem resposta ao REGISTER de {f.topic}: {e}") from None
        if not isinstance(ack, sc.RegisterAck) or ack.status != sc.ST_OK:
            raise SessionError(f"REGISTER de {f.topic} recusado: {ack}")
        ids.append(ack.topic_id)
    sock.settimeout(None)
    return ids


def ack_loop(usock, sender, session, data_addr, done):
    """Recebe os ACK do broker e, a cada TICK, deixa o emissor retransmitir o que expirou."""
    usock.settimeout(TICK)
    while not done.is_set():
        try:
            data, addr = usock.recvfrom(ec.RECV_BUFSIZE)
            msg = ec.decode(data)
            if isinstance(msg, ec.Ack) and msg.session == session and addr == data_addr:
                sender.on_ack(msg.seq, msg.next)
        except (socket.timeout, ec.DecodeError):
            pass
        except OSError:
            return
        sender.tick()


def run(node_id, cfg, stop):
    usock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    usock.bind(("0.0.0.0", 0))
    sock = None
    try:
        sock, ack = open_session(cfg.broker_control, sc.ROLE_PUBLISHER, node_id,
                                 usock.getsockname()[1], stop)
        session_started = time.monotonic()
        topic_ids = register(sock, cfg.publish)
    except SessionError as e:
        print(f"[{node_id}] {e}", file=sys.stderr)
        if sock is not None:
            sock.close()
        usock.close()
        return 1

    broker_ip = cfg.broker_control.host
    data_addr = (broker_ip, ack.data_port)                     
    print(f"[{node_id}] sessão {ack.session}; dados em {data_addr[0]}:{data_addr[1]}", flush=True)

    # A thread auxiliar trata ACKs e retransmissões sem bloquear a produção de leituras.
    sender = ReliableSender(usock, data_addr)
    done = threading.Event()
    helper = threading.Thread(target=ack_loop, args=(usock, sender, ack.session, data_addr, done), daemon=True)
    helper.start()

    # Todas as publicações, ordenadas pelo instante devido 
    # Se o registo ultrapassar o instante previsto, começa assim que possível,
    # sem uma rajada artificial de publicações que já estariam atrasadas.
    start = max(session_started + cfg.start_after, time.monotonic())
    events = sorted((start + n / f.rate, i)
                    for i, f in enumerate(cfg.publish) for n in range(f.count))

    log = EventLog(cfg.log, node_id)
    rng = random.Random(node_id)
    published = 0
    try:
        for due, i in events:
            if stop.wait(max(0.0, due - time.monotonic())):
                break
            # MSG_ID identifica uma publicação, mesmo com vários fluxos do mesmo tópico.
            msg_id = published + 1
            f = cfg.publish[i]
            payload = f"{rng.uniform(10, 40):.1f}".encode()
            # O log conta publicações originais; retransmissões usam os bytes já guardados.
            sender.send(lambda seq: ec.encode(ec.Publish(ack.session, seq, msg_id, topic_ids[i], f.qos, payload)))
            log.write(f.topic, msg_id)
            published += 1

        # drain é o limite de espera pelas confirmações, não uma pausa obrigatória.
        deadline = time.monotonic() + cfg.drain            
        while not sender.idle() and time.monotonic() < deadline and not stop.wait(TICK):
            pass
    finally:
        done.set()
        helper.join(timeout=1)
        try:
            sc.send_msg(sock, sc.Bye(sc.BYE_NORMAL))
        except OSError:
            pass
        sock.close()
        usock.close()
        log.close()
    print(f"[{node_id}] fim ({published} publicações, {sender.retransmissions} retransmissões, "
          f"{'tudo confirmado' if sender.idle() else 'com pendentes'})", flush=True)
    return 0
