"""Testes unitários, fases 1 e 2:  python3 test/verifica.py"""
import os
import random
import socket
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from broker.sessions import SessionStore
from common import reliable
from common.reliable import ReliableSender
from common.seq import SeqTracker
from common.topics import SubscriptionTable
from protocol import eventcast as ec
from protocol import subcontrol as sc

falhas = 0

def check(nome, ok):
    global falhas
    print(("  OK    " if ok else "  FALHA ") + nome)
    falhas += not ok

def lanca(exc, fn, *a):
    try:
        fn(*a)
    except exc:
        return True
    return False

print("[SubControl]")
msgs = [sc.Hello(1, 40001, "pub1"), sc.HelloAck(0, 7311, 5), sc.Register(2, "north/station7/temperature"),
        sc.RegisterAck(0, 3), sc.Subscribe(1, "north/*"), sc.SubAck(0), sc.Bye(0)]
check("ida e volta de todas as mensagens", all(sc.decode(sc.encode(m)[0], sc.encode(m)[3:]) == m for m in msgs))
check("HELLO de pub1 = 11 B", len(sc.encode(msgs[0])) == 11)
a, b = socket.socketpair()
a.sendall(b"".join(sc.encode(m) for m in msgs[:3]))                     # três mensagens coladas
check("mensagens coladas lidas uma a uma", [sc.recv_msg(b) for _ in range(3)] == msgs[:3])
a.sendall(sc.encode(msgs[0])[:5]); a.close()
check("EOF a meio de uma mensagem", lanca(sc.ConnectionClosed, sc.recv_msg, b))
check("tipo desconhecido", lanca(sc.ProtocolError, sc.decode, 0x7F, b""))
check("corpo curto", lanca(sc.ProtocolError, sc.decode, sc.T_HELLO_ACK, b"\x00\x1c"))
check("str8 maior do que o corpo", lanca(sc.ProtocolError, sc.decode, sc.T_REGISTER, b"\x01\x09ab"))

print("[EventCast]")
p = ec.Publish(1, 0, 1, 1, 1, b"23.5")
d = ec.Deliver(2, 0, 1, "north/station7/temperature", 2, b"23.5")
k = ec.Ack(2, 7, 8)
check("ida e volta", ec.decode(ec.encode(p)) == p and ec.decode(ec.encode(d)) == d and ec.decode(ec.encode(k)) == k)
check("PUBLISH = 11 B + conteúdo, ACK = 7 B", len(ec.encode(p)) == 15 and len(ec.encode(k)) == 7)
check("primeiro byte: TYPE e Q2", ec.encode(p)[0] == 0x10 and ec.encode(d)[0] == 0x28 and ec.encode(k)[0] == 0x30)
check("todos os truncamentos do cabeçalho rejeitados",
      all(lanca(ec.DecodeError, ec.decode, ec.encode(p)[:n]) for n in range(11))
      and all(lanca(ec.DecodeError, ec.decode, ec.encode(d)[:n]) for n in range(10 + 26))
      and all(lanca(ec.DecodeError, ec.decode, ec.encode(k)[:n]) for n in range(7)))
check("ACK com bytes a mais rejeitado", lanca(ec.DecodeError, ec.decode, ec.encode(k) + b"\x00"))
check("datagrama vazio e TYPE desconhecido", lanca(ec.DecodeError, ec.decode, b"")
      and lanca(ec.DecodeError, ec.decode, b"\xf0" + bytes(10)))

print("[Estado do broker]")
store = SessionStore()
hello = sc.Hello(sc.ROLE_PUBLISHER, 42001, "pub1")
obj = object()
sess = store.create(hello, "127.0.0.1", obj)
check("cria sessão, não duplica ID", sess is not None and store.create(hello, "127.0.0.1", obj) is None)
check("regista tópico e reutiliza o mesmo ID", store.register(sess, sc.Register(1, "north/station7/temperature")).topic_id == 1
      and store.register(sess, sc.Register(1, "north/station7/temperature")).topic_id == 1)
check("identifica publicador UDP pela sessão/IP/porta/tópico", store.publisher(ec.Publish(sess.sid, 0, 1, 1, 1, b""), ("127.0.0.1", 42001)) is sess
      and store.publisher(ec.Publish(sess.sid, 0, 1, 1, 1, b""), ("127.0.0.2", 42001)) is None)
store.remove(sess)
check("remove sessão e liberta identificação", store.create(hello, "127.0.0.1", obj) is not None)

print("[SEQ esperado]")
t = SeqTracker()
check("0 e 1 por ordem", t.receive(0) and t.receive(1) and t.next == 2)
check("3 antes do 2: buraco, next fica em 2", t.receive(3) and t.next == 2 and t.holes == 1)
check("2 fecha o buraco: next passa a 4", t.receive(2) and t.next == 4)
check("repetido e fora da janela", not t.receive(1) and not t.receive(4 + 1000))
check("has(): já recebido (atrás ou à frente) sim, por receber não",
      t.has(1) and t.has(3) and not t.has(4) and not t.has(4 + 1000))
t = SeqTracker(); t.next = 65535
check("dá a volta a 65535 -> 0", t.receive(65535) and t.next == 0 and t.receive(0))

print("[Subscrições]")
tab = SubscriptionTable()
tab.add(1, "north/*", 1); tab.add(1, "north/station7/*", 2); tab.add(2, "south/*", 1)
tab.add(3, "north/station7/temperature", 1)
m = tab.match("north/station7/temperature")
check("só os interessados", set(m) == {1, 3})
check("filtros sobrepostos: uma só entrada, qos mais forte", m[1] == 2)
check("ninguém interessado", tab.match("east/s1/humidity") == {})
tab.remove_session(1)
check("sessão removida deixa de receber", set(tab.match("north/station7/temperature")) == {3})


class FakeSock:
    """Regista os datagramas 'enviados'; opcionalmente perde-os."""
    def __init__(self, loss=0.0, rng=None):
        self.sent, self.loss, self.rng = [], loss, rng

    def sendto(self, data, addr):
        if not (self.rng and self.rng.random() < self.loss):
            self.sent.append(data)


def mk(seq):
    return lambda s: bytes([s % 256, s >> 8])                


def seqs(sock):
    return [d[0] | d[1] << 8 for d in sock.sent]


print("[Emissor fiável]")
sock = FakeSock()
snd = ReliableSender(sock, ("x", 1), window=4)
for _ in range(10):
    snd.send(mk(0))
check("janela de 4: só 4 seguem, os outros ficam na fila", seqs(sock) == [0, 1, 2, 3] and len(snd.queue) == 6)
snd.on_ack(1, 0)                                               # ACK seletivo do 1; o 0 continua pendente
check("o 0 por confirmar impede a janela de deslizar além de base+4", seqs(sock) == [0, 1, 2, 3] and snd.base == 0)
snd.on_ack(0, 2)                                               # ACK do 0 com NEXT=2: confirma 0 e 1
check("base desliza para 2 e seguem 4 e 5", snd.base == 2 and seqs(sock) == [0, 1, 2, 3, 4, 5])
snd.on_ack(2, 6)                                               # ACK acumulativo: tudo até 5
check("ACK acumulativo confirma vários", snd.base == 6 and 2 not in snd.pending and 5 not in snd.pending)
n = len(sock.sent)
snd.tick(now=reliable.time.monotonic() + 10)                   # tudo o que está pendente expira
check("expirou: retransmite só os pendentes, não a fila", len(sock.sent) - n == len(snd.pending) and snd.retransmissions == len(snd.pending))
check("sem ACK há algum tempo = stalled", snd.stalled_for() >= 0 and not snd.idle())
snd.close()
check("close() descarta fila e pendentes", snd.idle())

sock = FakeSock()
snd = ReliableSender(sock, ("x", 1), window=1)                 # window=1: stop-and-wait
snd.send(mk(0)); snd.send(mk(0))
check("window=1 é stop-and-wait: o 2.º só segue com o ACK do 1.º", seqs(sock) == [0])
snd.on_ack(0, 1)
check("depois do ACK segue o 1", seqs(sock) == [0, 1])

# Simulação: 400 mensagens, 30% de perda nos dois sentidos, receptor igual ao dos processos.
rng = random.Random(7)
sock = FakeSock(0.3, rng)
snd = ReliableSender(sock, ("x", 1))
rx, got, max_span = SeqTracker(), [], 0
reliable.RTO, reliable.RTO_MAX = 0.0, 0.0                      
for _ in range(400):
    snd.send(mk(0))
clock = 0.0
while not snd.idle() and clock < 100000:
    batch, sock.sent = sock.sent, []
    for data in batch:
        seq = data[0] | data[1] << 8
        new = rx.receive(seq)
        if rx.has(seq) and rng.random() >= 0.3:              
            snd.on_ack(seq, rx.next)
        if new:
            got.append(seq)
    if snd.pending:
        max_span = max(max_span, max((s - snd.base) % 65536 for s in snd.pending))
    clock += 1
    snd.tick(now=reliable.time.monotonic() + clock)
check("400 mensagens com 30% de perda: chegam todas", sorted(got) == list(range(400)) and snd.idle())
check("nunca mais de 16 SEQ entre o mais antigo e o mais recente em trânsito", max_span < reliable.SEND_WINDOW)

print()
sys.exit(1 if falhas else 0)