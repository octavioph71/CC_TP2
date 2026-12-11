"""
Emissor fiável sobre UDP: janela deslizante 

Usado em cada troço fiável: publicador -> broker, broker -> subscritor e entre brokers.
Cada SEQ enviado fica pendente até ser confirmado; se o prazo expirar, retransmite-se
só esse datagrama (não os que vieram a seguir).

A janela conta-se a partir do SEQ mais antigo por confirmar (`base`), e não pelo número de pendentes
Com window=1 isto é um stop-and-wait.
"""

import threading
import time
from collections import deque

MOD = 1 << 16
SEND_WINDOW = 16        
RTO = 0.2               # segundos até à 1.ª retransmissão; dobra a cada tentativa
RTO_MAX = 0.4           # teto


class ReliableSender:
    def __init__(self, sock, addr, window=SEND_WINDOW):
        self.sock, self.addr, self.window = sock, addr, window
        self.lock = threading.Lock()
        # base delimita a janela; next_seq inclui também as mensagens ainda em fila.
        self.next_seq = 0               
        self.base = 0                   
        self.queue = deque()            #(seq, bytes) à espera de lugar na janela
        self.pending = {}               #seq -> [bytes, instante da próxima retransmissão, tentativas]
        self.progress = time.monotonic()
        self.closed = False
        self.transmissions = 0          #inclui retransmissões
        self.retransmissions = 0

    def send(self, build):
        with self.lock:
            if self.closed:
                return
            if not self.pending and not self.queue:
                self.progress = time.monotonic()       
            # O SEQ é atribuído ao enfileirar e mantém-se em todas as retransmissões.
            seq = self.next_seq
            packet = build(seq)
            self.next_seq = (seq + 1) % MOD
            self.queue.append((seq, packet))
            self._fill()

    def on_ack(self, seq, nxt):
        """Aceita ACKs da janela já enviada; ignora cumulativos antigos.

        A primeira sequência em fila (ou next_seq) é o limite exclusivo do que
        já foi enviado. Um ACK não pode confirmar dados ainda por transmitir.
        """
        with self.lock:
            if self.closed or not self.pending:
                return
            # Distâncias modulares: da base 65534 até 0 há duas posições.
            # A fila pode conter SEQ atribuídos mas ainda não transmitidos.
            limit = self.queue[0][0] if self.queue else self.next_seq
            sent_span = (limit - self.base) % MOD
            seq_offset = (seq - self.base) % MOD
            next_offset = (nxt - self.base) % MOD
            if seq_offset >= sent_span or seq == nxt:
                return
            # NEXT pode ter ficado atrás da base num ACK atrasado. Nesse caso
            # só se aproveita a confirmação seletiva, nunca a acumulativa.
            if sent_span < next_offset <= MOD // 2:
                return
            cumulative = next_offset if next_offset <= sent_span else 0
            # SEQ confirma uma transmissão; NEXT confirma cumulativamente as anteriores.
            # Só removemos entradas que já foram transmitidas.
            done = [s for s in self.pending
                    if s == seq or (s - self.base) % MOD < cumulative]
            for s in done:
                del self.pending[s]
            if done:
                self.progress = time.monotonic()
            # ACKs fora de ordem libertam pendentes, mas a janela só desliza
            # quando desaparece a lacuna na extremidade esquerda.
            while self.base != limit and self.base not in self.pending:
                self.base = (self.base + 1) % MOD
            self._fill()

    def tick(self, now=None):
        now = time.monotonic() if now is None else now
        with self.lock:
            # Cada datagrama tem o seu prazo: Selective Repeat, não Go-Back-N.
            for entry in self.pending.values():
                if now >= entry[1]:
                    entry[2] += 1
                    entry[1] = now + min(RTO * 2 ** entry[2], RTO_MAX)
                    self.retransmissions += 1
                    self._transmit(entry[0])

    def idle(self):
        with self.lock:
            return not self.pending and not self.queue

    def stalled_for(self):
        with self.lock:
            if not self.pending and not self.queue:
                return 0.0
            return time.monotonic() - self.progress

    def close_if_stalled(self, timeout):
        """Verifica o prazo e fecha atomicamente face ao processamento de ACKs."""
        with self.lock:
            if self.closed or not (self.pending or self.queue):
                return False
            if time.monotonic() - self.progress < timeout:
                return False
            self._close_locked()
            return True

    def close(self):
        """Descarta o que estava em fila e pendente (subscritor expulso)."""
        with self.lock:
            self._close_locked()

    def _close_locked(self):
        self.closed = True
        self.queue.clear()
        self.pending.clear()

    def _fill(self):
        """Envia da fila enquanto o SEQ couber na janela. Requer o lock."""
        while self.queue and (self.queue[0][0] - self.base) % MOD < self.window:
            seq, packet = self.queue.popleft()
            # Guardamos os bytes originais: retransmitir não cria outro MSG_ID ou SEQ.
            self.pending[seq] = [packet, time.monotonic() + RTO, 0]
            self._transmit(packet)

    def _transmit(self, packet):
        self.transmissions += 1
        try:
            self.sock.sendto(packet, self.addr)
        except OSError:
            pass
