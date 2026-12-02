"""
Controlo do número de sequência no recetor (doc/protocolos.md, secção 3).

O recetor de cada troço guarda `next` (o SEQ que espera) e os SEQ que já chegaram à frente
(fora de ordem). SEQ é um u16 que dá a volta, por isso a distância usa módulo 2^16.
"""

MOD = 1 << 16
WINDOW = 32                


class SeqTracker:
    def __init__(self):
        self.next = 0
        self.ahead = set()
        self.holes = 0                                   

    def receive(self, seq):
        """True se `seq` é novo e está dentro da janela; False se é repetido ou está fora dela."""
        gap = (seq - self.next) % MOD
        if gap >= WINDOW or seq in self.ahead:
            return False                                
        if gap > 0:
            if not self.ahead:
                self.holes += 1                          
            self.ahead.add(seq)                        
            return True
        self.next = (self.next + 1) % MOD                
        while self.next in self.ahead:                   
            self.ahead.discard(self.next)
            self.next = (self.next + 1) % MOD
        return True
    def has(self, seq):
        """True se este SEQ já foi recebido: está guardado à frente de `next` ou ficou para trás."""
        return seq in self.ahead or 0 < (self.next - seq) % MOD < MOD // 2