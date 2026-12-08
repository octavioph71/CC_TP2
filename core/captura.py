"""Analisa capturas PCAP clássicas dos testes no CORE.

Uso:
    python3 core/captura.py captura.pcap --broker 10.0.3.20
    python3 core/captura.py captura.pcap --broker 10.0.3.20 --sem-entregas 10.0.2.35

Apresenta a ordem SYN TCP / primeiro UDP, tráfego e retransmissões,
e a seletividade das entregas. Um SYN TCP NÃO prova que HELLO/HELLO_ACK
foram concluídos: confirmar essa troca no Wireshark.

Usa o descodificador real de EventCast, para rejeitar datagramas inválidos.
Aceita PCAP clássico (não PCAPNG) com Ethernet, Linux cooked ou IP puro.
"""

import argparse
import collections
import os
import struct
import sys

# Permite executar 'python3 core/captura.py' a partir de qualquer diretoria.
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))
from protocol.eventcast import Ack, DecodeError, Deliver, Publish, decode


def ler_pcap(caminho):
    """Produz (tempo, IP origem, IP destino, protocolo, flags TCP, portas, payload)."""
    with open(caminho, "rb") as ficheiro:
        dados = ficheiro.read()
    if len(dados) < 24:
        sys.exit("ficheiro PCAP incompleto")
    magic = dados[:4]
    if magic in (b"\xa1\xb2\xc3\xd4", b"\xa1\xb2\x3c\x4d"):
        fim = ">"
    elif magic in (b"\xd4\xc3\xb2\xa1", b"\x4d\x3c\xb2\xa1"):
        fim = "<"
    else:
        sys.exit("formato não suportado: usar PCAP clássico (tcpdump -w), não PCAPNG")
    nano = magic in (b"\xa1\xb2\x3c\x4d", b"\x4d\x3c\xb2\xa1")
    linktype = struct.unpack_from(fim + "I", dados, 20)[0]
    if linktype not in (1, 101, 113, 276):
        sys.exit(f"tipo de ligação {linktype} não suportado")

    pos = 24
    while pos + 16 <= len(dados):
        seg, frac, incl, _ = struct.unpack_from(fim + "IIII", dados, pos)
        pos += 16
        if pos + incl > len(dados):
            break  # registo final truncado
        pacote = dados[pos:pos + incl]
        pos += incl
        t = seg + frac / (1e9 if nano else 1e6)

        if linktype == 1:  # Ethernet, opcionalmente com VLAN
            if len(pacote) < 14:
                continue
            tipo = struct.unpack_from("!H", pacote, 12)[0]
            off = 14
            if tipo == 0x8100:
                if len(pacote) < 18:
                    continue
                tipo = struct.unpack_from("!H", pacote, 16)[0]
                off = 18
            if tipo != 0x0800:
                continue
        elif linktype == 113:  # Linux cooked v1
            if len(pacote) < 16 or struct.unpack_from("!H", pacote, 14)[0] != 0x0800:
                continue
            off = 16
        elif linktype == 276:  # Linux cooked v2
            if len(pacote) < 20 or struct.unpack_from("!H", pacote, 0)[0] != 0x0800:
                continue
            off = 20
        else:  # IP puro
            off = 0

        ip = pacote[off:]
        if len(ip) < 20 or ip[0] >> 4 != 4:
            continue
        ihl = (ip[0] & 15) * 4
        if ihl < 20 or len(ip) < ihl:
            continue
        # Não interpretar fragmentos IPv4 sem remontagem.
        if struct.unpack_from("!H", ip, 6)[0] & 0x3FFF:
            continue
        ip_len = struct.unpack_from("!H", ip, 2)[0]
        if ip_len < ihl:
            continue
        ip = ip[:ip_len]  # remove eventual padding Ethernet
        origem = ".".join(map(str, ip[12:16]))
        destino = ".".join(map(str, ip[16:20]))
        segmento = ip[ihl:]
        if ip[9] == 17 and len(segmento) >= 8:
            porta_o, porta_d, udp_len = struct.unpack_from("!HHH", segmento, 0)
            if udp_len < 8 or udp_len > len(segmento):
                continue
            yield t, origem, destino, "udp", 0, porta_o, porta_d, segmento[8:udp_len]
        elif ip[9] == 6 and len(segmento) >= 20:
            off_tcp = (segmento[12] >> 4) * 4
            if off_tcp < 20 or len(segmento) < off_tcp:
                continue
            porta_o, porta_d = struct.unpack_from("!HH", segmento, 0)
            yield t, origem, destino, "tcp", segmento[13], porta_o, porta_d, segmento[off_tcp:]


def interpretar(payload):
    """Devolve (tipo, seq, msg_id, tópico) ou None, usando o EventCast real."""
    try:
        msg = decode(payload)
    except DecodeError:
        return None
    if isinstance(msg, Ack):
        return "ACK", msg.seq, None, None
    if isinstance(msg, Deliver):
        return "DELIVER", msg.seq, msg.msg_id, msg.topic
    if isinstance(msg, Publish):
        return "PUBLISH", msg.seq, msg.msg_id, None
    return None


def analisar(caminho, broker=None, sem_entregas=()):
    primeiro_syn, primeiro_udp = {}, {}
    fluxos = collections.defaultdict(lambda: {"n": 0, "bytes": 0, "seq": collections.Counter()})
    # destino -> (tópico, msg_id) -> (origem, SESSION, SEQ) -> número de envios
    entregas = collections.defaultdict(lambda: collections.defaultdict(collections.Counter))
    violacoes = collections.Counter()

    for t, origem, destino, proto, flags, porta_o, porta_d, payload in ler_pcap(caminho):
        if proto == "tcp":
            if flags & 0x02 and not flags & 0x10:  # SYN inicial
                if broker is None or destino == broker:
                    primeiro_syn.setdefault(origem, t)
            continue

        if broker and origem != broker and destino != broker:
            continue  # outros UDP capturados na interface
        resultado = interpretar(payload)
        if resultado is None:
            continue
        tipo, seq, msg_id, topico = resultado
        session = struct.unpack_from("!H", payload, 1)[0]  # já validado pelo decode
        f = fluxos[(origem, destino, tipo)]
        f["n"] += 1
        f["bytes"] += len(payload) + 28  # IPv4 sem opções (20) + UDP (8)
        f["seq"][(session, seq, msg_id)] += 1
        for cliente in (origem, destino):
            if cliente != broker:
                primeiro_udp.setdefault(cliente, t)
        if tipo == "DELIVER":
            entregas[destino][(topico, msg_id)][(origem, session, seq)] += 1
            if destino in sem_entregas:
                violacoes[destino] += 1
    return primeiro_syn, primeiro_udp, fluxos, entregas, violacoes


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("pcap")
    ap.add_argument("--broker", help="IP do broker para identificar os clientes")
    ap.add_argument("--sem-entregas", nargs="*", default=[], help="IPs que não devem receber DELIVER")
    a = ap.parse_args()
    syn, udp, fluxos, entregas, viol = analisar(a.pcap, a.broker, set(a.sem_entregas))

    print("1. Primeiro SYN TCP versus primeiro datagrama UDP")
    print("   Nota: SYN anterior ao UDP não prova que HELLO/HELLO_ACK terminaram;")
    print("   verificar as mensagens SubControl no Wireshark.")
    for cliente in sorted(set(syn) | set(udp)):
        if cliente not in syn:
            print(f"   {cliente:<14} sem SYN na captura")
        elif cliente not in udp:
            print(f"   {cliente:<14} só TCP")
        else:
            ordem = "SYN antes do UDP" if syn[cliente] < udp[cliente] else "AVISO: UDP antes do SYN"
            print(f"   {cliente:<14} SYN em t={syn[cliente]:.3f}  1.º UDP em t={udp[cliente]:.3f} -> {ordem}")

    print("\n2. Datagramas por sentido e tipo (bytes incluem 20 B IPv4 + 8 B UDP)")
    print(f"   {'origem -> destino':<32}{'tipo':<9}{'datagr.':>8}{'bytes':>9}{'SEQ dist.':>10}{'repet.':>9}")
    for (o, d, tipo), f in sorted(fluxos.items(), key=lambda item: (item[0][2], item[0])):
        repetidos = sum(n - 1 for n in f["seq"].values())
        print(f"   {o + ' -> ' + d:<32}{tipo:<9}{f['n']:>8}{f['bytes']:>9}{len(f['seq']):>10}{repetidos:>9}")
    print("   Nota: repetição de SEQ em PUBLISH/DELIVER indica retransmissão provável;")
    print("   em ACK indica confirmação repetida, não retransmissão de dados.")

    print("\n3. DELIVER por destino (original vs. retransmissão)")
    for destino in sorted(entregas):
        originais = sum(len(seq_envios) for seq_envios in entregas[destino].values())
        retrans = sum(sum(n - 1 for n in seq_envios.values()) for seq_envios in entregas[destino].values())
        extra = sum(max(0, len(seq_envios) - 1) for seq_envios in entregas[destino].values())
        print(f"   {destino:<14} {len(entregas[destino])} publicações únicas; "
              f"{originais} envios com SEQ distintos; {retrans} retransmissões; "
              f"{extra} possíveis cópias adicionais")
    print("   Mesmo (tópico, MSG_ID, SESSION, SEQ): retransmissão. "
          "SEQ diferente para a mesma publicação: investigar duplicação no broker.")

    if a.sem_entregas:
        print("\n4. Seletividade")
        for destino in a.sem_entregas:
            print(f"   {destino:<14} DELIVER recebidos: {viol[destino]}  -> "
                  f"{'OK' if viol[destino] == 0 else 'FALHA'}")
        sys.exit(1 if any(viol.values()) else 0)


if __name__ == "__main__":
    main()
