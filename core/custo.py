"""Contabiliza o tráfego entre dois brokers numa captura PCAP de UMA interface.
Ex.: python3 core/custo.py L2.pcap --a 10.0.3.20 --b 10.0.4.20 --minimo-ab 90 --minimo-ba 40
Os mínimos são números de publicações que teriam de atravessar o troço num
encaminhamento seletivo ideal, sem perdas. Não incluem ACK nem controlo TCP.
"""
import argparse
from collections import Counter
from captura import ler_pcap, interpretar


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('pcap')
    p.add_argument('--a', required=True)
    p.add_argument('--b', required=True)
    p.add_argument('--control-port', type=int, default=7310)
    p.add_argument('--data-port-a', type=int, default=7311)
    p.add_argument('--data-port-b', type=int, default=7311)
    p.add_argument('--minimo-ab', type=int)
    p.add_argument('--minimo-ba', type=int)
    a = p.parse_args()
    directions = [(a.a, a.b), (a.b, a.a)]
    stats = {d: Counter() for d in directions}
    ids = {d: set() for d in directions}
    for t, src, dst, proto, flags, sp, dp, data in ler_pcap(a.pcap):
        d = (src, dst)
        if d not in stats:
            continue
        s = stats[d]
        if proto == 'tcp' and a.control_port in (sp, dp):
            s['tcp'] += 1
            if data:
                s['tcp_data'] += 1
                s['tcp_payload'] += len(data)
        elif proto == 'udp' and (sp, dp) == ((a.data_port_a, a.data_port_b) if d == directions[0]
                                           else (a.data_port_b, a.data_port_a)):
            msg = interpretar(data)
            if msg is None:
                s['invalid'] += 1
                continue
            tipo, seq, mid, topic = msg
            s[tipo] += 1
            s['udp_bytes'] += 28 + len(data)
            if tipo == 'DELIVER':
                ids[d].add((topic, mid))
    for d, minimum in zip(directions, (a.minimo_ab, a.minimo_ba)):
        s = stats[d]
        unique = len(ids[d])
        print(f'{d[0]} -> {d[1]}')
        print(f'  DELIVER: {s["DELIVER"]}; publicações distintas: {unique}; cópias adicionais: {s["DELIVER"]-unique}')
        print(f'  ACK EventCast: {s["ACK"]}; outros EventCast: {s["PUBLISH"]}; UDP bytes IPv4: {s["udp_bytes"]}')
        print(f'  TCP: {s["tcp"]} pacotes; {s["tcp_data"]} com payload; {s["tcp_payload"]} bytes de payload TCP (inclui repetições)')
        if minimum is not None:
            print(f'  mínimo de publicações: {minimum}; diferença observada (distintas - mínimo): {unique-minimum}')
    print('Contagens no ponto de captura; perdas antes desse ponto podem ocultar transmissões.')


if __name__ == '__main__':
    main()