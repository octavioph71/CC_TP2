"""
Gera as configurações de cada nó para os testes no CORE (endereços da Tabela 2 do enunciado).

    python3 core/gerar.py [--saida core/cfg] [--logdir /tmp/tp2]

Escreve <saida>/<cenario>/<no>.conf. Cada ficheiro é validado pelo mesmo leitor que o sistema usa.
Os cenários e o que provam estão descritos em core/README.md.
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))
from common.config import load_config

BROKER_IP, CONTROL, DATA = "10.0.3.20", 7310, 7311
PUB_IP = {"pub1": "10.0.1.10", "pub2": "10.0.1.11", "pub3": "10.0.1.12"}
SUB_IP = {f"sub{i}": f"10.0.2.{30 + i}" for i in range(1, 7)}
T, H, P = "north/station7/temperature", "north/station7/humidity", "south/station3/pm25"

# nome -> (duração do broker, evict_after, [publicadores], [subscritores], descrição)
CENARIOS = {
    "t1_fanout": dict(
        broker=(40, 5),
        pubs={"pub1": (3, 10, [(T, 2, 60, 20), (H, 1, 40, 10), (P, 2, 30, 10)])},
        subs={"sub1": [(T, 2)], "sub2": [("north/station7/*", 1)], "sub3": [("north/*", 2)],
              "sub4": [("south/*", 1)], "sub5": [("east/*", 2)],
              "sub6": [("north/station7/*", 1), ("north/*", 2), (T, 1)]},
        sub_duration=30),
    "t2_g2_perda": dict(
        broker=(55, 5),
        pubs={"pub1": (3, 25, [(T, 2, 200, 20), (H, 2, 200, 20)])},
        subs={"sub1": [("north/*", 2)], "sub2": [("north/*", 1)]},
        sub_duration=45),
    "t3_independencia": dict(
        broker=(50, 5),
        pubs={"pub1": (3, 10, [(T, 2, 200, 10)])},
        subs={"sub1": [("north/*", 2)], "sub2": [("north/*", 2)], "sub3": [("north/*", 2)]},
        sub_duration=40),
    "t4_rajada": dict(
        broker=(60, 5),
        pubs={"pub1": (3, 30, [("north/station1/temperature", 2, 3000, 500)]),
              "pub2": (3, 30, [("north/station2/temperature", 1, 3000, 500)]),
              "pub3": (3, 30, [(P, 2, 3000, 500)])},
        subs={"sub1": [("north/*", 2)], "sub2": [("south/*", 2), ("north/station1/temperature", 2)],
              "sub3": [("north/station2/*", 1)]},
        sub_duration=50),
}


def escrever(pasta, nome, texto, papel):
    caminho = os.path.join(pasta, nome + ".conf")
    with open(caminho, "w") as f:
        f.write(texto)
    load_config(os.path.abspath(caminho), papel)               # tem de ser válido para o sistema
    return caminho


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--saida", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "cfg"))
    ap.add_argument("--logdir", default="/tmp/tp2", help="diretoria (já existente) dos registos")
    a = ap.parse_args()

    for cen, c in CENARIOS.items():
        pasta = os.path.join(a.saida, cen)
        os.makedirs(pasta, exist_ok=True)
        dur, evict = c["broker"]
        escrever(pasta, "broker1", f"# broker1 em {BROKER_IP}\nbind = {BROKER_IP}\ncontrol_port = {CONTROL}\n"
                 f"data_port = {DATA}\nduration = {dur}\nevict_after = {evict}\n", "broker")
        for nome, (start, drain, fluxos) in c["pubs"].items():
            linhas = "".join(f"publish = {t} qos={q} count={n} rate={r}\n" for t, q, n, r in fluxos)
            escrever(pasta, nome, f"# {nome} em {PUB_IP[nome]}\nbroker_control = {BROKER_IP}:{CONTROL}\n"
                     f"log = {a.logdir}/{nome}.log\nstart_after = {start}\ndrain = {drain}\n{linhas}", "publisher")
        for nome, filtros in c["subs"].items():
            linhas = "".join(f"subscribe = {f} qos={q}\n" for f, q in filtros)
            escrever(pasta, nome, f"# {nome} em {SUB_IP[nome]}\nbroker_control = {BROKER_IP}:{CONTROL}\n"
                     f"log = {a.logdir}/{nome}.log\nduration = {c['sub_duration']}\n{linhas}", "subscriber")
        print(f"{cen}: {len(os.listdir(pasta))} ficheiros em {pasta}")


if __name__ == "__main__":
    main()