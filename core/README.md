# Testes na topologia CORE

A topologia `../trabalho.xml` contém quatro routers em anel e cinco LAN. Os publicadores estão em 10.0.1.0/24, os subscritores em 10.0.2.0/24 e os brokers em 10.0.3.20, 10.0.4.20 e 10.0.5.20. O OSPF dos routers trata do encaminhamento IP; as vizinhanças aplicacionais da fase 4 são b1—b2—b3. Antes de testar, esperar pela convergência e confirmar conectividade com `ping` e `traceroute` entre LANs.

## Configurações disponíveis

| Configuração em `cfg/` | Finalidade |
|---|---|
| `t1_fanout` | Seletividade, fan-out e sobreposição de filtros |
| `t2_g2_perda` | Fiabilidade e garantias G1/G2 com perdas |
| `t3_independencia` | Independência das entregas e expulsão |
| `t4_rajada` | Rajada de publicações |
| `t5_brokers` | Comparação de estratégias de encaminhamento |
| `t6_dinamico` | Subscrição e cancelamento remotos |

As configurações definem os processos, os fluxos e os filtros de cada cenário. A perda e o atraso da rede são configurados no CORE, independentemente destes ficheiros.

## Preparação e lançamento

1. Abrir a topologia no CORE, arrancar a rede e confirmar conectividade. Disponibilizar o repositório nos nós (caminho absoluto acessível em cada nó).
2. Criar `/tmp/tp2` nos nós e guardar/retirar os logs anteriores antes de lançar outro teste. Se a diretoria for partilhada, evitar dois testes em simultâneo com os mesmos IDs.
3. Configurar a perda ou atraso pretendido e iniciar a captura antes dos processos. Registar o sentido, ligação, parâmetros efetivos e instantes de alteração; não inferir a percentagem de perda apenas pelos logs.
4. Arrancar os brokers do cenário, confirmar as sessões peer quando existirem, lançar os subscritores e os publicadores com o `start_after` previsto. Para T6, anotar os instantes de lançamento do subscritor e do publicador: `at` e `start_after` têm origens temporais diferentes.
5. Aguardar o fim dos fluxos e o `drain` e recolher registos, diagnóstico do broker e capturas. Deixar os processos terminar naturalmente ou usar SIGTERM para terminar ordenadamente; não usar SIGKILL como forma normal de terminar.

Exemplo T5 (cada linha no terminal do nó correspondente; ajustar `ROOT` ao caminho do projeto):

```sh
ROOT=/caminho/absoluto/CC_TP2
CFG="$ROOT/core/cfg/t5_brokers"
mkdir -p /tmp/tp2
# broker1 (repetir nos outros brokers com o ID e ficheiro correspondentes)
"$ROOT/run.sh" broker --id broker1 --config "$CFG/broker1.conf"
# sub1 (idem para sub2–sub4 nos respetivos nós)
"$ROOT/run.sh" subscriber --id sub1 --config "$CFG/sub1.conf"
# pub1 (idem para pub2)
"$ROOT/run.sh" publisher --id pub1 --config "$CFG/pub1.conf"
```

O gerador reproduz T1–T6. Para não substituir as configurações versionadas por acidente:

```sh
python3 core/gerar.py --saida /tmp/tp2-cfg --logdir /tmp/tp2
```

## Capturas e análise

Usar uma interface por ligação e por ficheiro para não contar a mesma transmissão duas vezes. Guardar PCAP clássico (não PCAPNG) para os scripts Python. Por exemplo, no nó/interface selecionados, se `tcpdump` estiver disponível:

```sh
tcpdump -i INTERFACE -s 0 -w /tmp/t5-L2.pcap
```

Substituir `INTERFACE` pela interface real. No Wireshark, filtros exemplificativos para as portas destas configurações: `tcp.port == 7310` e `udp.port == 7311`. O TCP necessita de reconstituição da stream para descodificar TYPE/LENGTH; um segmento pode conter várias mensagens ou só parte de uma. Confirmar HELLO_ACK antes do primeiro EventCast do cliente, não apenas SYN antes de UDP. Mostrar os campos SEQ/NEXT, retransmissão e ausência de entregas a destinos sem filtro.

```sh
python3 core/captura.py /tmp/t1-L1.pcap --broker 10.0.3.20 --sem-entregas 10.0.2.35
python3 core/custo.py /tmp/t5-L2.pcap --a 10.0.3.20 --b 10.0.4.20 --minimo-ab 90 --minimo-ba 40
python3 core/custo.py /tmp/t5-L3.pcap --a 10.0.4.20 --b 10.0.5.20 --minimo-ab 60 --minimo-ba 40
```

Para reproduzir T5, usar as duas estratégias com a mesma carga e sem perdas artificiais. O flooding de referência é a revisão `106e968`, se disponível no histórico Git; não é uma opção de configuração da versão seletiva. Usar uma cópia/worktree separada para não modificar o trabalho atual. Separar DELIVER distintos, tentativas totais, ACK EventCast, bytes UDP IPv4, pacotes TCP e bytes de payload TCP. Estes últimos podem incluir retransmissões TCP e não são uma contagem de mensagens SubControl. Para comparar bytes totais IP de ambos os planos, medir também os bytes IP dos pacotes TCP na captura; `custo.py` não fornece essa métrica diretamente.

Os registos disponíveis encontram-se em `resultados/`. As condições experimentais e os resultados são apresentados no relatório.
