# Testes na topologia CORE

A topologia `../trabalho.xml` contém quatro routers em anel e cinco LAN. Os publicadores estão em 10.0.1.0/24, os subscritores em 10.0.2.0/24 e os brokers em 10.0.3.20, 10.0.4.20 e 10.0.5.20. O OSPF dos routers trata do encaminhamento IP; as vizinhanças aplicacionais da fase 4 são b1—b2—b3. Antes de testar, esperar pela convergência e confirmar conectividade com `ping` e `traceroute` entre LANs.

## Cenários e resultados

| Teste | Configuração em `cfg/` | Objetivo | Estado |
|---|---|---|---|
| T1 | `t1_fanout` | Seletividade, fan-out e sobreposição | Concluído |
| T2 | `t2_g2_perda` | G1/G2 com perdas | Concluído |
| T3 | `t3_independencia` | Independência e expulsão | Concluído |
| T4 | `t4_rajada` | 3 publicadores a 500/s cada | Concluído |
| T5 | `t5_brokers` | Comparação flooding/seletivo | Concluído; capturas analisadas no relatório |
| T6 | `t6_dinamico` | Subscrição/cancelamento remoto | Concluído; capturas analisadas no relatório |
| T7 | Adaptar cópia de T5 | Perda entre brokers | Pendente |
| T8 | Adaptar cópia de T3 | Suspensão inferior a `evict_after` | Pendente |
| T9 | Adaptar cópia de T4 | Rajada com perdas | Pendente |
| T10 | Configuração local ou CORE | Contrato de execução | Verificações finais pendentes |

Consultar [resultados e limites da evidência](../doc/validacao_fase4.md). Os nomes T7–T10 são do grupo, não do enunciado. T1–T4 estão concluídos.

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

Para reproduzir T5, usar as duas estratégias com a mesma carga e sem perdas artificiais. A comparação já está documentada no relatório. O flooding de referência é a revisão `106e968`, se disponível no histórico Git; não é uma opção de configuração da versão seletiva. Usar uma cópia/worktree separada para não modificar o trabalho atual. Separar DELIVER distintos, tentativas totais, ACK EventCast, bytes UDP IPv4, pacotes TCP e bytes de payload TCP. Estes últimos podem incluir retransmissões TCP e não são uma contagem de mensagens SubControl. Para comparar bytes totais IP de ambos os planos, medir também os bytes IP dos pacotes TCP na captura; `custo.py` não fornece essa métrica diretamente.

## Testes adicionais — plano, não resultados

- **T7:** aplicar perdas entre brokers (por exemplo em L2 e L3, começando por 5% e aumentando se houver tempo), confirmar tráfego bidirecional e ausência de perdas de identidades esperadas. Para comparar G1/G2 sobre a mesma publicação remota, usar numa cópia da configuração dois subscritores interessados com QoS diferentes e um fluxo QoS 2. Escolher as interfaces segundo o caminho IP efetivo, não apenas a vizinhança lógica. Anotar perdas de dados e ACKs e eventuais expulsões.
- **T8:** suspender um subscritor ativo durante 2–3 s com `evict_after=5`, mantendo o fluxo e os outros subscritores. Usar o grupo de processos correto (`kill -STOP -- -PGID`, depois `kill -CONT -- -PGID`, substituindo PGID pelo grupo isolado confirmado). Comparar os pares `(tópico, MSG_ID)` após recuperação e verificar ausência de expulsão; registar os instantes. Não suspender o grupo da shell interativa.
- **T9:** repetir a carga de T4 numa cópia da configuração, inicialmente com 5% de perdas. Comparar identidades, duplicados por QoS, taxa efetiva, latência observada, retransmissões e eventual `drain` esgotado. Não assumir que os 1500/s de entrada são sustentáveis com perdas.
- **T10:** verificar arranque a partir de outra diretoria, portas alternativas, logs absolutos, `duration`, `drain`, SIGTERM e grupo de processos. A topologia CORE não é necessária para todas estas verificações.

Guardar cada resultado com versão do código, configuração, condições de rede, logs e referência à captura. O `.gitignore` exclui PCAP/PCAPNG. Conservar as capturas originais separadamente para o relatório e a demonstração.
