# Diagramas de sequência — dry runs dos protocolos

Exemplos simulados para o relatório, não capturas de tráfego. TCP = SubControl; UDP = EventCast. As setas seguem a ordem causal relevante; threads independentes podem intercalar tráfego de outra forma. Os identificadores e portas efémeras são valores ilustrativos. Os campos são apresentados em decimal, salvo indicação de hexadecimal. Ver [especificação](protocolos.md) para tamanhos, significados e valores de TYPE/LENGTH. Os diagramas Mermaid podem ser visualizados no GitHub e exportados para imagem para inserir no Google Docs.

## Figura 1 — Abertura, registo e primeira publicação (fases 1–2)

T = `north/s1/temp` (13 B UTF-8), F = `north/*` (7 B), payload = `23.5` (4 B). O broker ouve TCP 7310, UDP 7311; pub usa UDP 40001, sub UDP 40002. O subscritor abre primeiro a sessão. O SYN/ACK TCP não é o HELLO_ACK aplicacional. Cada entrega é aceite na fila antes do ACK a montante; o broker não espera pelo ACK final.

```mermaid
sequenceDiagram
    participant P as pub1
    participant B as broker1
    participant S as sub1
    S->>B: TCP SYN
    B->>S: TCP SYN-ACK
    S->>B: TCP ACK
    S->>B: HELLO(ROLE=2, UDP_PORT=40002, ID=sub1)
    B->>S: HELLO_ACK(STATUS=0, DATA_PORT=7311, SESSION=1)
    S->>B: SUBSCRIBE(QOS=1, FILTER=north/*)
    B->>S: SUB_ACK(STATUS=0)
    P->>B: TCP SYN
    B->>P: TCP SYN-ACK
    P->>B: TCP ACK
    P->>B: HELLO(ROLE=1, UDP_PORT=40001, ID=pub1)
    B->>P: HELLO_ACK(STATUS=0, DATA_PORT=7311, SESSION=2)
    P->>B: REGISTER(QOS=1, TOPIC=T)
    B->>P: REGISTER_ACK(STATUS=0, TOPIC_ID=1)
    Note over P: start_after cumprido
    P->>B: UDP PUBLISH(0x10, SESSION=2, SEQ=0, MSG_ID=1, TOPIC_ID=1, 23.5)
    B->>S: UDP DELIVER(0x20, SESSION=1, SEQ=0, MSG_ID=1, TOP_LEN=13, T, 23.5)
    B->>P: UDP ACK(0x30, SESSION=2, SEQ=0, NEXT=1)
    Note over S: Regista T,1 e flush
    S->>B: UDP ACK(0x30, SESSION=1, SEQ=0, NEXT=1)
    P->>B: BYE(REASON=0), após drain/ACKs
```

Exemplo de bytes do PUBLISH: `10 00 02 00 00 00 00 00 01 00 01 32 33 2e 35` (15 B). DELIVER: 10 + 13 + 4 = 27 B. HELLO de pub1: TYPE=1, LENGTH=8, total 11 B. HELLO_ACK: TYPE=2, LENGTH=5, total 8 B. REGISTER: TYPE=3, LENGTH=15, total 18 B. SUBSCRIBE: TYPE=5, LENGTH=9, total 12 B.

## Figura 2 — Selective Repeat: perda de um PUBLISH (fase 2)

Sessões da figura 1 abertas; T, payload e TOPIC_ID=1 constantes; todos os dados G1. Os pares nas mensagens abaixo são explicitados como SESSION, SEQ, MSG_ID ou SESSION, SEQ, NEXT. O broker recebe fora de ordem e não exige ordenação das entregas.

```mermaid
sequenceDiagram
    participant P as pub1
    participant B as broker1
    participant S as sub1
    P->>B: PUBLISH(2, 0, 1)
    B->>S: DELIVER(1, 0, 1)
    B->>P: ACK(2, 0, 1)
    S->>B: ACK(1, 0, 1)
    P-xB: PUBLISH(2, 1, 2) perdido
    P->>B: PUBLISH(2, 2, 3)
    Note over B: next=1, ahead={2}
    B->>S: DELIVER(1, 1, 3)
    B->>P: ACK(2, 2, 1)
    S->>B: ACK(1, 1, 2)
    Note over P: RTO de SEQ=1 expira (~200 ms + tick)
    P->>B: PUBLISH(2, 1, 2) retransmitido
    Note over B: next=3, ahead vazio
    B->>S: DELIVER(1, 2, 2)
    B->>P: ACK(2, 1, 3)
    S->>B: ACK(1, 2, 3)
```

`ACK(2,2,1)` = `30 00 02 00 02 00 01`. Confirma a sequência 2 seletivamente; NEXT=1 confirma cumulativamente apenas as anteriores a 1. Só SEQ=1 precisa de retransmissão. O receptor final regista MSG_ID 1, 3, 2. A ordem é admissível em G1 e G2.

## Figura 3 — Perda de ACK e diferença G1/G2 (fase 3)

Um fluxo QOS=2 de T tem MSG_ID=17 e payload `23.5`. Dois subscritores com F, um QOS=1 (SESSION=1), outro QOS=2 (SESSION=2); pub SESSION=3, TOPIC_ID=1, SEQ=16 (16 publicações anteriores confirmadas, nenhuma entrega prévia nestes dois subscritores). As duas entregas têm janelas independentes. Em cada ramo perde-se o primeiro ACK; nenhum novo PUBLISH é necessário.

```mermaid
sequenceDiagram
    participant P as pub1
    participant B as broker1
    participant S1 as sub1 G1
    participant S2 as sub2 G2
    P->>B: PUBLISH(0x18, sess=3, seq=16, mid=17, tid=1, 23.5)
    B->>S1: DELIVER(0x20, sess=1, seq=0, mid=17, len=13, T, 23.5)
    B->>S2: DELIVER(0x28, sess=2, seq=0, mid=17, len=13, T, 23.5)
    B->>P: ACK(3, 16, 17)
    Note over S1: Regista T,17
    Note over S2: Regista T,17 e guarda identidade
    S1-xB: ACK(1, 0, 1) perdido
    S2-xB: ACK(2, 0, 1) perdido
    Note over B: RTO dos dois SEQ=0 expira
    B->>S1: DELIVER(0x20, sess=1, seq=0, mid=17, len=13, T, 23.5)
    B->>S2: DELIVER(0x28, sess=2, seq=0, mid=17, len=13, T, 23.5)
    Note over S1: Regista T,17 novamente
    Note over S2: Identidade já registada, não escreve
    S1->>B: ACK(1, 0, 1)
    S2->>B: ACK(2, 0, 1)
```

Resultado: duas linhas G1 e uma G2; retransmissões em ambos. O ACK EventCast não tem campo QoS e o seu primeiro byte é 0x30. G2 deduplica pelo par `(T,17)`, não pelo SEQ; uma nova sequência com a mesma identidade G2 também não produz nova linha.

## Figura 4 — Expulsão sem bloquear outros subscritores (fase 2–3)

Um subscritor S1 (SESSION=1, G2) fica suspenso; S2 (SESSION=2, G2) continua ativo. `evict_after=5 s`. T e payload como anteriormente, pub SESSION=3, TOPIC_ID=1. O prazo conta desde o início dos pendentes/último ACK que fez progredir o emissor, não necessariamente desde o SIGSTOP.

```mermaid
sequenceDiagram
    participant P as pub1
    participant B as broker1
    participant S1 as sub1 suspenso
    participant S2 as sub2 ativo
    Note over S1: SIGSTOP antes de nova entrega
    P->>B: PUBLISH(0x18, sess=3, seq=0, mid=1, tid=1, 23.5)
    B->>S1: DELIVER(0x28, sess=1, seq=0, mid=1, len=13, T, 23.5)
    B->>S2: DELIVER(0x28, sess=2, seq=0, mid=1, len=13, T, 23.5)
    B->>P: ACK(3, 0, 1)
    S2->>B: ACK(2, 0, 1)
    Note over B,S1: Nenhum progresso, retransmite SEQ=0 a ~200 ms e depois ~400 ms
    P->>B: PUBLISH(0x18, sess=3, seq=1, mid=2, tid=1, 23.5)
    B->>S2: DELIVER(0x28, sess=2, seq=1, mid=2, len=13, T, 23.5)
    B->>P: ACK(3, 1, 2)
    S2->>B: ACK(2, 1, 2)
    Note over B: Após 5 s sem progresso em S1, fecha emissor e retira sessão/filtros
    B->>S1: TCP BYE(REASON=1), encerra TCP
    Note over S1: SIGCONT, deteta BYE/EOF e termina
    P->>B: PUBLISH(0x18, sess=3, seq=2, mid=3, tid=1, 23.5)
    B->>S2: DELIVER(0x28, sess=2, seq=2, mid=3, len=13, T, 23.5)
    B->>P: ACK(3, 2, 3)
    S2->>B: ACK(2, 2, 3)
```

O DELIVER de MSG_ID=2 para S1 e as retransmissões intermédias foram omitidos para legibilidade: ainda podem ser enviados antes da expulsão. Após a expulsão, não se selecionam novas entregas para S1. Se este retomar antes do prazo e os ACKs fizerem progresso, a sessão permanece ativa (cenário T8). BYE: `09 00 01 01`.

## Figura 5 — Sessões entre brokers e propagação de interesses (fase 4)

IPs dos brokers 10.0.3.20, 10.0.4.20, 10.0.5.20; TCP=7310, UDP=7311. A ordem dos endpoints determina que b1 inicia para b2 e b2 para b3. SESSION=1 em ambas as ligações neste exemplo (identidade local a cada vizinhança, distingue-se pelo endpoint UDP). Cada sentido tem SEQ independente. Sub usa UDP 40003 e sessão local 1 no b3. Admitimos que não existem outros interesses; os anúncios de completude iniciais são representados em regime convergido, omitindo transições intermédias de COMPLETE=0 e barreiras que não existem sem pedidos de clientes.

```mermaid
sequenceDiagram
    participant B1 as broker1
    participant B2 as broker2
    participant B3 as broker3
    participant S as sub3
    B1->>B2: HELLO(ROLE=3, UDP=7311, CONTROL=7310, ID=broker1)
    B2->>B1: HELLO_ACK(0, DATA_PORT=7311, SESSION=1)
    B2->>B3: HELLO(ROLE=3, UDP=7311, CONTROL=7310, ID=broker2)
    B3->>B2: HELLO_ACK(0, DATA_PORT=7311, SESSION=1)
    B1->>B2: INTEREST_STATE(COMPLETE=1)
    B3->>B2: INTEREST_STATE(COMPLETE=1)
    B2->>B1: INTEREST_STATE(COMPLETE=1)
    B2->>B3: INTEREST_STATE(COMPLETE=1)
    S->>B3: HELLO(ROLE=2, UDP=40003, ID=sub3)
    B3->>S: HELLO_ACK(0, DATA_PORT=7311, SESSION=1)
    S->>B3: SUBSCRIBE(QOS=2, FILTER=north/*)
    B3->>B2: INTEREST_UPDATE(ACTIVE=1, FILTER=north/*)
    B3->>B2: ROUTE_BARRIER(TOKEN=1)
    B2->>B1: INTEREST_UPDATE(ACTIVE=1, FILTER=north/*)
    B2->>B1: ROUTE_BARRIER(TOKEN=1)
    Note over B1: Guarda filtro via b2, sem o devolver
    B1->>B2: ROUTE_ACK(TOKEN=1)
    B2->>B3: ROUTE_ACK(TOKEN=1)
    B3->>S: SUB_ACK(STATUS=0)
```

TCP three-way handshake precede cada HELLO (omitido nesta figura, ver figura 1). O token é local à ligação/sentido e pode coincidir em troços diferentes. `INTEREST_UPDATE(1,north/*)` tem TYPE=0x10, LENGTH=9, total 12 B; `INTEREST_STATE(1)` tem TYPE=0x11, LENGTH=1, total 4 B; barreira e ACK têm TYPE=0x12/0x13, LENGTH=4, total 7 B. O ACK de sucesso da subscrição só ocorre após confirmação dos ramos ligados.

## Figura 6 — Entrega remota, cancelamento e não encaminhamento (fase 4)

Continuação da figura 5. Pub ligado ao b1, SESSION local=1 (espaço de clientes separado), TOPIC_ID=1 registado para T em QoS2. As 16 publicações anteriores do publicador foram confirmadas (next=16); para evidenciar a independência, suponha que já existiram outras transmissões confirmadas nos troços b1→b2 e b2→b3, ficando `next`=5 e 9, respetivamente. No troço b3→sub3 ainda não houve entregas (next=0). A primeira publicação ilustrada tem MSG_ID=17, payload `23.5`. Sem outros filtros interessados.

```mermaid
sequenceDiagram
    participant P as pub1
    participant B1 as broker1
    participant B2 as broker2
    participant B3 as broker3
    participant S as sub3
    P->>B1: PUBLISH(0x18, sess=1, seq=16, mid=17, tid=1, 23.5)
    B1->>B2: DELIVER(0x28, sess=1, seq=5, mid=17, len=13, T, 23.5)
    B1->>P: ACK(1, 16, 17)
    B2->>B3: DELIVER(0x28, sess=1, seq=9, mid=17, len=13, T, 23.5)
    B2->>B1: ACK(1, 5, 6)
    B3->>S: DELIVER(0x28, sess=1, seq=0, mid=17, len=13, T, 23.5)
    B3->>B2: ACK(1, 9, 10)
    S->>B3: ACK(1, 0, 1)
    S->>B3: UNSUBSCRIBE(FILTER=north/*)
    B3->>B2: INTEREST_UPDATE(ACTIVE=0, FILTER=north/*)
    B3->>B2: ROUTE_BARRIER(TOKEN=2)
    B2->>B1: INTEREST_UPDATE(ACTIVE=0, FILTER=north/*)
    B2->>B1: ROUTE_BARRIER(TOKEN=2)
    B1->>B2: ROUTE_ACK(TOKEN=2)
    B2->>B3: ROUTE_ACK(TOKEN=2)
    B3->>S: UNSUB_ACK(STATUS=0)
    P->>B1: PUBLISH(0x18, sess=1, seq=17, mid=18, tid=1, 23.5)
    B1->>P: ACK(1, 17, 18)
    Note over B1,B3: Sem interesse remoto, não envia DELIVER de mid=18
```

A propriedade relevante é o MSG_ID inalterado e a sequência local por troço. O cancelamento não elimina entregas já selecionadas/pendentes; nesta figura todos os ACKs chegaram antes do cancelamento. Não se anuncia o filtro de volta ao vizinho de origem (Split Horizon). A retirada só é propagada quando não resta outro interesse equivalente.
