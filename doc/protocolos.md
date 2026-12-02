# Especificação dos protocolos - fases 1 e 2

SubControl (TCP, controlo) e EventCast (UDP, dados). Todos os campos são inteiros sem sinal em
*network byte order* (big-endian), construídos e lidos byte a byte com `struct`. A fase 1 é a sessão e a
entrega; a fase 2 acrescenta a fiabilidade sobre o UDP (secção 5). As fases 3 e 4 acrescentam mensagens
a estas; os bits e tipos reservados estão indicados.

## 1. SubControl — sobre TCP
O TCP é uma stream de bytes, por isso cada mensagem leva um cabeçalho de 3 bytes e é lida em dois
passos: `recv_exact(3)` e depois `recv_exact(LENGTH)`.

```
+------+-----------+------------------+
| TYPE |  LENGTH   | corpo (LENGTH B) |      TYPE u8 · LENGTH u16
+------+-----------+------------------+
```

| TYPE | Mensagem | Sentido | Corpo |
|---|---|---|---|
| `0x01` | `HELLO` | cliente → broker | `ROLE u8` · `UDP_PORT u16` · `ID str8` |
| `0x02` | `HELLO_ACK` | broker → cliente | `STATUS u8` · `DATA_PORT u16` · `SESSION u16` |
| `0x03` | `REGISTER` | pub → broker | `QOS u8` · `TOPIC str8` |
| `0x04` | `REGISTER_ACK` | broker → pub | `STATUS u8` · `TOPIC_ID u16` |
| `0x05` | `SUBSCRIBE` | sub → broker | `QOS u8` · `FILTER str8` |
| `0x06` | `SUB_ACK` | broker → sub | `STATUS u8` |
| `0x09` | `BYE` | qualquer | `REASON u8` (0 normal · 1 expulso por `evict_after` · 2 erro de protocolo) |

`str8` = comprimento `u8` + bytes UTF-8. `ROLE`: 1 publicador, 2 subscritor.
`STATUS`: 0 ok  · 2 id em uso · 3 qos inválido · 4 tópico/filtro inválido · 5 tópico já pertence a outro
publicador (o 1 fica livre). Reservados: `0x07`/`0x08` (UNSUBSCRIBE, fase 4), `0x10–0x1F` (brokers).

**Quem fala com o broker.** O `HELLO` traz o `--id` e a porta UDP do cliente. O broker responde com
um `SESSION` de 2 B único, e é esse número que o cliente põe em cada datagrama UDP: um datagrama
sem `SESSION` conhecido, ou vindo de um IP diferente do da sessão, é descartado. O `HELLO_ACK` traz
também a `DATA_PORT` (os clientes só conhecem a porta de controlo).

**Troca de abertura.** O cliente só envia UDP depois do `HELLO_ACK`:

```
cliente                                  broker
   |--- TCP SYN / SYN-ACK / ACK ---------->|
   |--- HELLO(role, udp_port, "pub1") ---->|   cria a sessão
   |<-- HELLO_ACK(0, data_port, session) --|
   |--- REGISTER / SUBSCRIBE ------------->|   (um por chave publish / subscribe)
   |<-- REGISTER_ACK(topic_id) / SUB_ACK --|
```

**Robustez** (o que pode correr mal): o cliente repete o `connect` a cada 200 ms até 10 s (o broker
pode ainda não ter arrancado) e desiste se o `HELLO` não tiver resposta em 5 s; o broker larga quem
abre o TCP e não envia `HELLO` em 5 s; tipo desconhecido, corpo com tamanho errado, `UTF-8`
inválido ou um pedido que o papel não pode fazer → `BYE(2)` e fecha-se a ligação; EOF a meio de
uma mensagem → sessão terminada; `HELLO` com papel desconhecido, porta 0 ou id vazio → `BYE(2)`;
id repetido → `HELLO_ACK(2)`.

## 2. EventCast — sobre UDP

Primeiro byte comum (o tipo e a garantia partilham um byte, para poupar bytes):

```
 bit  7  6  5  4   3    2  1  0
     +-----------+----+---------+
     |   TYPE    | Q2 | (0 0 0) |     Q2 = 0 → qos 1 (G1) · Q2 = 1 → qos 2 (G2) · bits 2–0 reservados
     +-----------+----+---------+
```

`TYPE`: `0x1` PUBLISH · `0x2` DELIVER · `0x3` ACK.

**PUBLISH** (publicador → broker), cabeçalho de **11 B**:

| Campo | B | Significado |
|---|---|---|
| 1.º byte | 1 | `TYPE=1`, `Q2` |
| `SESSION` | 2 | sessão do publicador (identifica quem fala) |
| `SEQ` | 2 | nº de sequência deste troço; começa em 0 e dá a volta (módulo 2¹⁶) |
| `MSG_ID` | 4 | identifica a publicação de ponta a ponta; 1 a `count` por fluxo |
| `TOPIC_ID` | 2 | tópico, o recebido no `REGISTER_ACK` (evita repetir 25 B de tópico em cada datagrama) |
| conteúdo | resto | opaco; o tamanho é o do datagrama menos 11 B (sem campo `LENGTH`) |

**DELIVER** (broker → subscritor), cabeçalho de **10 B** + tópico:

| Campo | B | Significado |
|---|---|---|
| 1.º byte | 1 | `TYPE=2`, `Q2` da entrega |
| `SESSION` | 2 | sessão do **subscritor** |
| `SEQ` | 2 | nº de sequência deste troço, próprio de cada subscritor |
| `MSG_ID` | 4 | o mesmo do PUBLISH, inalterado |
| `TOP_LEN` | 1 | comprimento do tópico |
| `TOPIC` | `TOP_LEN` | tópico por extenso (o subscritor escreve-o no registo e não sabe de antemão os tópicos de `north/*`) |
| conteúdo | resto | copiado do PUBLISH |

**ACK** (recetor → emissor do troço), cabeçalho fixo de **7 B**:

| Campo | B | Significado |
|---|---|---|
| 1.º byte | 1 | `TYPE=3`, sem bit Q2 |
| `SESSION` | 2 | sessão a que respeita a confirmação |
| `SEQ` | 2 | sequência da transmissão confirmada |
| `NEXT` | 2 | primeira sequência ainda não recebida em ordem |

O `ACK` leva sempre o `SESSION` do **cliente** (publicador ou subscritor), porque é o número que os dois lados já conhecem: o broker responde ao publicador com o `SESSION` deste, e o subscritor confirma com o seu. `SEQ` confirma essa transmissão em concreto (seletivo) e `NEXT` confirma tudo o que ficou antes (acumulativo), por isso um ACK perdido é recuperado pelo seguinte.

`SEQ` (âmbito de um troço) e `MSG_ID` (âmbito de ponta a ponta) são campos diferentes: o primeiro
serve para detetar perdas e ordem, o segundo para identificar a publicação.

**Validação.** Um datagrama é descartado em silêncio se: estiver vazio ou tiver `TYPE`
desconhecido; for mais curto do que o cabeçalho do seu tipo; no DELIVER, o `TOP_LEN` passar o fim
do datagrama; o `SESSION` não existir ou o IP de origem não for o da sessão (broker) / o `SESSION` não for o
do subscritor; o `TOPIC_ID` não for do publicador.

## 3. Controlo do número de sequência

O recetor de cada troço (o broker para cada publicador, cada subscritor para o broker) guarda
`next`, o `SEQ` que espera, e o conjunto dos `SEQ` que chegaram à frente. Ao chegar `s`:

| Caso | Ação |
|---|---|
| `s == next` | aceita; avança `next` (e continua enquanto o seguinte já estiver guardado) |
| `s` até 31 posições à frente de `next`, ainda não visto | aceita (**buraco ou fora de ordem**); guarda `s`, `next` não avança |
| qualquer outro: já visto, já passado, ou a 32 ou mais à frente | descartado |

A distância é `(s − next) mod 2¹⁶`, por isso `65535 → 0` não é uma perda. O recetor regista cada
buraco que se abre (`buraco: esperava SEQ X, chegou Y`), confirma o que recebeu (secção 5) e entrega pela
ordem de chegada; é o emissor que recupera o que se perdeu.

O tracker também responde `has(s)` ("este SEQ já foi recebido?": está guardado à frente de `next` ou ficou
para trás), que serve para decidir se se confirma um datagrama repetido.

## 4. Estado em cada processo

| Processo | Estado |
|---|---|
| Broker | `SessionStore` (`broker/sessions.py`): `sessions` (SESSION → papel, id, IP, porta UDP, socket TCP) · `topic_owner` (um publicador por tópico) · por publicador: `TOPIC_ID → (tópico, qos)` e o `next` esperado · `SubscriptionTable` (filtro → {sessão → qos}) · por subscritor: um `ReliableSender` (fila, pendentes, `base`, instante do último progresso) |
| Publicador | `SESSION`, endereço de dados do broker, `TOPIC_ID` de cada fluxo, um `ReliableSender` para o broker |
| Subscritor | `SESSION`, `SeqTracker` (`next`, à frente, buracos) |

**Tabela de subscrições.** Um tópico `r/s/m` só pode ser correspondido por 3 filtros (`r/s/m`,
`r/s/*`, `r/*`), por isso encontrar os interessados são 3 consultas a um dicionário. Uma sessão
aparece uma só vez, mesmo com filtros sobrepostos, com o `qos` mais forte; a entrega usa o mais
fraco entre esse e o do fluxo. A cópia única é decidida no broker: segue um só datagrama.

## 5. Fiabilidade sobre o UDP (fase 2)

### 5.1 Mecanismo: janela deslizante com repetição seletiva

A fiabilidade é por troço: publicador → broker, e broker → cada subscritor (uma instância independente
por subscritor, em `common/reliable.py`, o `ReliableSender`). Cada `PUBLISH` e cada `DELIVER` é confirmado
com um `ACK` próprio.

- **Emissor.** Cada mensagem recebe o próximo `SEQ`, fica em fila e é enviada se couber na **janela**
  (16). Guarda-a como *pendente* com o seu temporizador até chegar o `ACK`. Se o temporizador expira,
  retransmite **só esse `SEQ`** (os mesmos bytes), não os que vieram a seguir.
- **A janela mede-se a partir do `SEQ` mais antigo por confirmar** (`base`), e não pelo número de
  pendentes. Assim, se o `SEQ` 0 se perde, o emissor não avança para além do 15, mesmo que os outros
  estejam confirmados. É isto que garante que a janela do emissor (16) cabe sempre na do recetor (32:
  o `SeqTracker` aceita até 31 posições à frente de `next`), e que ambas ficam muito abaixo de metade do
  espaço de números (32 768), onde novo e antigo deixam de se distinguir. Com a janela a 1 isto é um
  stop-and-wait.
- **ACK.** `ACK(SEQ, NEXT)` confirma o `SEQ` e tudo o que ficou antes de `NEXT`.
- **Recetor** (o broker para cada publicador, o subscritor para o broker), ao chegar um datagrama:
  1. atualiza o `SeqTracker`;
  2. se o `SEQ` já foi recebido (novo, ou repetido por um ACK perdido), responde `ACK(SESSION, SEQ, next)`;
     se está longe de mais (32 ou mais à frente), não responde;
  3. decide se o entrega (abaixo).

**Entrega e duplicados.**

- No **broker**, uma retransmissão de um `PUBLISH` já encaminhado é confirmada mas **não** é encaminhada
  outra vez.
- No **subscritor**, a decisão de registar depende da garantia da entrega, e é uma linha de código
  (`if msg.qos == 1 or is_new`): em **G1** regista todas as cópias que chegam, por isso um `DELIVER`
  retransmitido porque o ACK se perdeu fica registado duas vezes; em **G2** só regista as novas. Nesta
  fase a deteção em G2 usa o `SEQ`; a identificação por `MSG_ID` entra na fase 3.

### 5.2 Temporizadores

| Temporizador | Valor | O que acontece quando expira |
|---|---|---|
| RTO de cada `SEQ` pendente | 0,2 s, dobra a cada tentativa até 0,4 s | retransmite esse `SEQ` |
| Relógio (`tick`) | 50 ms | verifica os RTO (broker: thread própria; publicador: no ciclo que recebe os ACK) |
| `evict_after` (configuração) | p. ex. 5 s | o subscritor é expulso (5.3) |
| `drain` (configuração, publicador) | p. ex. 10 s | o publicador deixa de retransmitir e termina; termina antes se tudo foi confirmado |
| Ligação TCP do cliente | repete a cada 200 ms, até 10 s | desiste e termina com erro |
| `HELLO` sem resposta | 5 s | o cliente desiste; o broker larga a ligação |

**Porque estes valores.** Um RTO de 200 ms é muito maior do que o RTT numa rede sem filas (alguns ms,
mesmo a quatro saltos), por isso quase nunca retransmite à toa. O teto de 0,4 s existe porque, com um
teto de 1 s, os testes com 25 % de perda (nos dois sentidos) mostraram **expulsões de um subscritor
vivo**: uma mensagem à cabeça da janela falhava muitas vezes seguidas, os tempos de espera somavam 5 s
sem nenhum ACK e o broker expulsava-o. Com 0,4 s um subscritor vivo tem cerca de 12 tentativas dentro
de 5 s. O RTO é fixo, não adaptativo: numa rede de RTT quase constante a diferença não justifica a
complexidade.

### 5.3 Expulsão (`evict_after`)

O broker guarda, por subscritor, o instante do último **progresso**: o último ACK que confirmou algo,
ou o momento em que passou a haver algo por confirmar (se antes não havia nada). Se houver pendentes ou
fila e passarem `evict_after` segundos sem progresso, o broker:

1. retira a sessão do estado (deixa de lhe encaminhar entregas);
2. descarta a fila e os pendentes;
3. envia `BYE(1)` e fecha a sessão TCP.

Um subscritor sem nada por entregar nunca é expulso. Como cada subscritor tem o seu `ReliableSender`
(fila, janela e temporizadores próprios), um que deixou de confirmar só enche a sua própria fila e não
atrasa os outros.

## 6. Exemplo (dry run)

### 6.1 Sem perdas

`pub1` publica `north/station7/temperature qos=1`; `sub1` subscreve `north/station7/*`.

```
pub1                                  broker1                               sub1
  |                                      |<-- HELLO(2, 40002, "sub1") ---------|
  |                                      |--- HELLO_ACK(0, 7311, 1) ---------->|
  |                                      |<-- SUBSCRIBE(1, "north/station7/*") |
  |                                      |--- SUB_ACK(0) --------------------->|
  |-- HELLO(1, 40001, "pub1") ---------->|                                     |
  |<- HELLO_ACK(0, 7311, 2) -------------|                                     |
  |-- REGISTER(1, "north/station7/temperature") ->|                            |
  |<- REGISTER_ACK(0, 1) ----------------|                                     |
  |-- PUBLISH(sess=2, seq=0, msg=1, tid=1) ->| casa com north/station7/*        |
  |                                      |-- DELIVER(sess=1, seq=0, msg=1) --->|  regista msg 1
  |-- PUBLISH(sess=2, seq=1, msg=2) ---->|                                     |
  |                                      |-- DELIVER(sess=1, seq=1, msg=2) --->|  regista msg 2
```

Em bytes — `HELLO` de `pub1` (11 B): `01 00 08 | 01 | 9C 41 | 04 70 75 62 31`
(`TYPE`, `LENGTH=8`, `ROLE=1`, `UDP_PORT=40001`, `"pub1"`).
`PUBLISH` (15 B): `10 | 00 02 | 00 00 | 00 00 00 01 | 00 01 | 32 33 2E 35`
(`TYPE=1,Q2=0`, `SESSION=2`, `SEQ=0`, `MSG_ID=1`, `TOPIC_ID=1`, `"23.5"`).

### 6.2 Com uma perda (fase 2)

`PUBLISH` de `seq=1` perde-se; o `seq=2` chega à frente e o broker confirma-o:

```
pub1                                   broker1                               sub1
  |-- PUBLISH(seq=0, msg=1) ------------>|
  |<- ACK(sess=2, seq=0, next=1) --------|-- DELIVER(sess=1, seq=0, msg=1) --->|
  |                                      |<- ACK(sess=1, seq=0, next=1) -------|
  |-- PUBLISH(seq=1, msg=2) ---X  (perdido)
  |-- PUBLISH(seq=2, msg=3) ------------>|  buraco: esperava 1, chegou 2; guarda o 2
  |<- ACK(sess=2, seq=2, next=1) --------|-- DELIVER(sess=1, seq=1, msg=3) --->|
  |                                      |<- ACK(sess=1, seq=1, next=2) -------|
  |   ... passam 0,2 s ...               |
  |-- PUBLISH(seq=1, msg=2) [retx] ----->|  preenche o buraco: next passa a 3
  |<- ACK(sess=2, seq=1, next=3) --------|-- DELIVER(sess=1, seq=2, msg=2) --->|
```

O `ACK(sess=2, seq=2, next=1)` em bytes (7 B): `30 | 00 02 | 00 02 | 00 01`. Só o `seq=1` é
retransmitido, e o 2 (já confirmado) não volta a seguir.


## 7. Testes e resultados (localhost, perdas simuladas)

Não há `tc`/`netem` na máquina de desenvolvimento, por isso as perdas são simuladas com um módulo de
teste (`test/loss/sitecustomize.py`, entra por `PYTHONPATH`): cada datagrama UDP enviado por um processo
perde-se com a probabilidade indicada, em **todos** os datagramas (`PUBLISH`, `DELIVER`, `ACK` e
retransmissões). O código do sistema não sabe que existe. Falta repetir os testes na topologia do CORE.

| Teste | Condições | O que se observou |
|---|---|---|
| Unitários (`test/verifica.py`) | 400 mensagens, 30 % de perda nos dois sentidos, simulação em memória | chegaram as 400; nunca mais de 16 `SEQ` entre o mais antigo e o mais recente em trânsito |
| A. Sem perdas | 1 publicador (60 publicações), 2 subscritores | `sub1` recebeu as 60 uma só vez (filtros sobrepostos); `sub2` (outro filtro) nenhuma; o publicador terminou com tudo confirmado |
| B. 25 % de perda | 1 publicador, 1 broker, 1 subscritor; 100 G1 a 20/s e 60 G2 a 10/s | chegaram as 160; 0 repetidas em G2; entre 10 e 20 cópias repetidas em G1 (um ACK perdido) e 50 a 65 retransmissões do publicador, conforme a execução; tudo confirmado dentro do `drain` |
| C. Subscritor parado | `SIGSTOP` ao `sub2` durante 5 s, `evict_after=2` | expulso 2,1 s depois de parar; o `sub1` recebeu as 100; o `sub2` não recebeu o fim |
| D. Paragem curta | `SIGSTOP` durante 1,2 s, `evict_after=4` | ninguém expulso; o `sub2` recebeu as 100 |

Os testes B e C foram repetidos 12 vezes em paralelo (24 processos numa só CPU) sem falhas, depois de
baixar o teto do RTO (5.2).

## 8. Fica para as fases seguintes

Fase 3: eliminação de duplicados em G2 por `MSG_ID` (hoje usa o `SEQ`), fan-out testado com vários
subscritores. Fase 4: `UNSUBSCRIBE`, ações `at` e brokers vizinhos.