# Especificação dos protocolos — fases 1–4

SubControl (TCP, controlo) e EventCast (UDP, dados). Todos os campos são inteiros sem sinal em
*network byte order* (big-endian), construídos e lidos explicitamente: `bytes`, `to_bytes` e `from_bytes` no SubControl; `struct` no EventCast. A fase 1 é a sessão e a
entrega; a fase 2 acrescenta a fiabilidade sobre o UDP (secção 5). A fase 3 distingue a identidade
da publicação da sequência de transmissão. A fase 4 já permite subscrições e cancelamentos
durante a execução e encaminhamento fiável entre brokers vizinhos (secção 8).

## 1. SubControl — sobre TCP
O TCP é uma stream de bytes, por isso cada mensagem leva um cabeçalho de 3 bytes e é lida em dois
passos nas leituras bloqueantes: `recv_exact(3)` e depois `recv_exact(LENGTH)`. Nos ciclos de receção do subscritor e dos peers, `extract_messages` usa um buffer para extrair mensagens completas e conservar fragmentos.

```
+------+-----------+------------------+
| TYPE |  LENGTH   | corpo (LENGTH B) |      TYPE u8 · LENGTH u16
+------+-----------+------------------+
```

| TYPE | Mensagem | Sentido | Corpo, por ordem | Total (B) |
|---|---|---|---|---:|
| `0x01` | `HELLO` | cliente → broker | `ROLE u8` · `UDP_PORT u16` · `ID str8` | 7 + N |
| `0x01` | `HELLO` | broker → broker | `ROLE=3 u8` · `UDP_PORT u16` · `CONTROL_PORT u16` · `ID str8` | 9 + N |
| `0x02` | `HELLO_ACK` | aceitante → iniciador | `STATUS u8` · `DATA_PORT u16` · `SESSION u16` | 8 |
| `0x03` | `REGISTER` | pub → broker | `QOS u8` · `TOPIC str8` | 5 + N |
| `0x04` | `REGISTER_ACK` | broker → pub | `STATUS u8` · `TOPIC_ID u16` | 6 |
| `0x05` | `SUBSCRIBE` | sub → broker | `QOS u8` · `FILTER str8` | 5 + N |
| `0x06` | `SUB_ACK` | broker → sub | `STATUS u8` | 4 |
| `0x07` | `UNSUBSCRIBE` | sub → broker | `FILTER str8` | 4 + N |
| `0x08` | `UNSUB_ACK` | broker → sub | `STATUS u8` | 4 |
| `0x09` | `BYE` | qualquer | `REASON u8` (0 normal · 1 expulso por `evict_after` · 2 erro de protocolo) | 4 |
| `0x10` | `INTEREST_UPDATE` | broker ↔ broker | `ACTIVE u8` (0 retirar, 1 anunciar) · `FILTER str8` | 5 + N |
| `0x11` | `INTEREST_STATE` | broker ↔ broker | `COMPLETE u8` (0 ramo desconhecido/incompleto, 1 completo) | 4 |
| `0x12` | `ROUTE_BARRIER` | broker ↔ broker | `TOKEN u32` (não nulo) | 7 |
| `0x13` | `ROUTE_ACK` | broker ↔ broker | `TOKEN u32` (mesmo token da barreira nesse troço) | 7 |

N é o comprimento do texto UTF-8 em bytes, não em caracteres (máximo 255). Os totais incluem o cabeçalho fixo de 3 B; LENGTH = total − 3. `u8/u16/u32` ocupam 1/2/4 B.

`str8` = comprimento `u8` + bytes UTF-8. `ROLE`: 1 publicador, 2 subscritor, 3 broker.
`STATUS`: 0 ok  · 2 id em uso · 3 pedido malformado (inclui QoS inválido, estado inválido ou esgotamento de TOPIC_ID) · 4 tópico/filtro inválido · 5 tópico já pertence a outro
publicador (o 1 fica livre). Os tipos 0x10–0x13 são exclusivos de sessões entre brokers;
os números multibyte são big-endian.

**Quem fala com o broker.** O `HELLO` traz o `--id` e a porta UDP do cliente. O broker responde com
um `SESSION` de 2 B não nulo, único entre as sessões de clientes ativas daquele broker, e é esse número que o cliente põe em cada datagrama UDP: um datagrama
sem `SESSION` conhecido, ou vindo de um endereço UDP (IP e porta) diferente do negociado, é descartado. O `HELLO_ACK` traz
também a `DATA_PORT` (os clientes só conhecem a porta de controlo). Os clientes validam tanto o IP
como a porta de dados do broker. Esta verificação não constitui autenticação criptográfica.

**Troca de abertura.** O cliente só envia UDP depois do `HELLO_ACK`:

```
cliente                                  broker
   |--- TCP SYN ------------------------->|
   |<-- TCP SYN-ACK ----------------------|
   |--- TCP ACK ------------------------->|
   |--- HELLO(role, udp_port, "pub1") ---->|   cria a sessão
   |<-- HELLO_ACK(0, data_port, session) --|
   |--- REGISTER / SUBSCRIBE ------------->|   (um por chave publish / subscribe)
   |<-- REGISTER_ACK(topic_id) / SUB_ACK --|
```

**Robustez** (o que pode correr mal): o cliente tenta `connect` com timeout de 2 s por tentativa, espera 200 ms entre falhas e verifica o limite de 10 s após uma falha (não é um prazo absoluto estrito); o HELLO usa timeout de I/O TCP de 5 s por operação, tanto no cliente como na aceitação pelo broker (não é um prazo absoluto para todos os fragmentos); tipo desconhecido, corpo com tamanho errado, `UTF-8`
inválido ou um pedido que o papel não pode fazer → `BYE(2)` e fecha-se a ligação; EOF a meio de
uma mensagem → sessão terminada; `HELLO` com papel desconhecido, porta 0 ou id vazio → `BYE(2)`;
id repetido → `HELLO_ACK(2)`. O subscritor usa `select` desde o fim do HELLO para monitorizar TCP
e UDP, incluindo as subscrições iniciais. Um `BYE` (mesmo fragmentado) ou EOF no TCP termina a
sessão; se ambos os sockets estiverem prontos, o controlo tem prioridade. O buffer guarda os bytes
parciais e extrai todas as mensagens completas pela regra TYPE/LENGTH. Uma resposta parcial de
subscrição não impede o processamento de UDP; um BYE parcial tem prioridade para evitar registar
datagramas antigos de uma sessão em encerramento.

### 1.1 Subscrições dinâmicas (fase 4)

- `subscribe` é aplicado primeiro, pela ordem do ficheiro. As ações `at` contam desde a entrada em
  `main` (antes de ler a configuração e estabelecer a sessão), em relógio monótono; ordenam-se pelo
  instante e conservam a ordem do ficheiro em caso de empate. Uma ação vencida durante a abertura
  de sessão é executada logo que possível, depois das subscrições iniciais.
- `SUBSCRIBE(QOS,FILTER)` acrescenta ou altera o QoS do filtro. `UNSUBSCRIBE(FILTER)` retira apenas
  esse filtro, sem afetar os restantes; cancelar um filtro válido mas ausente é idempotente (STATUS 0).
  Um filtro inválido dá STATUS 4. Só subscritores podem enviar estes pedidos.
- Cada pedido tem uma resposta `SUB_ACK` ou `UNSUB_ACK`. Como não existe identificador de pedido,
  há no máximo um pedido de controlo pendente por sessão; não se faz pipelining de pedidos TCP.
  O `select` mantém a receção e os ACK EventCast a funcionar enquanto se aguarda a resposta.
  Com vários brokers, o ACK de sucesso aguarda a propagação pelos ramos ligados (secção 8.2).
- O broker altera a tabela sob o lock do estado. A seleção de destinatários de uma publicação
  usa o mesmo lock: a partir da alteração, publicações novas seguem apenas os filtros atuais.
  Se ainda houver um filtro sobreposto, a entrega continua, com o QoS recalculado.
- As entregas já selecionadas antes do cancelamento mantêm a garantia e o SEQ atribuídos. Podem
  ainda chegar depois do UNSUB_ACK (incluindo primeiro envio de uma entrada em fila ou retransmissão).
  Remover um SEQ pendente ou em fila criaria um buraco permanente na janela do recetor. Não se
  reinicia a sequência, a sessão ou o conjunto G2. Não se reentregam publicações antigas quando
  se volta a subscrever; as publicações aceites entretanto sem interesse não entram na fila.
- As respostas e BYE são serializados por sessão TCP. Uma sessão retirada não pode voltar a inserir
  filtros no estado do broker.

Exemplo de cancelamento, em hexadecimal (`north/*` tem 7 bytes UTF-8):

```
07 00 08 07 6e 6f 72 74 68 2f 2a   UNSUBSCRIBE, 11 B
08 00 01 00                        UNSUB_ACK(0), 4 B
```

```
sub                                      broker
 |-- SUBSCRIBE(2, "north/*") ----------->| adiciona filtro
 |<-- SUB_ACK(0) ------------------------|
 |<-- DELIVER(seq=0,msg=10) --------------| entrega selecionada
 |-- UNSUBSCRIBE("north/*") ------------>| retira filtro
 |<-- UNSUB_ACK(0) ----------------------|
 |<-- DELIVER(seq=0,msg=10) --------------| retransmissão se ACK anterior se perdeu
 |-- ACK(seq=0,next=1) ----------------->| G2 não volta a registar msg=10
 |                                       | publicação nova sem outro filtro: não encaminha
 |-- SUBSCRIBE(2, "north/*") ----------->| volta a aceitar novas publicações
 |<-- SUB_ACK(0) ------------------------|
```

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
| `MSG_ID` | 4 | identifica a publicação de ponta a ponta; contador único por execução do publicador, começando em 1 |
| `TOPIC_ID` | 2 | par (tópico, QoS), recebido no `REGISTER_ACK` (evita repetir o tópico em cada datagrama) |
| conteúdo | resto | opaco; o tamanho é o do datagrama menos 11 B (sem campo `LENGTH`) |

**DELIVER** (broker → subscritor ou broker vizinho), cabeçalho de **10 B** + tópico:

| Campo | B | Significado |
|---|---|---|
| 1.º byte | 1 | `TYPE=2`, `Q2` da entrega |
| `SESSION` | 2 | sessão do subscritor ou da ligação entre brokers |
| `SEQ` | 2 | nº de sequência deste troço e sentido, independente por subscritor ou vizinho |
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

O `ACK` repete o `SESSION` do datagrama de dados confirmado. Nos troços cliente–broker é a sessão do cliente; entre brokers é o SESSION atribuído pelo aceitante da ligação TCP, partilhado pelos dois sentidos e identificado em conjunto com o endpoint UDP remoto (espaço de estado separado dos clientes). `SEQ` confirma essa transmissão em concreto (seletivo) e `NEXT` confirma tudo o que ficou antes (acumulativo), por isso um ACK perdido pode ser recuperado por um ACK cumulativo posterior ou pela retransmissão do datagrama.

`SEQ` (âmbito de um troço) e `MSG_ID` (âmbito de ponta a ponta) são campos diferentes: o primeiro
serve para detetar perdas e ordem, o segundo para identificar a publicação. O contador de `MSG_ID`
não reinicia a cada fluxo: publicações de fluxos repetidos do mesmo tópico não colidem.
O `REGISTER` reutiliza o `TOPIC_ID` quando tanto o nome como o QoS coincidem, mas atribui outro ID
quando o QoS difere. O tópico continua a pertencer a um único publicador.

**Validação.** Um datagrama é descartado em silêncio se: estiver vazio ou tiver `TYPE`
desconhecido; for mais curto do que o cabeçalho do seu tipo; no DELIVER, o `TOP_LEN` passar o fim
do datagrama; a sessão ou o endereço UDP de origem (IP e porta) não corresponder ao negociado;
o `TOPIC_ID` não pertencer ao publicador ou o QoS do PUBLISH diferir do registo; o datagrama
exceder 1200 B ou tiver bits reservados não nulos. O ACK deve ter exatamente 7 B e primeiro byte 0x30; um DELIVER com tópico UTF-8 inválido é rejeitado. Entre brokers valida-se também a sintaxe do tópico. O broker valida também o tamanho que a publicação
terá depois de convertida para DELIVER, antes de alterar o SeqTracker ou enviar ACK. Para um tópico
com `L` bytes UTF-8, o conteúdo tem de caber simultaneamente em `11 + payload <= 1200` e
`10 + L + payload <= 1200`. Isto evita que um PUBLISH válido em tamanho mas impossível de
encaminhar interrompa a thread UDP. O publicador deste TP gera conteúdos sintéticos pequenos. O comprimento máximo é o mínimo entre 1189 e 1190 − L bytes.
A codificação de um datagrama acontece antes de reservar o próximo SEQ; uma falha de codificação
não cria um buraco na sequência.

## 3. Controlo do número de sequência

O recetor de cada troço (o broker para cada publicador, o subscritor para o broker e cada broker vizinho para o seu emissor) guarda
`next`, o `SEQ` que espera, e o conjunto dos `SEQ` que chegaram à frente. Ao chegar `s`:

| Caso | Ação |
|---|---|
| `s == next` | aceita; avança `next` (e continua enquanto o seguinte já estiver guardado) |
| `s` até 31 posições à frente de `next`, ainda não visto | aceita (**buraco ou fora de ordem**); guarda `s`, `next` não avança |
| qualquer outro: já visto, já passado, ou a 32 ou mais à frente | não é uma sequência nova; os repetidos ainda podem ser confirmados/entregues conforme a secção 5 |

A distância é `(s − next) mod 2¹⁶`, por isso `65535 → 0` não é uma perda. O recetor regista cada
buraco que se abre (`buraco: esperava SEQ X, chegou Y`), confirma o que recebeu (secção 5) e entrega pela
ordem de chegada; é o emissor que recupera o que se perdeu.

O tracker também responde `has(s)` ("este SEQ já foi recebido?": está guardado à frente de `next` ou ficou
para trás a uma distância modular estritamente inferior a 32768), que serve para decidir se se confirma um datagrama repetido.

## 4. Estado em cada processo

| Processo | Estado |
|---|---|
| Broker | `SessionStore` (`broker/sessions.py`): `sessions` (SESSION → papel, id, IP, porta UDP, socket TCP) · `topic_owner` (um publicador por tópico) · por publicador: `TOPIC_ID → (tópico, qos)` e o `next` esperado · `SubscriptionTable` (filtro → {sessão → qos}) · por subscritor: um `ReliableSender` (fila, pendentes, `base`, instante do último progresso) · `PeerManager`: vizinhos, sessões peer, filas de arranque, filtros locais/remotos/anunciados, completude, tokens/barreiras e janelas independentes por ligação e sentido |
| Publicador | `SESSION`, endereço de dados do broker, `TOPIC_ID` de cada fluxo, contador único de `MSG_ID`, um `ReliableSender` para o broker |
| Subscritor | `SESSION`, `SeqTracker` (`next`, à frente, buracos), conjunto de pares `(tópico, MSG_ID)` já registados em G2 e buffer de controlo TCP · fila de ações `at` e pedido de controlo pendente |

**Tabela de subscrições.** Um tópico `r/s/m` só pode ser correspondido por 3 filtros (`r/s/m`,
`r/s/*`, `r/*`), por isso encontrar os interessados são 3 consultas a um dicionário. Uma sessão
aparece uma só vez, mesmo com filtros sobrepostos, com o `qos` mais forte; a entrega usa o mais
fraco entre esse e o do fluxo. A cópia única é decidida no broker: segue um só datagrama.

## 5. Fiabilidade sobre o UDP (fase 2)

### 5.1 Mecanismo: janela deslizante com repetição seletiva

A fiabilidade é por troço: publicador → broker, broker → cada subscritor e broker ↔ broker (um `ReliableSender` independente por emissor/destino, em `common/reliable.py`). Cada `PUBLISH` e cada `DELIVER` é confirmado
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
- **ACK.** `ACK(SEQ, NEXT)` confirma o `SEQ` e cumulativamente as sequências anteriores a `NEXT`.
  O emissor valida o ACK usando a janela efetivamente enviada: `SEQ` tem de pertencer a essa
  janela e `NEXT` não pode avançar além do primeiro SEQ ainda não enviado. As distâncias são
  modulares, incluindo a passagem por 65535. Um `NEXT` atrasado não faz a janela recuar e só se
  aproveita a confirmação seletiva; ACKs de sequências já retiradas da janela são ignorados.
- **Recetor** (o broker para cada publicador, o subscritor para o broker), ao chegar um datagrama:
  1. valida a origem e a sessão e atualiza o `SeqTracker`;
  2. se a sequência foi aceite ou já tinha sido recebida, trata a entrega conforme as regras abaixo;
  3. confirma por `ACK(SESSION, SEQ, next)` depois de aceitar as entregas nas filas (broker) ou de
     registar e fazer flush da entrega quando aplicável (subscritor). Um duplicado G2 continua a ser
     confirmado. Uma sequência nova fora da janela não é confirmada.

**Entrega e duplicados.**

- No **broker**, uma retransmissão de um `PUBLISH` já encaminhado é confirmada mas **não** é encaminhada
  outra vez. O ACK do primeiro envio só segue após a publicação ser aceite nas filas dos interessados,
  sem esperar pelos seus ACKs (fiabilidade independente por troço).
- No **subscritor**, em **G1** regista todas as cópias aceites, incluindo retransmissões, sem consultar
  o conjunto G2. Em **G2**, regista apenas se `(tópico, MSG_ID)` ainda não estiver nesse conjunto;
  acrescenta o par após o registo. Assim, sequências diferentes da mesma publicação não originam duas
  linhas. O `SeqTracker` continua a controlar a janela e as confirmações, não a identidade da publicação.
  O conjunto é mantido em memória durante a execução; não se pretende recuperar falhas de processo.

### 5.2 Temporizadores

Os valores fixos são parâmetros internos da implementação; os valores do contrato vêm da configuração. Os intervalos usam `time.monotonic()`, os logs usam `time.time_ns() // 1_000_000`. Prazos de polling não são RTO.

| Temporizador | Valor | O que acontece quando expira |
|---|---|---|
| RTO de cada `SEQ` pendente | 0,2 s, dobra a cada tentativa até 0,4 s | retransmite esse `SEQ` |
| Relógio (`tick`) | 50 ms | verifica os RTO (broker: thread própria; publicador: no ciclo que recebe os ACK) |
| `evict_after` (configuração) | p. ex. 5 s | o subscritor é expulso (5.3) |
| `drain` (configuração, publicador) | p. ex. 10 s | o publicador deixa de retransmitir e termina; termina antes se tudo foi confirmado |
| Connect TCP (clientes e peers) | 2 s por tentativa; pausa 200 ms entre falhas | tenta novamente; clientes verificam limite de 10 s após falha, peers repetem enquanto ativos |
| `HELLO` (clientes e peers) | 5 s por operação de I/O TCP | cliente/iniciador desiste da tentativa; aceitante encerra se a leitura falhar por timeout; não é deadline absoluto da mensagem |
| `REGISTER` sem resposta | 5 s por pedido | o publicador termina com erro, fecha os sockets; o prazo inclui cabeçalho e corpo |
| `SUBSCRIBE` / `UNSUBSCRIBE` sem resposta | 5 s por pedido | o subscritor termina com erro sem bloquear a receção UDP enquanto espera |
| Barreira de propagação entre brokers | 3 s | não confirma sucesso; o broker fecha a sessão do cliente com BYE=2 se a sua barreira expirar |
| I/O TCP entre brokers após HELLO | 1 s | escritor: falha de envio encerra a ligação; leitor: timeout de inatividade mantém a stream e o fragmento recebido |
| Espera inicial por peer | 10 s desde criação de PeerManager | elimina filas iniciais de vizinhos ainda desligados; após reconexão sincroniza interesses, sem replay durável |
| Poll de `accept` TCP / receção UDP no broker | 200 ms / 100 ms | volta a verificar se o broker deve terminar |
| Poll do `select` no subscritor | máximo 200 ms | verifica prazo, ações `at` e estado de terminação; encurta espera conforme a próxima ação |
| `start_after` (configuração) | conforme configuração | começa a publicar no máximo entre HELLO_ACK + start_after e o fim dos REGISTER |
| `at` (configuração) | conforme configuração | executa a ação a partir do início de main, quando não houver pedido pendente |
| `duration` (configuração) | conforme configuração | termina broker/subscritor; no broker conta da espera após arranque do serviço, no subscritor desde main |
| Espera pelo lock TCP para BYE de peer | até 100 ms | se não obtiver o lock, encerra o socket sem enviar BYE |
| Join da thread ACK do publicador | até 1 s | prossegue com o fecho dos sockets |

**Porque estes valores.** Um RTO de 200 ms é muito maior do que o RTT numa rede sem filas (alguns ms,
mesmo a quatro saltos), por isso quase nunca retransmite à toa. O teto de 0,4 s existe porque, com um
teto de 1 s, os testes com 25 % de perda (nos dois sentidos) mostraram **expulsões de um subscritor
vivo**: uma mensagem à cabeça da janela falhava muitas vezes seguidas, os tempos de espera somavam 5 s
sem nenhum ACK e o broker expulsava-o. Com 0,4 s um subscritor vivo tem cerca de 12 tentativas dentro
de 5 s. O RTO base e o teto são fixos, não adaptativos ao RTT. A implementação não estima RTT nem adapta a janela à congestão como o TCP. A adequação dos valores depende da rede; as observações anteriores não constituem prova para qualquer RTT ou percentagem de perda.

### 5.3 Expulsão (`evict_after`)

O broker guarda, por subscritor, o instante do último **progresso**: o último ACK que confirmou algo,
ou o momento em que passou a haver algo por confirmar (se antes não havia nada). Se houver pendentes ou
fila e passarem `evict_after` segundos sem progresso, o broker:

1. retira a sessão do estado (deixa de lhe encaminhar entregas);
2. descarta a fila e os pendentes;
3. envia `BYE(1)` e fecha a sessão TCP.

A verificação do prazo e o fecho do emissor são atómicos sob o mesmo lock usado em `on_ack`.
O broker retira a sessão sob o lock do estado antes de enviar BYE. O ACK que progride antes do fecho
renova o prazo; depois do fecho não é aceite. Não se mantém o lock global durante a escrita TCP.
A ordem de aquisição, quando necessária, é estado → emissor; o lock de controlo protege só a
stream de uma sessão. Um subscritor sem nada por entregar nunca é expulso. Como cada subscritor tem o seu `ReliableSender`
(fila, janela e temporizadores próprios), um que deixou de confirmar só enche a sua própria fila e não
atrasa os outros.

## 6. Exemplo (dry run)

Para os diagramas completos, com os campos e valores de todas as trocas principais (incluindo G1/G2, expulsão e propagação remota), consultar [Diagramas de sequência](diagramas.md). Os exemplos abaixo são excertos ilustrativos, não capturas.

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
  |<- ACK(sess=2, seq=0, next=1) --------|                                     |
  |                                      |<- ACK(sess=1, seq=0, next=1) -------|
  |-- PUBLISH(sess=2, seq=1, msg=2) ---->|                                     |
  |                                      |-- DELIVER(sess=1, seq=1, msg=2) --->|  regista msg 2
  |<- ACK(sess=2, seq=1, next=2) --------|                                     |
  |                                      |<- ACK(sess=1, seq=1, next=2) -------|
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
  |                                      |-- DELIVER(sess=1, seq=0, msg=1) --->|
  |<- ACK(sess=2, seq=0, next=1) --------|                                     |
  |                                      |<- ACK(sess=1, seq=0, next=1) -------|
  |-- PUBLISH(seq=1, msg=2) ---X  (perdido)
  |-- PUBLISH(seq=2, msg=3) ------------>|  buraco: esperava 1, chegou 2; guarda o 2
  |                                      |-- DELIVER(sess=1, seq=1, msg=3) --->|
  |<- ACK(sess=2, seq=2, next=1) --------|                                     |
  |                                      |<- ACK(sess=1, seq=1, next=2) -------|
  |   ... passam 0,2 s ...               |
  |-- PUBLISH(seq=1, msg=2) [retx] ----->|  preenche o buraco: next passa a 3
  |                                      |-- DELIVER(sess=1, seq=2, msg=2) --->|
  |<- ACK(sess=2, seq=1, next=3) --------|                                     |
  |                                      |<- ACK(sess=1, seq=2, next=3) -------|
```

O `ACK(sess=2, seq=2, next=1)` em bytes (7 B): `30 | 00 02 | 00 02 | 00 01`. Só o `seq=1` é
retransmitido, e o 2 (já confirmado) não volta a seguir.


## 7. Testes e resultados (localhost, perdas simuladas)

Os resultados históricos abaixo foram documentados numa versão anterior com um mecanismo de perda que não acompanha este arquivo. A bateria atual `test/regression.py` usa `test/loss/launch.py` para simular perdas sem alterar o código de produção. Consultar [validação e resultados CORE](validacao_fase4.md) para distinguir evidência histórica, logs presentes e testes pendentes.

| Teste | Condições | O que se observou |
|---|---|---|
| Unitários (`test/verifica.py`) | 400 mensagens, 30 % de perda nos dois sentidos, simulação em memória | chegaram as 400; nunca mais de 16 `SEQ` entre o mais antigo e o mais recente em trânsito |
| A. Sem perdas | 1 publicador (60 publicações), 2 subscritores | `sub1` recebeu as 60 uma só vez (filtros sobrepostos); `sub2` (outro filtro) nenhuma; o publicador terminou com tudo confirmado |
| B. 25 % de perda | 1 publicador, 1 broker, 1 subscritor; 100 G1 a 20/s e 60 G2 a 10/s | chegaram as 160; 0 repetidas em G2; entre 10 e 20 cópias repetidas em G1 (um ACK perdido) e 50 a 65 retransmissões do publicador, conforme a execução; tudo confirmado dentro do `drain` |
| C. Subscritor parado | `SIGSTOP` ao `sub2` durante 5 s, `evict_after=2` | expulso 2,1 s depois de parar; o `sub1` recebeu as 100; o `sub2` não recebeu o fim |
| D. Paragem curta | `SIGSTOP` durante 1,2 s, `evict_after=4` | ninguém expulso; o `sub2` recebeu as 100 |

Os testes B e C foram repetidos 12 vezes em paralelo (24 processos numa só CPU) sem falhas, depois de
baixar o teto do RTO (5.2).

## 8. Comunicação entre brokers (fase 4)

### 8.1 Sessões e estado

A topologia lógica é uma linha com `peer` recíprocos: b1 — b2 — b3. Não há ligação b1—b3.
Cada broker conhece só os endpoints de controlo configurados. `PeerManager` em `src/broker/peers.py`
mantém uma ligação TCP bidirecional por vizinho, uma janela de envio e um `SeqTracker` de receção
por ligação. Para evitar duas ligações TCP para o mesmo vizinho, o menor par (IPv4 numérico, porta
TCP) inicia a ligação e o maior aceita. O iniciador tenta novamente a cada 200 ms; timeout de
connect 2 s e de HELLO 5 s. A ligação usa a IP de bind como origem, também para TCP.

O HELLO mantém TYPE=1. Para ROLE=3 acrescenta CONTROL_PORT (2 B) antes do ID, para identificar
o endpoint do vizinho apesar da porta TCP de origem ser efémera. O recetor valida o endereço IP e
CONTROL_PORT face a `peer`; rejeita iniciadores incorretos, ligações duplicadas e portas inválidas.
O HELLO_ACK mantém os mesmos campos e o mesmo tamanho. `SESSION` é atribuído pelo aceitante,
usado em ambos os sentidos; a chave de receção de peer é (IP, porta UDP, SESSION). Os estados de
clientes e de peers são separados. Não é autenticação criptográfica.

Exemplo completo (portas 7310 = 0x1c8e e 7311 = 0x1c8f, ID broker1 com 7 bytes):

```
01 00 0d | 03 | 1c 8f | 1c 8e | 07 62 72 6f 6b 65 72 31
02 00 05 | 00 | 1c 8f | 00 01
```

A primeira mensagem tem 16 B; a segunda, 8 B. A sessão lógica pode transportar publicações
em ambos os sentidos. A janela de envio de cada sentido continua a 16, a de receção a 32,
RTO inicial 200 ms com backoff limitado a 400 ms e tick de 50 ms.

### 8.2 Encaminhamento e garantias

Foi escolhido encaminhamento seletivo por propagação de interesses, a alternativa ao flooding
indicada na secção 3.5 do enunciado. Cada broker conhece apenas os seus vizinhos configurados,
não a topologia global. A linha de três brokers é uma árvore; não há necessidade de escolher o
menor caminho nem de implementar Dijkstra, Bellman-Ford ou um terceiro protocolo.

**Estado e plano de controlo.** `PeerManager` mantém o conjunto de filtros dos subscritores locais
(`local_filters`) e, em cada `PeerLink`, os filtros alcançáveis através daquele vizinho
(`remote_filters`) e os últimos filtros anunciados a esse vizinho (`advertised_filters`).
Para anunciar ao vizinho V, calcula-se a união dos interesses locais e dos aprendidos de todos
os outros vizinhos. Não se anuncia de volta uma rota aprendida exclusivamente de V (split horizon).
Apenas as diferenças são enviadas: `INTEREST_UPDATE(1, filtro)` acrescenta um interesse;
`INTEREST_UPDATE(0, filtro)` retira-o. São anúncios de presença, não de uma sessão individual.
Vários subscritores com o mesmo filtro não originam várias rotas. Um cancelamento, BYE, EOF ou
expulsão só retira o interesse quando não resta outro subscritor/ramo que o justifique.
Não se agregam prefixos diferentes: isso poderia anunciar interesse em estações não subscritas.
Não é necessário anunciar QoS: conserva-se o QoS do fluxo entre brokers e calcula-se o efetivo
no broker de destino.

**Sincronização.** Na abertura de cada ligação envia-se o estado atual por anúncios e
`INTEREST_STATE(COMPLETE)`. Um ramo ainda desconhecido (por exemplo, o broker intermédio ainda
não arrancou) é tratado conservadoramente: encaminha-se nesse ramo até se conhecer o estado.
O estado de completude é também propagado com split horizon. Em regime estável, um conjunto
vazio completo significa que não se envia nenhuma publicação nessa direção. Ao religar, os
interesses da sessão anterior não são reutilizados; anuncia-se novamente o estado corrente.

**Subscrições dinâmicas.** Os deltas seguem na mesma stream TCP que as mensagens `ROUTE_BARRIER`.
Antes do SUB_ACK/UNSUB_ACK de sucesso, a thread do cliente inicia uma barreira nos vizinhos
ligados; cada recetor envia novas barreiras aos seus outros vizinhos e só devolve `ROUTE_ACK`
quando os ramos descendentes confirmarem. Cada token é local à ligação e ao sentido. O TCP
preserva a ordem entre anúncios e barreiras, garantindo que os anúncios anteriores foram
processados pelos brokers alcançáveis através dessas sessões antes do ACK ao cliente. Não há
uma espera global nem bloqueio na thread de receção dos peers: a barreira é um estado pendente
por ligação. Há um escritor TCP por peer com fila própria e um leitor que conserva fragmentos.
O lock do estado local precede o lock de peers; nenhum escritor mantém o lock global durante
I/O TCP. Barreiras simultâneas nos dois sentidos não esperam uma pela outra.
Se uma barreira iniciada pelo cliente expirar (3 s, inferior ao timeout de 5 s do cliente),
o broker termina essa sessão com BYE=2 e não anuncia sucesso falso. Uma ligação removida deixa
de contar como ramo alcançável; uma ligação futura sincroniza o estado de novo. O ACK não é uma
garantia de entrega perante falhas permanentes ou mudanças de conectividade concorrentes.

**Plano de dados.** Para um tópico `r/s/m`, cada vizinho é consultado com os três filtros possíveis
(`r/s/m`, `r/s/*`, `r/*`). Se há interseção com os filtros aprendidos, envia-se uma única cópia,
mesmo com vários filtros correspondentes. Não se reenvia ao vizinho de origem. O processamento
local dos subscritores mantém-se independente. O encaminhamento usa o estado no instante da
seleção; publicações já aceites em filas UDP não são retiradas quando a rota desaparece, e
retransmissões pendentes podem chegar após o cancelamento. Não há ordenação global entre dados e
alterações de subscrição; em conectividade estável, novas publicações após o ACK da alteração
usam os novos interesses. Split horizon é suficiente na linha/árvore, não num grafo arbitrário
com ciclos.

Exemplo de controlo (hexadecimal, cabeçalho TYPE/LENGTH e corpo):

```
10 00 09 01 07 6e 6f 72 74 68 2f 2a  INTEREST_UPDATE(1,north/*), 12 B
10 00 09 00 07 6e 6f 72 74 68 2f 2a  INTEREST_UPDATE(0,north/*), 12 B
11 00 01 01                          INTEREST_STATE(1), 4 B
12 00 04 00 00 00 01                 ROUTE_BARRIER(1), 7 B
13 00 04 00 00 00 01                 ROUTE_ACK(1), 7 B
```

Exemplo abreviado após as sessões TCP estarem abertas (ver [figuras 5 e 6](diagramas.md) para todos os campos e ACKs):

```
 broker1                       broker2                       broker3             sub
   |                              |                             |<- SUBSCRIBE(2,north/*)-|
   |<- INTEREST_UPDATE(1,north/*)-|<- INTEREST_UPDATE(1,north/*)-|                        |
   |<- ROUTE_BARRIER(token=8) ----|<- ROUTE_BARRIER(token=3) ---|                        |
   |-- ROUTE_ACK(token=8) ------->|-- ROUTE_ACK(token=3) ------>|-- SUB_ACK(0) ---------->|
   |-- DELIVER(topic=north/s/t) ->|-- DELIVER(topic=north/s/t) ->|-- DELIVER ------------->|
```

Reutiliza-se DELIVER para transporte entre vizinhos. Conservam-se tópico, MSG_ID, payload e
QoS original do fluxo; só SESSION e SEQ mudam por troço. O QoS final é calculado no broker local
como mínimo do QoS original e do máximo dos filtros correspondentes. A identidade de ponta a ponta
continua a ser (tópico, MSG_ID), assumindo tópicos distintos por publicador conforme enunciado.
Uma retransmissão de peer é confirmada novamente mas não desencadeia novo fan-out (SeqTracker).
G1 admite duplicados no subscritor final, G2 elimina-os como nas fases anteriores. Não é necessário
introduzir um terceiro protocolo nem alterar os formatos dos clientes.

```
broker1                     broker2                     broker3
 |-- HELLO(3,7311,7310,b1) -->|                            |
 |<- HELLO_ACK(0,7311,1) -----|                            |
 |                           |-- HELLO(3,7311,7310,b2) -->|
 |                           |<- HELLO_ACK(0,7311,1) -----|
 |-- DELIVER(sess=1,seq=0,msg=17,topic=T,qos=2,payload=x)->|
 |                           |-- DELIVER(sess=1,seq=0,msg=17,topic=T,qos=2,payload=x)->|
 |<- ACK(sess=1,seq=0,next=1)-|                            |
 |                           |                            |--> DELIVER ao subscritor interessado
 |                           |<- ACK(sess=1,seq=0,next=1)-|
```

As filas são independentes por troço. O ACK confirma aceitação nas filas, não entrega final.
Para o arranque simultâneo existe uma fila temporária de até 10 s para vizinhos ainda não ligados;
publicações já aceites são encaminhadas quando a ligação inicial fica pronta. No CORE, arrancar os
brokers e confirmar as sessões e interesses antes dos publicadores. O flooding transitório
para ramos desconhecidos preserva o comportamento de arranque anterior. Se um vizinho ficar sem progresso durante
`evict_after`, o emissor é fechado, a sessão TCP termina (BYE=1) e o iniciador tenta reconectar.
Não há armazenamento durável/replay após falha do broker: publicações pendentes podem perder-se
se um peer ficar indisponível durante demasiado tempo. Este comportamento não é uma garantia
end-to-end perante falhas de processo; os testes de perda de pacotes usam brokers ativos.

### 8.3 Custo e validação

Em regime estável, cada publicação atravessa apenas os troços com interesse remoto. Por cada
DELIVER enviado, há o ACK EventCast correspondente (e possíveis retransmissões). O custo de
controlo adicional inclui anúncios, retiradas, estado de completude e barreiras/ACKs por alteração.
O compromisso é vantajoso quando muitas publicações não interessam a todos os ramos; com poucos
dados, todos interessados ou subscrições a mudar muito frequentemente, o custo do controlo pode
superar a poupança. Não se deve confundir o número de mensagens SubControl com o número de
segmentos TCP numa captura.

O cenário T5 (`core/cfg/t5_brokers`) contém 160 publicações. Em loopback, com os mesmos fluxos e
filtros e cadência acelerada, observou-se (sem perdas, contando DELIVER entre brokers, não ACKs):

| Sentido | Flooding anterior | Encaminhamento seletivo |
|---|---:|---:|
| b1 → b2 | 120 | 90 |
| b2 → b3 | 120 | 60 |
| b3 → b2 | 40 | 40 |
| b2 → b1 | 40 | 40 |
| Total | 320 | 230 |

Poupança de 90 DELIVER (28,125 %), sem perda de publicações interessadas. A contagem foi feita
nos emissores de troço, não por captura PCAP. Para validar na topologia CORE, capturar L2 e L3
separadamente e comparar DELIVER distintos, tentativas totais, ACK, pacotes TCP e bytes de controlo
com o mínimo necessário (`core/custo.py`). O código de flooding original está na revisão 106e968 do histórico do grupo (se disponível localmente);
não se acrescentou um modo de execução ao contrato. Os testes CORE T1–T4, T5 e T6 estão concluídos e têm logs guardados. Faltam os testes adicionais e as evidências descritas em [validacao_fase4.md](validacao_fase4.md).

A validação local de encaminhamento está em `test/fase4.py`: seletividade, custo T5, confirmação
imediata de rotas, sobreposição, retiradas por EOF/expulsão, reconexão, arranque tardio, barreiras
simultâneas, mensagens binárias e perdas entre brokers. Não substitui as capturas exigidas.
