# CC — TP2: Sistema de Vigilância e Alerta Ambiental

Universidade do Minho · LEI · Comunicações por Computador · 2026/2027.

Sistema publish/subscribe implementado em Python 3, com sockets IPv4 TCP e UDP e apenas a biblioteca standard. Os publicadores produzem leituras sintéticas; os subscritores recebem as publicações correspondentes aos seus filtros; os brokers mantêm as sessões, distribuem os dados e comunicam com os vizinhos.

## Arquitetura

- **SubControl (TCP)**: identificação, sessão, registo de tópicos, subscrição/cancelamento e propagação de interesses entre brokers. Cabeçalho binário TYPE/LENGTH.
- **EventCast (UDP)**: publicações, entregas e ACKs. Fiabilidade por troço com Selective Repeat, janela de envio 16, receção 32 e retransmissão seletiva. G1 regista retransmissões aceites; G2 elimina duplicados pela identidade `(tópico, MSG_ID)`.
- **Rede de brokers**: linha lógica de três brokers, com encaminhamento seletivo por interesses e Split Horizon. Durante a sincronização de ramos desconhecidos há encaminhamento conservador. A rede IP subjacente usa OSPF no CORE.

## Execução

Requisitos: Python 3 e shell POSIX; não é necessário instalar dependências Python. Os caminhos `--config` e `log` são absolutos. Criar previamente a diretoria dos registos. O `run.sh` resolve os seus próprios caminhos e usa `exec`, mantendo o grupo de processos.

```sh
./run.sh broker     --id broker1 --config /caminho/broker1.conf
./run.sh publisher  --id pub1    --config /caminho/pub1.conf
./run.sh subscriber --id sub1    --config /caminho/sub1.conf
```

Exemplo local, num terminal na raiz do repositório (portas 7310/TCP e 7311/UDP livres):

```sh
mkdir -p /tmp/tp2
ROOT="$PWD"
"$ROOT/run.sh" broker --id broker1 --config "$ROOT/config/local/broker1.conf" &
"$ROOT/run.sh" subscriber --id sub1 --config "$ROOT/config/local/sub1.conf" &
"$ROOT/run.sh" publisher --id pub1 --config "$ROOT/config/local/pub1.conf" &
wait
```

Neste exemplo, o publicador gera 20 publicações G1 e o subscritor tem um filtro correspondente. Os processos terminam segundo a configuração. Comparar `/tmp/tp2/pub1.log` e `/tmp/tp2/sub1.log`. Cada nova execução trunca os respetivos registos.

### Configuração

Formato `chave = valor`, comentários com `#`. As opções de cada fluxo são explícitas; `peer`, `publish`, `subscribe` e `at` são listas de linhas repetíveis. Não há portas de protocolo fixas no código de produção.

| Papel | Chaves obrigatórias (uma vez) | Chaves repetíveis (zero ou mais) |
|---|---|---|
| broker | `bind`, `control_port`, `data_port`, `duration`, `evict_after` | `peer = IP:porta` |
| publisher | `broker_control`, `log`, `start_after`, `drain` | `publish = tópico qos=2 count=20 rate=10` |
| subscriber | `broker_control`, `log`, `duration` | `subscribe = filtro qos=2`; `at = 20 subscribe=filtro qos=2`; `at = 40 unsubscribe=filtro` |

Um tópico tem três níveis (`regiao/estacao/metrica`); um filtro é um tópico completo ou um prefixo `regiao/*` ou `regiao/estacao/*`. A entrega usa o mínimo entre o QoS do fluxo e o máximo dos filtros correspondentes. `start_after` conta após HELLO_ACK; `at` conta desde o início de `main`. Os tempos são expressos em segundos e `rate` em publicações por segundo.

Registos: `timestamp_ms id tópico message_id`, com tempo Unix em milissegundos e flush por linha. A identidade de ponta a ponta é `(tópico, message_id)`. O broker não escreve registos de entrega; imprime diagnóstico no terminal.

## Testes locais

A partir da raiz:

```sh
python3 test/verifica.py && \
python3 test/e2e.py && \
python3 test/regression.py -v && \
python3 test/fase4.py -v
```

Os testes de integração lançam os processos automaticamente. `test/loss/launch.py` permite simular perdas UDP exclusivamente nos testes. Em macOS, os testes de vários brokers podem necessitar dos aliases de loopback 127.0.0.2 e 127.0.0.3; Linux/CORE é o ambiente de referência. Os testes locais não substituem as capturas na rede do enunciado.

## Organização

| Caminho | Conteúdo |
|---|---|
| `src/main.py`, `run.sh` | Contrato de execução e terminação |
| `src/protocol/` | Codificação e descodificação SubControl e EventCast |
| `src/common/` | Configuração, sessão, fiabilidade, sequência, filtros e registos |
| `src/broker/` | Sessões locais, fan-out e vizinhanças/encaminhamento |
| `src/publisher/`, `src/subscriber/` | Publicação e consumo de eventos |
| `test/` | Testes unitários, integração e regressão |
| `config/local/` | Configuração mínima em loopback |
| `trabalho.xml`, `core/` | Topologia CORE, cenários, análise de capturas e logs |

## Leitura do código

Para acompanhar uma publicação e preparar a defesa, começar pelos seguintes pontos:

| Conceito | Funções a consultar |
|---|---|
| Sessão TCP e negociação UDP | `common/client.py:open_session`, `broker/broker.py:_handshake` |
| Framing e cabeçalhos | `protocol/subcontrol.py:recv_msg`, `extract_messages`; `protocol/eventcast.py:encode`, `decode` |
| Fiabilidade e janela | `common/reliable.py:send`, `on_ack`, `_fill`, `tick`; `common/seq.py:receive`, `has` |
| Fan-out e QoS | `broker/broker.py:_on_publish`, `broker/sessions.py:interested`, `common/topics.py:match` |
| G1/G2 e subscrições dinâmicas | `subscriber/subscriber.py:receive_delivery`, `SubscriptionRequests`, `receive_loop` |
| Encaminhamento seletivo | `broker/peers.py:_refresh_routes_locked`, `forward`, `receive` |
| Sincronização de interesses | `broker/peers.py:synchronize`, `_start_sync_locked`, `_finish_sync_locked` |
| Expulsão | `common/reliable.py:close_if_stalled`, `broker/broker.py:_evict_if_stalled` |

Os caminhos acima são relativos a `src/`. Os comentários explicam as decisões de protocolo;
a especificação e os diagramas complementam a leitura sem duplicar o relatório.

## Documentação e validação

- [Especificação dos protocolos e temporizadores](doc/protocolos.md)
- [Diagramas de sequência com valores dos campos](doc/diagramas.md)
- [Guia de execução e captura no CORE](core/README.md)
- [Estado da validação e resultados disponíveis](doc/validacao_fase4.md)

Os testes CORE T1–T6 (incluindo as duas estratégias de T5) estão concluídos e descritos no relatório. T7–T10 estão pendentes de atualização documental. O relatório é a referência principal dos resultados experimentais; é preparado em Google Docs e deve ser exportado como `relatorio.pdf` na raiz do ZIP de entrega, em formato LNCS.
