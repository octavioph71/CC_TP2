# Validação experimental — índice de evidências

O relatório em Google Docs é a referência principal das condições, medições e capturas.
Os registos originais encontram-se em `core/resultados/`, e as configurações em `core/cfg/`
(na raiz do projeto). A análise compara identidades `(tópico, MSG_ID)`, não apenas contagens.

| Teste | Estado | Localização no relatório atual | Evidência principal |
|---|---|---|---|
| T1 — Fan-out e seletividade | Concluído | 2.4, 3.4 | 130 publicações, 390 entregas; sobreposição e ausência de entregas indevidas |
| T2 — G1/G2 com perdas | Concluído | 2.8, 3.5 | 400 identidades em cada subscritor; 4 duplicados G1, 0 G2; 10% de perda por sentido em L1 |
| T3 — Independência e expulsão | Concluído | 3.6 | 200 entregas a cada subscritor não expulso; expulsão após 5,021259 s; logs da segunda execução de sub2 |
| T4 — Rajada | Concluído | 3.7 | 9000 publicações, 15000 entregas; 1500 publicações/s configuradas |
| T5 — Flooding e seletivo | Concluído | 4.5 | 160 publicações, 190 entregas; capturas L2/L3 e análise dos dois planos |
| T6 — Subscrições remotas dinâmicas | Concluído | 4.6 | 160 entregas locais, 100 remotas (40 G2 e 60 G1); anúncios e retiradas observados |

## T5 — resumo da comparação no CORE

Valores transcritos da tabela de custo experimental da secção 4.5 do relatório (somando L2 e L3).
Não representam uma nova execução nem uma leitura independente dos PCAP.

| Métrica | Flooding | Seletivo |
|---|---:|---:|
| DELIVER entre brokers | 320 | 230 |
| ACK EventCast | 320 | 230 |
| Pacotes TCP (inclui tentativas recusadas) | 150 | 215 |
| Bytes UDP (IPv4) | 32220 | 23400 |
| Bytes de payload TCP | 56 | 361 |
| Total de pacotes TCP e UDP | 790 | 675 |

Redução de 28,125% nos DELIVER e de aproximadamente 14,56% no total de pacotes observado.
O custo de controlo TCP já está incluído na comparação do relatório. Bytes de payload TCP
não são diretamente comparáveis ao tamanho total dos pacotes IPv4.

## Validação automatizada

Consultar os comandos no [README](../README.md) e a cobertura em `test/`.
Os testes automatizados complementam, mas não substituem, os testes de rede no CORE.

## Pendências

| Teste | Objetivo |
|---|---|
| T7 | Perdas entre brokers e preservação de G1/G2 |
| T8 | Recuperação após suspensão inferior a `evict_after` |
| T9 | Rajada com perdas |
| T10 | Contrato de execução (verificações finais) |

Consultar [procedimentos CORE](../core/README.md). Atualizar o relatório quando existirem
resultados. Não é necessário repetir T1–T6 no plano atual do grupo. Guardar as capturas
originais fora do Git se necessário; as imagens do relatório não substituem os PCAP para reprodução.
