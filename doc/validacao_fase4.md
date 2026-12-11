# Validação experimental — estado e evidência disponível

Base documental: arquivo `CC_TP2-main.zip`, revisão indicada no ZIP `d3ecd6960edb3a837a9bf635d0166ed717f1264d`. Nesta atualização apenas se inspecionaram o código e os registos existentes; não se executou o CORE nem se repetiram os testes. Não se alteraram os resultados guardados.

## Resultados dos logs CORE

As contagens abaixo distinguem linhas e identidades distintas `(tópico, MSG_ID)`. Os logs estão em `../core/resultados/`; os parâmetros em `../core/cfg/`. A identidade deve ser comparada com os tópicos e filtros configurados, não apenas pelo total de linhas.

| Cenário | Publicações distintas | Entregas por subscritor (linhas / distintas) | Interpretação |
|---|---:|---|---|
| T1 | 130 | sub1 60/60; sub2 100/100; sub3 100/100; sub4 30/30; sub5 0/0; sub6 100/100 | Fan-out, seletividade e sobreposição |
| T2 | 400 | sub1 G2 400/400; sub2 G1 404/400 | 4 duplicados G1; nenhum G2 |
| T3 | 200 | sub1 200/200; sub2 4/4; sub3 200/200 | Independência dos restantes; prazo de expulsão requer diagnóstico/captura |
| T4 | 9000 | sub1 6000/6000; sub2 6000/6000; sub3 3000/3000 | Rajada, 1500 publicações/s configuradas no total |
| T5, flooding | 160 | sub1 100/100; sub2 30/30; sub3 60/60; sub4 0/0 | Distribuição correta nos registos |
| T5, seletivo | 160 | sub1 100/100; sub2 30/30; sub3 60/60; sub4 0/0 | Mesmas entregas com encaminhamento seletivo |
| T6, seletivo | 160 | sub1 160/160; sub3 100/100 | Dois períodos de interesse remoto; segundo pedido G1 |

Os testes T1–T4 estão concluídos. A percentagem de perda de T2 e os instantes de suspensão/retoma de T3 não são comprováveis só com os ficheiros presentes. Em T6, o intervalo de interesse efetivo depende do arranque e processamento de controlo; `at` está configurado em 20, 40 e 55 s, não em relação ao início do publicador. Os logs não provam, isoladamente, ausência de datagramas inúteis na rede.

## T5 — custo entre brokers

Referência da comparação local previamente documentada em [protocolos, secção 8.3](protocolos.md#83-custo-e-validação), sem perdas artificiais. Contagem nos emissores de troço, não medição a partir de PCAP CORE nesta revisão.

| Sentido | Flooding | Seletivo | DELIVER evitados |
|---|---:|---:|---:|
| b1 → b2 | 120 | 90 | 30 |
| b2 → b3 | 120 | 60 | 60 |
| b3 → b2 | 40 | 40 | 0 |
| b2 → b1 | 40 | 40 | 0 |
| Total | 320 | 230 | 90 |

Redução de 28,125% dos DELIVER entre brokers neste cenário. Não inclui ACKs, retransmissões nem mensagens de controlo. O custo adicional do controlo TCP deve ser contabilizado separadamente. Capturas PCAP não acompanham o arquivo; não se preenchem métricas experimentais que não estejam disponíveis.

## Validação local automatizada

`test/verifica.py`, `test/e2e.py`, `test/regression.py` e `test/fase4.py` cobrem as quatro fases, incluindo perdas simuladas, G1/G2, sequência modular, expulsão, suspensão curta, ações temporizadas, ligações e encaminhamento seletivo. As execuções locais anteriores reportaram 38 + 5 + 26 + 11 = 80 verificações. Não houve nova execução desta bateria no âmbito da atualização documental. A cobertura local não substitui as evidências de rede pedidas no enunciado.

## Trabalho experimental ainda por registar

- T7 — perdas entre brokers; T8 — suspensão curta; T9 — rajada com perdas; T10 — verificações de contrato. Ver [procedimentos](../core/README.md).
- Para cada teste novo: versão, configuração, carga, condições de rede, logs e captura. Demonstrar estabelecimento SubControl antes de EventCast, retransmissão seletiva, filtros e custo de encaminhamento. Utilizar as capturas existentes, se disponíveis.
- Completar no relatório as medições de controlo/dados de T5 e a descrição das condições reais de T1–T9. Se uma evidência não estiver disponível, assinalar a limitação.
