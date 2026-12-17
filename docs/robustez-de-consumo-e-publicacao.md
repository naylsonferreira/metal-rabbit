# Robustez de consumo e publicação (S14-17)

Regras da lib `metal-rabbit` depois do S14-17. Tudo que muda comportamento está atrás de padrões que preservam o atual, exceto onde o card exige erro: mensagem sem rota e publicação sem confirmação do broker.

## Variáveis de ambiente (`MetalRabbitSettings`)

| Variável | Padrão | Efeito |
| --- | --- | --- |
| `RABBITMQ_POOL_ACQUIRE_TIMEOUT` | `5` | Prazo para obter um canal do pool. Estoura com `TimeoutError`. |
| `RABBITMQ_PUBLISH_TIMEOUT` | `10` | Prazo de uma publicação inteira (canal, topologia, envio e confirmação). Estoura com `PublishTimeout`. |
| `RABBITMQ_PING_TIMEOUT` | `5` | Prazo do `ping()`, que agora faz uma ida e volta real ao broker. |
| `RABBITMQ_SHUTDOWN_TIMEOUT` | `30` | Quanto o `close()` espera, por consumer, a mensagem em curso terminar. Também limita o fechamento do pool e da conexão com um broker travado. |
| `RABBITMQ_PREFETCH_COUNT` | `1` | Prefetch dos consumers; `MetalRabbitConfig.prefetch_count` sobrescreve. |
| `RABBITMQ_RETRY_MAX_ATTEMPTS` | `5` | Tentativas do handler por mensagem, contando a primeira. |
| `RABBITMQ_RETRY_BASE_DELAY` | `0.5` | Espera antes da segunda tentativa, em segundos; dobra a cada tentativa. |
| `RABBITMQ_RETRY_MAX_DELAY` | `8` | Teto da espera entre tentativas. |

`RABBITMQ_BLOCKED_CONNECTION_TIMEOUT` foi removida: o `aio-pika` não a lê, então a variável nunca teve efeito. Quem ainda a define não quebra (`extra="ignore"`).

### `RABBITMQ_SHUTDOWN_TIMEOUT`

É o prazo de graça do desligamento. Ao chamar `close()` (ou cancelar o consumer), a mensagem que está no handler não é interrompida na hora:

- se o handler termina dentro do prazo, a mensagem segue o fluxo normal (ack, retry ou DLQ);
- se estoura o prazo, o handler é cancelado e a mensagem volta à fila com `nack(requeue=True)`, sem perda;
- em nenhum caso a mensagem é rejeitada sem requeue por causa do desligamento.

Configure acima do tempo típico do seu handler mais lento e abaixo do `terminationGracePeriodSeconds` do pod.

## `MetalRabbitConfig`

Campos novos, todos opcionais:

| Campo | Padrão | Efeito |
| --- | --- | --- |
| `queue_arguments` | `{}` | `arguments` na declaração da fila. |
| `dead_letter` | `False` | Liga DLX e DLQ para a fila. |
| `dead_letter_exchange` | `<exchange>.dlx` | Nome da DLX. |
| `dead_letter_queue` | `<fila>.dlq` | Nome da DLQ. |
| `prefetch_count` | `None` | Usa `RABBITMQ_PREFETCH_COUNT`. |
| `ack_mode` | `AckMode.AFTER_HANDLER` | `MANUAL` deixa o ack para o handler. |
| `retry_max_attempts`, `retry_base_delay`, `retry_max_delay` | `None` | Usam as variáveis de ambiente. |

## Consumo

- Exceção no handler não encerra o consumer; a mensagem seguinte é processada.
- O handler é retentado com espera exponencial. Esgotadas as tentativas:
  - com `dead_letter=True`, a mensagem é publicada na DLQ (com confirmação) e só então recebe ack;
  - sem DLQ, recebe `nack(requeue=False)`, como acontecia antes, mas o consumer segue vivo.
- Se a publicação na DLQ falhar, a mensagem original **não** recebe ack: ela volta com `nack(requeue=True)` depois de uma espera de `RETRY_MAX_DELAY`.
- Corpo que não é JSON não recebe ack: vai para a DLQ com `x-failure-reason=invalid_body`, ou, sem DLQ, `nack(requeue=False)` com log de erro.
- Com `ack_mode=MANUAL` a lib não dá ack nem nack em caso de sucesso; o handler decide. Falha no handler continua sendo retentada e encaminhada. Se o handler já resolveu a mensagem e depois lança exceção, não há retry.
- O retry ocorre dentro do processo, com a mensagem retida: use `prefetch_count` com isso em mente.
- Handlers que não são idempotentes devem usar `retry_max_attempts=1` na config.

## Conteúdo da DLQ e segredos

A mensagem na DLQ leva o corpo original, sem alteração, e quatro cabeçalhos: `x-original-queue`, `x-failure-reason`, `x-attempts` e `x-error-type` (só o nome da classe da exceção, nunca a mensagem). Os cabeçalhos da mensagem original **não** são copiados. A redação de segredos dentro do corpo é da aplicação: ela deve gravar o corpo já limpo antes de publicar.

## Publicação

- Os canais do pool abrem com `publisher_confirms=True` e `on_return_raises=True`.
- Mensagem sem rota levanta `UnroutableMessage`; recusa do broker ou falta de confirmação levanta `PublishNotConfirmed`; estouro do prazo levanta `PublishTimeout` (também é `TimeoutError`). Todas herdam de `PublishError` (`metal_rabbit.errors`).
- Uma publicação só é sucesso depois da confirmação do broker. A API faz o `commit` no banco depois dela.
- Canal que o broker fechou por erro (por exemplo, exchange inexistente) é reaberto na próxima aquisição, em vez de contaminar o pool.

## Migração de filas duráveis existentes para DLX

Redeclarar uma fila que já existe com `arguments` diferentes dá `PRECONDITION_FAILED` e fecha o canal. Por isso `dead_letter` é opt-in e uma fila declarada sem ele continua sendo declarada sem argumentos.

Para ligar a DLQ numa fila que já existe no broker (por exemplo, as 6 filas de resultado da API), escolha uma das opções antes de subir a versão que passa `dead_letter=True`:

1. Criar uma policy no broker com `x-dead-letter-exchange` e `x-dead-letter-routing-key` para a fila, e **não** passar `dead_letter=True` até a fila ser recriada.
2. Esvaziar e apagar a fila durante uma janela de deploy; a lib a recria já com DLX e DLQ.
3. Usar nome de fila novo e drenar a antiga.

A lib não migra sozinha, porque apagar fila perde mensagem.

## Impacto nos consumidores

- **Mudança de comportamento por padrão:** o handler passa a ser retentado até 5 vezes e a exceção não derruba mais o consumer. Quem depende de a falha parar o consumer, ou de handler não idempotente, ajusta `retry_max_attempts`.
- **Novos erros em publicação:** serviços que publicam precisam tratar `PublishError`. Publicação para rota inexistente deixou de ser sucesso silencioso.
- **Prazo de publicação:** passa a existir na lib (`RABBITMQ_PUBLISH_TIMEOUT`). A publicação iniciada não é cancelada de forma limpa no broker, então um estouro de prazo pode ainda entregar a mensagem depois; quem repete a publicação precisa de idempotência.
- **Versão:** a mudança é visível em API e worker (`<0.5.0` no `pyproject.toml` deles precisa ser ajustado) e no NEKO.

## Qualidade na pipeline

- `make coverage-gate`: só testes unitários (`-m "not e2e"`) e falha abaixo de **98%** de cobertura. O CI do job de testes roda esse alvo, então a pipeline quebra quando a cobertura cai.
- `make duplication`: roda `symilar` e grava `.quality/symilar.txt`. É só relatório, sem gate.
- `make quality`: junta cobertura (`coverage.xml`) e duplicação em `.quality/quality.txt`.
- Em pull request do mesmo repositório, o CI publica o resumo no `GITHUB_STEP_SUMMARY` e comenta no PR, atualizando o comentário existente (marcador `<!-- quality-report -->`) em vez de criar um novo a cada push. O job de testes tem `permissions: pull-requests: write` para isso.
