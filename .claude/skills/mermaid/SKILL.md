---
name: mermaid-good-practices
description: Standards for generating, maintaining, and refactoring Mermaid.js diagrams embedded in Markdown documentation.
---

Esta skill orienta a geração, a manutenção e a refatoração de diagramas Mermaid.js embutidos em arquivos de documentação Markdown (`.md`) neste repositório.

---

## 🟢 Boas práticas

### 1. Granularidade e foco delimitado
* **Um objetivo por diagrama:** mantenha cada diagrama focado em uma única regra de negócio, fluxo de dados ou ciclo de vida de entidade.
* **Limite de nós:** mantenha o diagrama com no máximo 15-20 nós/conexões. Se o fluxo for mais complexo, divida-o em vários subdiagramas ou arquivos separados.
* **Subgraphs com propósito:** use `subgraph` apenas para definir fronteiras de contexto claras (ex.: agrupar serviços por repositório, banco de dados ou camada de infraestrutura).

### 2. Escolhendo o tipo de diagrama certo
* **`sequenceDiagram`**: obrigatório para comunicação entre serviços, chamadas de API (HTTP/gRPC) ou fluxos de eventos assíncronos (filas/RabbitMQ/Kafka).
* **`flowchart TD`**: obrigatório para lógica de decisão interna, algoritmos e caminhos condicionais (`if/else`). Prefira sempre a orientação Top-Down (`TD`).
* **`stateDiagram-v2`**: obrigatório para transições de status de entidades de banco de dados (ex.: `OrderCreated` → `Paid` → `Canceled`).
* **`erDiagram`**: obrigatório para documentar relacionamentos e cardinalidade entre tabelas (ex.: `ORDER ||--o{ ORDER_ITEM : contains`).
* **`C4Context` / `C4Container`**: preferidos para visões gerais de arquitetura em nível de sistema (atores externos, sistemas e containers) em vez de caixas `flowchart` improvisadas.
* **Tipos estáveis vs. `-beta`:** só use um tipo `-beta` (ex.: `block-beta`, `architecture-beta`, `kanban`) se tiver confirmado que o destino de renderização o suporta (veja a Armadilha 5 abaixo). Caso contrário, use o equivalente estável.

### 3. Preservando os diffs do Git
* **Edições cirúrgicas:** ao atualizar um diagrama existente, **nunca reescreva o diagrama inteiro do zero**. Adicione, modifique ou remova apenas os nós e conexões diretamente afetados pelas mudanças no código.
* **Manutenção da ordem das linhas:** mantenha as declarações existentes de nós e conexões na ordem original das linhas, para evitar diffs barulhentos em Merge/Pull Requests.

### 4. Alta complexidade e múltiplas integrações
* **Abstração de fan-out:** ao consultar vários serviços externos semelhantes (ex.: buscar cotações de 5 transportadoras ou gateways de pagamento), **não desenhe setas individuais para cada provedor no fluxo principal**. Use um nó abstrato (ex.: `ShippingGateway` ou `ProviderAdapters`) e detalhe a concorrência com blocos `par` / `and`.
* **Mapeamento de resiliência:** represente sempre os caminhos de falha, timeouts e fallbacks com blocos `alt / else` em um `sequenceDiagram`, ou com ramos de decisão alternativos em um `flowchart`.

### 5. Clareza visual e sintaxe
* **IDs explícitos e curtos:** declare sempre os nós usando a sintaxe `short_id["Full Display Label"]`.
* **Rótulos nas conexões:** descreva brevemente o payload ou o tipo de ação nas setas (ex.: `A -->|Returns 200 OK| B` ou `A ->> B: Publishes OrderCreated event`).
* **Acessibilidade:** adicione `accTitle` e `accDescr` aos diagramas em documentação pública ou de longa duração, para que leitores de tela possam anunciar um resumo em vez de pular o diagrama por completo.

---

## 🔴 Armadilhas comuns a evitar

### ❌ 1. Erros de parser causados por caracteres especiais em IDs
* **Erro:** usar aspas, parênteses, colchetes ou barras diretamente no identificador/ID do nó (ex.: `auth-service/v1 --> database`).
* **Solução:** use IDs simples em `snake_case` alfanumérico, colocando o texto de exibição que contém caracteres especiais entre aspas dentro de colchetes.
  * **Ruim:** `auth-service/v1 --> database`
  * **Bom:** `auth_api["Auth Service (v1)"] --> db_main[(Main Database)]`

### ❌ 2. O efeito "teia de aranha" (cruzamento excessivo)
* **Erro:** conectar um único nó central a dezenas de outros nós em direções opostas, forçando o Mermaid a cruzar linhas repetidamente.
* **Solução:** se um nó (ex.: `Logger`, `Tracer` ou `Database`) é acionado por quase todos os passos, **não o conecte a cada nó individual**. Indique a dependência com uma nota (`note over`) ou mapeie-a separadamente em um diagrama de visão geral da infraestrutura.

### ❌ 3. Sintaxe legada ou obsoleta
* **Erro:** usar definições desatualizadas de `stateDiagram` ou `graph` genérico.
* **Solução:** use sempre a sintaxe moderna e estável:
  * Use `stateDiagram-v2` em vez de `stateDiagram`.
  * Use `flowchart` em vez de `graph`.

### ❌ 4. Renomear IDs durante atualizações
* **Erro:** trocar o identificador de nó `user_service` por `auth_service_v2` em um PR que apenas adicionou um novo endpoint.
* **Solução:** os identificadores de nó (`IDs`) devem ser imutáveis. Altere apenas o rótulo de exibição `["Text"]` se a classe ou o serviço foi renomeado, mantendo o ID interno estável para preservar o histórico do Git.

### ❌ 5. O destino de renderização não suporta a sintaxe usada
* **Erro:** usar um recurso de ponta (tipos de diagrama `-beta` como `block-beta`/`architecture-beta`/`kanban`, ou a nova sintaxe de nó `@{ shape: ... }` do Mermaid v11.3+) em um documento renderizado pelo preview de Markdown embutido do GitHub ou do GitLab, que fixam uma versão mais antiga do Mermaid e falham silenciosamente ao renderizar o diagrama.
* **Solução:** use por padrão sintaxe estável e de longa data (`flowchart`, `sequenceDiagram`, formas clássicas com colchetes como `[]`/`{}`/`(())`) para qualquer diagrama embutido em Markdown de repositório. Só recorra a sintaxe mais nova depois de confirmar que o renderizador de destino (GitHub, GitLab ou a versão do Mermaid Live Editor fixada no CI) realmente a suporta.

### ❌ 6. Usar palavras reservadas como texto de nó sem aspas
* **Erro:** usar `end` (em qualquer capitalização) como ID de nó ou texto de rótulo sem aspas em um `flowchart` — é uma palavra-chave reservada que fecha blocos (`subgraph`, `alt` etc.) e quebra o parser.
* **Solução:** evite `end`/`END`/`End` como identificadores por completo, ou coloque o rótulo entre aspas (ex.: `finish["End"]`) se o texto exibido precisar mesmo dizer "End".

---

## 📐 Exemplos de referência

### Exemplo 1: fluxo complexo de chamadas paralelas (`sequenceDiagram`)

```mermaid
sequenceDiagram
    autonumber
    actor Client
    participant API as API Gateway
    participant Freight as Freight Service
    participant Cache as Redis Cache
    participant Adapters as Carrier Adapters

    Client->>API: POST /checkout/quote
    API->>Freight: CalculateFreight(payload)

    Freight->>Cache: Get cached quotes
    alt Cache Hit
        Cache-->>Freight: Return cached quotes
    else Cache Miss
        par Parallel Provider Requests (Timeout: 2s)
            Freight->>Adapters: Request Quote (Carrier A)
            Freight->>Adapters: Request Quote (Carrier B)
        end
        Adapters-->>Freight: Quotes response
        Freight->>Freight: Consolidate & Select Best Rates
        Freight->>Cache: Save quotes (TTL 1h)
    end

    Freight-->>API: Consolidated Freight Options
    API-->>Client: 200 OK (Freight List)
```

### Exemplo 2: regra de negócio / lógica de decisão (flowchart TD)

```mermaid
flowchart TD
    start_node([Start: Process Order]) --> check_stock{Stock Available?}

    check_stock -- Yes --> reserve_stock[Reserve Items in Stock]
    check_stock -- No --> notify_out[Notify Out of Stock] --> cancel_order[Cancel Order]

    reserve_stock --> process_payment{Payment Approved?}
    process_payment -- Yes --> confirm_order[Confirm Order] --> end_success([End: Awaiting Shipment])
    process_payment -- No --> rollback_stock[Release Reserved Stock] --> cancel_order
```

## 📚 Documentação oficial

Em caso de dúvida sobre a sintaxe correta, os tipos de diagrama disponíveis ou se um recurso é estável ou `-beta`, consulte a referência oficial de sintaxe do Mermaid em vez de adivinhar: <https://mermaid.ai/open-source/intro/syntax-reference.html>

## 📋 Checklist de autocorreção (execute antes de commitar)

[ ] O código Mermaid está corretamente envolvido em um bloco `` ```mermaid ``?
[ ] Todos os IDs de nó usam sintaxe simples em snake_case, sem caracteres especiais sem escape?
[ ] O diagrama tem menos de 20 conexões no total, para manter a legibilidade?
[ ] Se estiver modificando um diagrama existente, o git diff afeta apenas as linhas estritamente atualizadas?
[ ] Todos os IDs de nó e rótulos sem aspas estão livres de palavras reservadas (ex.: `end`)?
[ ] Se um tipo de diagrama `-beta` ou a sintaxe `@{ shape: ... }` for usado, a renderização foi confirmada na plataforma de destino (GitHub/GitLab)?