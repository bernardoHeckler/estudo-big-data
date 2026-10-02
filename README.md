# Big Data — Engenharia de Dados

Material de estudo da disciplina de Big Data (Ciência da Computação, Universidade Atitus).

- **Professor:** Me. Fahad Kalil (`fahad.kalil@atitus.edu.br`)
- **Aula em slides:** *ETL vs. ELT — Abordagens de Ingestão de Dados*
- **Fontes reunidas aqui:** roteiro da disciplina, textos de apoio, slides e a aula em PDF

Este README organiza o conteúdo em uma trilha única: do conceito de dado até lakehouse, CDC, Flink, Kafka e RabbitMQ.

---

## Mapa da disciplina

### Conceitos

- Conceituando dados
- O que é Engenharia de Dados
- Profissionais de Dados
- Fundamentos de Engenharia de Dados

### Arquitetura de Dados

- O que é arquitetura
- Arquitetura transacional e arquitetura analítica
- Data Warehouse e Data Mart
- Data Lake e Data Lakehouse

### Temas desenvolvidos nos materiais

- Pipeline de dados (coleta, ingestão, preparo, armazenamento, governança, consumo)
- Processamento em lote e processamento em fluxo
- ETL, ELT e virtualização de dados
- Change Data Capture (CDC)
- Apache Flink
- Apache Kafka e RabbitMQ
- Arquitetura medalhão (Bronze, Silver, Gold)
- Tipos de dado e o formato Parquet

---

## 1. O que é dado e o que é Big Data

Dado é o registro de um fato: uma venda, um clique, uma leitura de sensor, uma mensagem. Sozinho, ele pouco decide. Engenharia de Dados existe para tirá-lo da origem, deixá-lo confiável e entregá-lo a quem analisa.

**Big Data** é a análise e a interpretação de grandes volumes de dados, com muita variedade de formato. O conjunto clássico dos **5 Vs** é:

| V | Significado |
| --- | --- |
| Volume | Quantidade de dados |
| Velocidade | Ritmo em que os dados chegam e precisam ser tratados |
| Variedade | Estruturados, semiestruturados e não estruturados |
| Veracidade | Confiabilidade e qualidade |
| Valor | Utilidade para a decisão |

### Tipos de dado

- **Estruturado:** tabelas com linhas e colunas, esquema fixo. Exemplo: pedido em um banco relacional.
- **Semiestruturado:** tem organização, mas o esquema é flexível. Exemplo: JSON de uma API (como o retorno de `jsonplaceholder.typicode.com`, com objetos aninhados de usuário, endereço e empresa).
- **Não estruturado:** sem esquema tabular. Exemplo: texto livre, imagem, áudio, vídeo.

### Formato Parquet

Parquet é um formato de arquivo muito usado em dados massivos. O armazenamento é **colunar** (*columnar*). Ler só as colunas necessárias reduz I/O e armazenamento, o que favorece consultas analíticas em grande escala.

---

## 2. Engenharia de Dados e o pipeline

Engenharia de Dados projeta e opera o caminho do dado, da origem até o consumo. O pipeline é esse caminho automatizado.

### Por que o pipeline importa

Antes de qualquer análise, o dado precisa sair da origem (sistema transacional, API, sensor, log) e chegar a um ambiente que aguente escala: data warehouse, data lake ou lakehouse. A forma dessa movimentação define o resto da arquitetura.

Um pipeline típico percorre cinco fases:

```text
Coletar  →  Ingerir  →  Armazenar  →  Computar  →  Consumir
```

| Fase | O que acontece | Exemplos do material |
| --- | --- | --- |
| Coleta | Origens produzem o dado | Data stores, streams, aplicações, CRM, ERP, LOB |
| Ingestão | O dado entra na plataforma | Carga (*data load*), fila de eventos, lote ou tempo real |
| Armazenamento | O dado fica disponível | Data Lake, Data Warehouse, Data Lakehouse |
| Computação | O dado é processado | Batch processing e stream processing |
| Consumo | Alguém usa o resultado | Data Science, BI, analytics self-service, serviços de ML, relatórios |

Outra leitura das mesmas etapas, vista como ciclo de engenharia:

1. **Data collection** — lote ou streaming.
2. **Data ingestion** — ingestão em tempo real ou em lotes.
3. **Data preparation** — limpeza e estruturação.
4. **Data storage** — gravação no repositório desejado.
5. **Data governance** — padronização de como o dado pode ser usado na organização.

**Visualização de dados não é um componente comum do pipeline.** Ela é um uso do dado já entregue (consumo / BI), não uma etapa de movimentação.

### Profissionais

- **Engenheiro de dados:** desenha pipelines, ingestão, transformação, armazenamento e governança.
- **Analista / BI:** consulta o dado modelado e produz relatório e painel.
- **Cientista de dados:** explora dado bruto ou curado para modelo, experimento e machine learning.

### Arquitetura transacional e arquitetura analítica

- **Transacional (OLTP):** muitos reads e writes do dia a dia. Guarda o fato corrente (item comprado, cliente, pedido). É ruim para análise histórica porque repete registros e não foi feito para agregar.
- **Analítica (OLAP):** repositório pensado para consulta, relatório e decisão. O dado chega aqui depois de extraído e, em geral, transformado.

Data Mart é um recorte do warehouse para um assunto ou uma área (vendas, financeiro). O roteiro da disciplina o cita junto do Data Warehouse. Os textos de apoio detalham warehouse, lake e lakehouse.

---

## 3. Lote versus fluxo

São as duas formas fundamentais de processar dado. O profissional precisa saber o ponto forte de cada uma dentro de ETL e ELT. Na maior parte dos cenários, lote basta. Streaming entra quando a decisão não pode esperar.

### Processamento em lote

Grandes volumes são juntados e processados em partes, em geral num horário programado e com pouca intervenção humana depois da configuração. O mecanismo **processa todos os dados disponíveis na origem no momento da execução**.

Serve para trabalho pesado, tarefa repetitiva e conjunto grande em que tempo real não é necessário: data warehouse, ETL e relatório em escala. Ferramenta comum de orquestração: **Apache Airflow**.

**Vantagem central: simplicidade da lógica.** O dado chega em ritmo previsível, em janelas conhecidas.

Casos de uso:

- Data warehousing e ETL em intervalos programados
- Relatórios periódicos (vendas do mês, desempenho do trimestre)
- Análise histórica de anos de dados num único job
- Migração de grandes volumes, em partes, para reduzir downtime

### Processamento em fluxo (streaming)

O dado é tratado de forma contínua, à medida que chega: filtro, transformação, agregação, alerta, painel ao vivo. Fontes típicas: sensores, logs, transações, redes sociais.

Combinação citada no material: **Amazon Kinesis** com **AWS Lambda**. Outras peças da mesma família: Apache Kafka, Apache Flink, Google Cloud Dataflow.

Casos de uso:

- Monitoramento e análise em tempo real (menção negativa em rede social, por exemplo)
- Detecção de fraude em transação
- Feed ao vivo (placar, estatística de jogo)
- IoT e cidade inteligente (semáforo, transporte, qualidade do ar)

### Comparação direta

| Critério | Lote | Fluxo |
| --- | --- | --- |
| Latência | Alta. Roda em agenda. | Baixa. Quase tempo real. |
| Volume | Blocos grandes, bem agendados. | Volume contínuo, o tempo todo, com cuidado de escala. |
| Complexidade | Menor. Dado previsível. | Maior. Velocidade, estado e falha. |
| Infraestrutura e custo | Mais simples e, em geral, mais barata. Recurso pode ser compartilhado. | Especializada, monitoramento contínuo, custo maior. |
| Quando escolher | Relatório, histórico, transformação grande, orçamento apertado. | Fraude, tráfego ao vivo, IoT, ação imediata. |

### Como escolher

Olhe, nesta ordem: necessidade do negócio, característica do dado, latência aceitável, orçamento e a pilha que já existe.

- Warehouse moderno (BigQuery, Redshift, Snowflake) e ferramentas como Spark em modo lote ou Azure Data Factory puxam para **lote**.
- Kafka, Flink, Kinesis, Dataflow ou Lambda já na pilha puxam para **fluxo**.

---

## 4. ETL, ELT e virtualização

Aula do professor Fahad Kalil e textos de apoio cobrem o mesmo eixo: **quando** e **onde** o dado é transformado.

Ingestão é o primeiro elo do pipeline. Origem (transacional, API, sensor, log) precisa chegar a warehouse, lake ou lakehouse. O desenho dessa chegada é ETL ou ELT.

### ETL — Extract, Transform, Load

Extração, transformação e carregamento. Combina dados de várias fontes num repositório central, em geral um data warehouse, aplicando regras de negócio para limpar e organizar o bruto.

Fluxo:

1. **Extract:** coleta nas fontes.
2. **Transform:** limpeza, junção e modelagem num servidor intermediário.
3. **Load:** carga do dado já pronto no destino.

Características:

- A transformação acontece **antes** da carga.
- Exige infraestrutura própria de processamento (servidor de ETL).
- O destino recebe dado modelado, pronto para consumo.
- Nasceu com bancos relacionais, ganhou força com data warehouses (a partir dos anos 1970) e ficou padrão no warehouse clássico do fim dos anos 1980.
- Pede definição cedo: tipos, estruturas e relações já no desenho.
- Melhor para volume menor e dado estruturado.
- Transformação centralizada, mais fácil de auditar.
- Latência maior entre extrair e disponibilizar.
- Custo concentrado em servidores dedicados de transformação.

#### Extração

Os dados brutos vão para uma **área de preparação** (*staging* / zona de pouso), em geral temporária. Três mecanismos:

- **Notificação de atualização:** a origem avisa quando um registro muda.
- **Extração gradual:** a origem não avisa, mas dá para buscar o que mudou num período.
- **Extração completa:** não há como saber o que mudou, então tudo é relido. Exige cópia da extração anterior para achar o que é novo. O volume transferido é alto, então o método fica recomendado **só para tabelas pequenas**.

#### Transformação

**Básica** (qualidade):

- **Limpeza:** tira erro e mapeia origem para o formato de destino. Campo vazio vira `0`. `"Parent"` vira `"P"`.
- **Deduplicação:** identifica e remove registro repetido, para cada entrada no destino ser única.
- **Revisão de formato:** conjunto de caracteres, unidade e data/hora num padrão só. Quilos e libras passam a uma unidade única.

**Avançada** (regra de negócio):

- **Derivação:** calcula valor novo a partir do que existe. Receita menos despesa vira lucro. Preço vezes quantidade vira total.
- **Junção:** liga dados parecidos de fontes diferentes. Custo do item somando vários fornecedores.
- **Separação:** quebra um campo em vários. `"Jane John Doe"` vira nome, nome do meio e sobrenome.
- **Resumo:** reduz muitos valores a um conjunto menor. Faturas viram valor de vida do cliente (CLV).
- **Encriptação:** protege dado sensível antes de chegar ao destino.

#### Carga

Automatizada, contínua e, na maior parte das organizações, orientada a lote.

- **Carga completa:** tudo da origem vai para o warehouse. Típica da primeira carga.
- **Carga incremental:** só o delta, usando a data da última extração.
  - **Incremental em fluxo:** mudanças pequenas seguem o tempo todo por pipeline. Em milhões de eventos por segundo, entra processamento de fluxo.
  - **Incremental em lote:** as mudanças são juntadas e sincronizadas de uma vez, num intervalo. Durante a sincronização, origem e destino não devem ser alterados.

### ELT — Extract, Load, Transform

Inverte a ordem. O dado bruto é carregado no destino e transformado lá dentro. A staging intermediária deixa de ser obrigatória, porque o warehouse (ou o lake) tem poder de processamento. Ficou viável com a nuvem.

Fluxo:

1. **Extract:** coleta nas fontes.
2. **Load:** carga do bruto direto no destino (data lake ou warehouse em nuvem).
3. **Transform:** SQL ou Spark rodando no próprio destino.

Características:

- A transformação acontece **depois** da carga.
- Usa o compute elástico de BigQuery, Snowflake, Redshift e similares.
- Preserva o dado bruto (*raw*). Dá para reprocessar sem extrair de novo da origem.
- Limpeza, transformação e enriquecimento ocorrem dentro do warehouse, quantas vezes forem necessárias.
- Lida com dado estruturado, semiestruturado e não estruturado (imagem, documento) no formato original.
- Mais rápido em grande volume: carrega direto e transforma em paralelo, no poder do warehouse.
- Menos sistemas para manter, custo de configuração em geral menor.
- Segurança aproveita recurso do próprio destino: controle de acesso granular e autenticação multifatorial. Isso ajuda conformidade (privacidade, LGPD) sem mascarar PII num servidor intermediário feito à mão.
- Latência menor para disponibilizar o bruto.
- Custo elástico, pago conforme o processamento.
- Tende a gastar mais em armazenamento, porque o bruto fica guardado.

### ETL e ELT lado a lado

| | ETL | ELT |
| --- | --- | --- |
| Sigla | Extrair, transformar, carregar | Extrair, carregar, transformar |
| Processo | Transforma num formato definido e só então carrega | Carrega o bruto e transforma na hora da análise |
| Onde transforma | Servidor de processamento secundário | Data warehouse ou lake de destino |
| Dado | Melhor com estruturado | Estruturado, semiestruturado e não estruturado |
| Velocidade | Mais lento quando o volume cresce | Mais rápido, pelo paralelismo do warehouse |
| Custo | Setup mais longo e servidor extra | Pilha menor |
| Segurança | Muitas vezes uma solução própria (mascarar PII) | Recurso nativo do destino |
| Governança | Valida e limpa antes de gravar. Menos risco de expor bruto sensível. | O bruto fica armazenado. O destino precisa de controle de acesso forte. |
| Flexibilidade | Uma modelagem definida cedo | Várias transformações em cima do mesmo bruto, sem reextrair |
| Storage vs. compute | Gasta mais em transformação dedicada | Gasta mais em armazenamento do bruto |

Os dois compartilham as três ideias (extrair, transformar, carregar). A extração é sempre a primeira etapa e aceita dado estruturado, semiestruturado ou não estruturado: banco, arquivo, SaaS, sensor, evento de aplicação.

### Quando usar cada um

**ETL** ainda é a escolha quando:

- A integração é com sistema legado ou terceiro de formato já definido (ERP, CRM on-premise). Transforma e carrega uma vez.
- Regra regulatória exige dado mascarado ou validado **antes** de armazenar.
- O pipeline é batch tradicional, com volume previsível.
- O experimento precisa entender uma fonte antes de levá-la ao destino.
- A borda de IoT precisa filtrar, tirar duplicata, preencher série temporal ou calcular média de dado de alta frequência e só então enviar o valor reduzido para a nuvem.

**ELT** é o padrão da análise moderna quando:

- O volume é alto e o dado é semi ou não estruturado: log, IoT, clique, streaming.
- Lake ou lakehouse (Delta Lake, por exemplo) alimenta vários times.
- O ambiente é cloud-native, com warehouse elástico.
- A análise ainda não está fechada e o bruto precisa ser reaproveitado.

Os dois podem conviver numa análise complexa: ETL em parte das fontes, ELT no resto.

### Arquitetura típica de um pipeline ELT moderno

```text
[Fontes: APIs, bancos, eventos]
        │  Extract
        ▼
[Zona Raw no Data Lake]          ← Load do bruto, sem transformar
        │  Transform (SQL/Spark no próprio warehouse)
        ▼
[Zona Curated / Data Warehouse]
        │
        ▼
[Dashboards, ML, relatórios]
```

Ferramentas comuns: **Fivetran** ou **Airbyte** (extract + load) com **dbt** (transform) sobre Snowflake, BigQuery ou Databricks.

### Virtualização de dados

Camada de abstração de software que cria uma visão integrada **sem extrair, transformar ou carregar fisicamente** os dados. Funciona como repositório virtual e evita o custo de manter plataformas separadas de origem e destino. Pode acompanhar o ETL ou substituir integração física. Exemplo citado: AWS Glue Elastic Views, que cria uma tabela virtual (visão materializada) sobre vários armazenamentos.

No recorte do quiz, esse conceito aparece no Apache Flink por meio de `TEMPORARY TABLE`: a tabela existe como definição de sessão, e a consulta enxerga a origem sem copiá-la para outro sistema.

### O que o ETL entrega para o negócio

- Contexto histórico: dado legado e dado novo na mesma visão.
- Visão consolidada para relatório, com menos tempo gasto em mover e padronizar.
- Análise mais precisa quando a ferramenta de ETL anda junto com qualidade de dados (perfil, auditoria, limpeza).
- Automação do trabalho repetido, para o engenheiro gastar tempo em pipeline novo e não em formatação manual.

### Serviços AWS ligados a ETL e ELT

- **AWS Glue:** integração de dados sem servidor para ETL orientado a evento e ETL sem código. Descobre e conecta mais de 80 armazenamentos, catálogo central, Glue Studio (ETL visual, notebook e código), sessões interativas e escala automática até petabytes.
- **Amazon Aurora:** integração zero-ETL com o Amazon Redshift, para análise e ML quase em tempo real sobre dado transacional.
- **Amazon Redshift:** fluxos ELT e consulta direta a conjuntos de fontes diferentes.
- **AWS IoT Greengrass:** ETL na borda. Leva processamento e lógica da nuvem para o dispositivo.
- **Amazon S3:** armazenamento de objeto típico de data lake. Não é o serviço de integração ETL.
- **AWS Marketplace:** soluções de ETL gerenciadas ou auto-hospedadas, em cima da infraestrutura AWS.

---

## 5. Change Data Capture (CDC)

CDC é o padrão para identificar e capturar alterações (insert, update, delete) num banco, em tempo real ou quase. Em vez de reprocessar a tabela inteira, replica só o incremental para Kafka, data lake ou data warehouse, com baixa latência. O alvo fica com o dado mais atual sem sobrecarregar a origem com leitura completa.

O fluxo conceitual dos slides:

```text
DML (INSERT, UPDATE, DELETE)
        │
        ▼
   banco de origem
        │
        ▼
 transaction logs  ──►  CDC  ──►  tabela de destino
                                 (INSERT / UPDATE / DELETE refletidos)
```

Exemplo do slide: a linha `132 Reyna` aparece riscada no destino porque houve um DELETE capturado pelo CDC.

### Estratégias

| Estratégia | Como funciona | Vantagem | Limite |
| --- | --- | --- | --- |
| Baseada em log | Lê o log de transação (Write-Ahead Log, WAL) que o banco já usa para recuperação e replicação | Baixa sobrecarga. Quase tempo real. Não pesa na origem. Preferida em alto volume. | Precisa de acesso privilegiado ao log e de retenção correta. Decodificar o log é complexo. |
| Baseada em gatilho (*trigger*) | Procedimento armazenado dispara em INSERT, UPDATE ou DELETE | Nativa do banco. Arquitetura mais simples. Captura exclusão. | Custo de desempenho: o gatilho roda em toda escrita de produção. Fica difícil de manter quando o formato muda. |
| Baseada em tempo (*timestamp*) | Olha uma coluna de auditoria (`updated_at`, por exemplo) e busca linhas novas ou alteradas desde o último ciclo | Simples de implementar | Não captura exclusão física. A precisão depende de relógio sincronizado e de a coluna de tempo ser atualizada de verdade. |
| Baseada em consulta / sondagem (*polling*) | Consultas periódicas procuram o que mudou | Útil quando não dá para ler log nem criar gatilho | Gera consulta extra na origem. Não é o caminho de latência em milissegundos nem de volume altíssimo. |

Exemplo de CDC por log no PostgreSQL (replicação lógica). No material de apoio isso já vem no `docker-compose.yml` do serviço `postgres`. Os comandos abaixo são referência, não um passo obrigatório para repetir na mão:

```sql
ALTER SYSTEM SET wal_level = logical;
SELECT pg_create_logical_replication_slot('cdc_slot', 'pgoutput');
SELECT * FROM pg_logical_slot_get_changes('cdc_slot', NULL, NULL);
```

### Integridade, auditoria e ferramenta

Problemas de integridade aparecem quando a rede cai, a transação atrasa ou o sistema falha: origem e destino divergem.

Para auditoria, o CDC guarda o rastro de **quem** alterou o dado e **quando**. Isso atende requisito regulatório e análise forense.

**Debezium** é a plataforma de CDC de código aberto que transmite essas alterações para sistemas como o Apache Kafka.

---

## 6. Apache Flink

Motor distribuído de código aberto para processamento **com estado** em conjuntos ilimitados (fluxos) e limitados (lotes). A aplicação de fluxo foi feita para rodar o tempo todo, com o mínimo de parada, tratando o dado conforme ele chega.

Foi desenhado para baixa latência, cálculo em memória, alta disponibilidade, ausência de ponto único de falha e escala horizontal. A prioridade é o streaming, com uma interface só para fluxo e lote.

### Atributos

- Estado avançado com garantia **exactly-once** (exatamente uma vez).
- Tempo de evento, com tratamento de dado atrasado e fora de ordem.
- Checkpoint automático e periódico do estado, copiado para armazenamento persistente, para recuperar sozinho depois de uma falha.
- Savepoint sob demanda: imagem consistente da execução, para pausar, retomar, atualizar ou bifurcar o job sem perder estado.
- Checkpoint e savepoint são assíncronos. Não existe “parar o mundo”.

### Como uma aplicação é feita

Um grafo acíclico de fluxos e transformações. O dado entra por uma ou mais fontes e sai para um ou mais destinos: fila, arquivo, banco, busca. A transformação pode ter estado (agregação em janela, padrão complexo).

Fonte e destino incluem Kafka, Kinesis, SQS, ActiveMQ, RabbitMQ, NiFi, OpenSearch, Elasticsearch, DynamoDB, HBase e qualquer banco com cliente JDBC.

### Benefícios

- **Ilimitado e limitado na mesma API.** Fluxo não tem fim e a aplicação não para. Tabela é finita e o job encerra no último registro.
- **Escala.** Milhares de tarefas em várias máquinas. O estado é particionado e pode chegar a terabytes, com checkpoint incremental.
- **Memória.** Partição local. O cálculo lê dado que já está na máquina.
- **Exactly-once no estado interno.** Cada mensagem afeta o estado uma vez, mesmo se a fonte reentregar na recuperação.
- **Várias abstrações no mesmo job:** SQL de streaming e Table API (tabela, join, grupo), DataStream API (fluxo, janela, mapa) e ProcessFunction (controle por mensagem e acesso direto ao estado).
- **Várias linguagens:** SQL, Python, Scala, Java e outras linguagens JVM, como Kotlin.

### Tipos de aplicação

- **Orientada a evento:** ingere eventos, atualiza estado ou dispara ação externa. O resultado depende do histórico, não de uma mensagem isolada. Fraude, anomalia, alerta por regra, personalização de UX.
- **Análise:** insight contínuo. Consulta de streaming ou reprocessamento do histórico com a mesma SQL ou Table API. Qualidade, análise ad hoc, clickstream, experimento de produto.
- **Pipeline de dados:** ETL contínuo. Move, enriquece e materializa com latência de segundos ou menos. Arquivo para log, fluxo para banco, índice de busca incremental. Conectores leem armazenamento, fluxo de mudança e até change data capture.

### Quem usa, nos casos do material

| Organização | Problema | Uso do Flink |
| --- | --- | --- |
| NortonLifeLock | Limite de uso em tempo real da VPN freemium | Agregação por usuário e dispositivo |
| Samsung SmartThings | Atraso e custo ao reservar recurso por aplicação no Spark | Troca de Spark por Flink na plataforma de IoT |
| BT Group | Monitorar o lançamento do Digital Voice | Análise orientada a evento: ingerir, processar, visualizar |
| Autodesk | Medir experiência de mais de 200 milhões de clientes sem silo nem custo extra | Coleta consistente de métricas |
| NHL | Prever o vencedor de um confronto em centenas de milissegundos, com sensor da transmissão | Previsão em tempo real e base para problemas parecidos |
| Poshmark | Personalização que o lote não entregava | Enriquecimento em tempo real |

### Flink na AWS

- **Amazon Managed Service for Apache Flink:** Flink gerenciado. Sem servidor para administrar, sem taxa mínima, alta disponibilidade por padrão, estado em backend durável. API para parar, iniciar, configurar e escalar.
- **Flink Studio:** notebook (Apache Zeppelin) com SQL, Python e Scala para experimentar e visualizar.
- **Amazon EMR:** Flink como aplicação YARN, junto de outras aplicações do cluster.
- **Kubernetes nativo:** auto-hospedagem no Amazon EKS, ou EC2.

### PyFlink e Table API

No uso contínuo da Table API, o comando que liga fonte e destino é:

```sql
INSERT INTO sink_table SELECT * FROM source_table
```

`SELECT` sozinho não materializa no sink. `UPDATE` pontual e `DROP TABLE` não definem o pipeline contínuo.

Ao converter uma tabela *insert-only* em DataStream com `to_data_stream`, cada linha vira um objeto `Row` no fluxo. O job não é interrompido por a tabela ser insert-only, as colunas não são forçadas a `STRING` e as mensagens não são duplicadas por causa dessa conversão.

---

## 7. Kafka e RabbitMQ

Os dois levam mensagem de produtores (quem publica) a consumidores (quem assina e processa). Não são concorrentes diretos. Cada um resolve um desenho diferente.

Analogia do material:

- **RabbitMQ** é uma agência postal. Recebe a correspondência e entrega ao destinatário. O produtor acompanha se a mensagem chegou.
- **Kafka** é uma biblioteca. O produtor coloca o livro na prateleira do gênero. O consumidor lê e lembra até onde foi. O produtor não fica sabendo da leitura.

### Arquitetura do RabbitMQ

- **Exchange (central):** recebe do produtor e decide o encaminhamento.
- **Fila:** armazena e entrega ao consumidor.
- **Binding (vinculação):** caminho que liga a exchange à fila.
- **Routing key:** atributo da mensagem usado nesse roteamento.

Modelo **push**. O broker garante a entrega. O consumidor espera a mensagem. Prioridade existe: uma fila prioritária fura a ordem FIFO. A ordem de envio é preservada, salvo essa prioridade. Depois do consumo, o consumidor manda **ACK** e o broker **apaga a mensagem da fila**.

Protocolo padrão: **AMQP**. Também STOMP e MQTT. Linguagens citadas: Java, Ruby, JavaScript, Go, C, Swift, Spring, Elixir, PHP e .NET.

Desempenho típico: milhares de mensagens por segundo. Chega a milhões só com vários brokers, e cai se a fila congestiona.

Segurança: ferramentas administrativas de permissão e do próprio broker.

Escala na horizontal e na vertical. *Consistent hash exchange* equilibra carga entre brokers. Cluster em servidores diferentes, com réplica das filas.

### Arquitetura do Kafka

- **Broker:** servidor que recebe do produtor e serve o consumidor. Contém tópicos e partições.
- **Tópico:** agrupamento de dados parecidos.
- **Partição:** pedaço do tópico que o consumidor assina. A chave da mensagem escolhe a partição.
- **Offset (rastreador de posição):** contador da última mensagem lida na partição. O consumidor retoma de onde parou.
- **Coordenação:** ZooKeeper, hoje substituído pelo protocolo **KRaft** (Kafka Raft), que elege a partição líder por consenso.

Modelo **pull**. O produtor publica no tópico e não sabe se alguém leu. Não há fila de prioridade: toda mensagem segue para a sua partição. A mensagem é anexada a um **log** e fica até expirar a retenção, então o consumidor pode reler. Não há ACK que apague na hora.

Protocolo binário sobre TCP. Linguagens citadas: Java, Ruby, Python e Node.js. Segurança com **TLS** e **JAAS**.

Desempenho: milhões de mensagens por segundo, porque usa **E/S de disco sequencial** (acesso a blocos adjacentes, bem mais rápido que acesso aleatório). É isso que o torna mais adequado que o RabbitMQ para Big Data em tempo real com alto throughput.

Escala adicionando partições ao tópico. Cluster com réplicas do log em servidores diferentes.

### Comparação

| | RabbitMQ | Kafka |
| --- | --- | --- |
| Arquitetura | Roteamento complexo. Push. Regras de exchange. | Partições. Pull. Tópico que o consumidor assina. |
| Mensagem | O broker acompanha o consumo. Apaga após o ACK. Tem prioridade. | O consumidor guarda o offset. Retenção por política. Sem prioridade. |
| Performance | Baixa latência. Milhares de mensagens por segundo. | Tempo real. Até milhões por segundo. |
| Linguagem e protocolo | Vasta, inclusive protocolos antigos (MQTT, STOMP, AMQP). | Menos linguagens. Binário sobre TCP. |
| Melhor uso | Roteamento complicado, entrega confirmada, sequência rígida, protocolo legado. | Reprocessar evento, agregar log, streaming e alerta em tempo real. |

Kafka **não usa** RabbitMQ. São sistemas independentes. Há quem encaminhe a rede RabbitMQ para o Kafka para não reescrever um pipeline antigo.

Bibliotecas de apoio citadas: **Kafka Streams** e **Spring Cloud Data Flow** (microsserviço orientado a evento com RabbitMQ).

### Na AWS

- **Amazon MQ:** broker RabbitMQ gerenciado, criptografia em trânsito e em repouso, alta disponibilidade entre zonas.
- **Amazon MSK (Managed Streaming for Apache Kafka):** configura, processa e escala o barramento Kafka, com VPC e tolerância a falha.

---

## 8. Warehouse, Lake, Lakehouse e medalhão

### Linha do tempo

| Época | Peça | Ideia |
| --- | --- | --- |
| Fim dos anos 1980 | Data Warehouse | Dado passa por ETL e chega num esquema otimizado para SQL, relatório e decisão. Consulta rápida e integridade. Pouca flexibilidade: mudar o uso futuro custa outro movimento de dado. Fraco ou caro para não estruturado, semiestruturado e para variedade, velocidade e volume altos. |
| 2011 | Data Lake | Volume grande de estruturado e não estruturado no formato nativo, em armazenamento barato. A transformação acontece na leitura (*schema on read*), então a carga é rápida. Bom para Big Data, ML e análise preditiva. Exige gente de dados. Sem cuidado, a qualidade apodrece. Consulta em tempo real é difícil porque o dado ainda não foi limpo. Não tem transação, não garante qualidade e mistura mal job de append, leitura, lote e streaming. |
| 2020 | Data Lakehouse | Une os dois. Guarda tudo (estruturado, semiestruturado e não estruturado) em storage barato e oferece ACID, esquema, governança e desempenho de warehouse para BI, ciência de dados, IA e ML. |

### Data Warehouse

Repositório central de vários bancos, com tabelas e colunas que descrevem os tipos. O software roda em SSD, disco ou storage de nuvem para otimizar análise. É o destino clássico do ETL: dado estruturado, esquema na gravação, uso primário de BI e relatório. Custo alto.

Não é servidor de limpeza, não é o sistema do dia a dia de milhões de transações e não é uma staging que se apaga depois da extração.

### Data Lake

Repositório centralizado, em qualquer escala, de estruturado e não estruturado, **sem** precisar estruturar antes com base numa pergunta futura. Aceita SQL, Big Data, busca textual, tempo real e ML. Armazenamento de objeto barato, desacoplado da computação.

### O problema da arquitetura de duas camadas

O desenho comum foi: ETL do operacional para o lake (bruto, barato, muitas vezes mal organizado) e, de novo, ETL de um recorte “importante” para o warehouse de BI. O resultado é dado duplicado, custo extra, segurança repartida, dado defasado e muita manutenção. Analistas e cientistas de dados esbarram nisso o tempo todo.

### Data Lakehouse

Arquitetura aberta que coloca gestão de dados e transação ACID de warehouse em cima do storage barato do lake.

O que isso destrava:

- Consulta SQL e ferramenta de BI direto nos arquivos do lake (Delta Lake e formatos parecidos), sem um segundo sistema proprietário e sem outra rodada de ETL só para o BI.
- Um lugar só para engenheiro, analista e cientista, com governança única: acesso refinado, linhagem e auditoria.
- Dado útil e atualizado para BI, ciência de dados e ML.
- Desempenho de SQL em cima de objeto barato, comparável a warehouse em benchmark TPC-DS, por cache em RAM/SSD, layout agrupado, estatística, índice e execução vetorizada.

**Falso** que o lakehouse exija mover o dado para um sistema proprietário separado só para ter SQL de alto desempenho. A consulta roda sobre o lake, com a camada de metadados.

#### Três camadas

1. **Armazenamento:** objeto barato, com o bruto, separado do compute para escalar cada um sozinho.
2. **Preparo / metadados:** catálogo, índice, cache, controle de acesso, versão de tabela, ACID, evolução de esquema, validação, viagem no tempo (*time travel*) e I/O de streaming sem precisar de um barramento como o Kafka para esse papel.
3. **Semântica:** a face para o usuário. Aplicação, BI e ciência de dados.

Formatos abertos (Parquet, ORC) deixam pandas, TensorFlow, PyTorch e Spark DataFrames lerem o mesmo dado. Histórico e auditoria ajudam a reproduzir experimento de ML.

Tecnologias citadas:

- **Delta Lake** (Databricks): metadados sobre Parquet, ACID, versão, esquema.
- **Apache Iceberg:** recurso de warehouse (viagem no tempo, evolução de esquema) no lake.
- **BigLake** e **BigQuery** (Google Cloud): lakehouse aberto, consulta SQL em tabela Iceberg no Cloud Storage sem mover o dado. BigQuery como plataforma de dados para IA.
- **Knowledge Catalog:** governança e metadado com semântica única para analista e agente de IA.
- **Databricks** e **Spark gerenciado:** notebook ou IDE, carga sem servidor, sem administrar cluster.

Para o cientista de dados, o lakehouse oferece escala quase imediata (compute e storage separados), várias cargas no mesmo repositório (SQL, framework de IA, análise), qualidade por esquema aplicado e governança central.

### Comparação resumida

| | Data Warehouse | Data Lake | Data Lakehouse |
| --- | --- | --- | --- |
| Tipos | Estruturado | Estruturado e não estruturado | Estruturado, semiestruturado e não estruturado |
| Uso | BI e relatório | Big Data e ML | BI, ciência de dados e IA |
| Otimização | Esquema na gravação | Esquema na leitura | Metadados em camadas |
| Custo | Alto | Baixo | Baixo (objeto) |
| Consumidores no diagrama | BI, relatórios | BI, relatórios, Data Science, ML (o lake bruto convive com um warehouse alimentado por ETL) | BI, relatórios, Data Science e ML na mesma plataforma, via camada de metadados e governança |

### Arquitetura medalhão

Organiza a qualidade dentro do lake ou do lakehouse. A qualidade sobe da esquerda para a direita.

```text
Fontes (CRM, LOB, ERP)
        │
        ▼
BRONZE  ──►  SILVER  ──►  GOLD  ──►  consumo
bruto         filtrado,      dado de        streaming analytics,
ingerido      limpo,         negócio        BI e relatório,
              enriquecido                   ciência de dados e ML
```

- **Bronze:** ingestão do dado cru, o mais perto possível da origem.
- **Silver:** dado filtrado, limpo e enriquecido.
- **Gold:** dado no nível de negócio, pronto para consumo.

Esse recorte conversa com as zonas Raw e Curated do pipeline ELT da aula.

---

## 9. Como as peças se encaixam

Uma leitura única do curso:

1. O dado nasce num sistema transacional, numa API, num sensor ou num log.
2. **CDC** (de preferência por log, com Debezium em direção ao Kafka) captura só a mudança. Lote completo fica para tabela pequena ou para a primeira carga.
3. A ingestão escolhe **ETL** (transforma antes, dado pronto, legado, borda, regra regulatória) ou **ELT** (carrega o bruto, transforma no destino, padrão de lake e lakehouse).
4. O armazenamento segue o uso: warehouse para BI estruturado, lake para bruto e ML, lakehouse quando os dois precisam do mesmo dado. Medalhão (Bronze, Silver, Gold) marca a qualidade.
5. O processamento é **lote** (Airflow, Spark em batch, relatório) ou **fluxo** (Kafka como log, Flink como motor com estado, Kinesis e Lambda na AWS).
6. O consumo é relatório, painel, ciência de dados ou modelo. Governança diz quem pode ver o quê.

Regra prática que o material repete: streaming e ELT não substituem lote e ETL em todo lugar. Eles dominam volume alto, variedade alta e decisão imediata. Lote e ETL continuam certos quando o ritmo é previsível, o dado é estruturado ou a transformação precisa acontecer antes de o dado existir no destino.
